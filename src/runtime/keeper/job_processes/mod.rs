pub(crate) mod cgroup;
mod os;
mod output;
pub(crate) mod owner;
pub(crate) mod recovery;
mod watch;

pub(crate) use os::{GroupIdentity, ProcessIdentity};

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::Command;

use nix::libc;

use super::{Completion, Execution};
use crate::app::error::Result;

pub(crate) fn saved_owners(directory: &std::path::Path) -> Result<Vec<ProcessIdentity>> {
    let file = match File::open(directory.join("group.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let identity: GroupIdentity = serde_json::from_reader(file)?;
    Ok(identity.anchor.into_iter().chain(identity.worker).collect())
}

pub(crate) fn process_identity(pid: i32) -> Result<Option<ProcessIdentity>> {
    os::identity(pid)
}

pub(crate) fn saved_cgroup(directory: &std::path::Path) -> Option<std::path::PathBuf> {
    let file = File::open(directory.join("group.json")).ok()?;
    let identity: GroupIdentity = serde_json::from_reader(file).ok()?;
    identity.cgroup.map(std::path::PathBuf::from)
}

pub(super) struct JobProcesses {
    pub pgid: i32,
    pub max_rss_kb: Option<u64>,
    measured: bool,
    owner: owner::Control,
    client_group: i32,
    terminal: bool,
    attempt: super::AttemptId,
    daemon_socket: std::path::PathBuf,
    directory: std::path::PathBuf,
    identity: os::GroupIdentity,
    pids: Vec<i32>,
    gate: Option<File>,
    output: output::Output,
}

pub(super) enum Stop {
    User,
    TerminalRequest,
}
pub(super) struct Observation {
    pub stop: Option<Stop>,
    pub exited: Result<bool>,
    pub output_complete: bool,
}
impl JobProcesses {
    pub fn held(
        spec: &Execution,
        lock_fd: i32,
        owner: owner::Control,
        client_group: i32,
        stderr: i32,
    ) -> Result<Self> {
        let mut group = Self {
            pgid: 0,
            max_rss_kb: None,
            measured: false,
            owner,
            client_group,
            terminal: spec.input_fd.is_none() && unsafe { libc::isatty(0) == 1 },
            attempt: spec.attempt,
            daemon_socket: spec.daemon_socket.clone(),
            directory: spec.directory.clone(),
            identity: os::GroupIdentity {
                pgid: 0,
                epoch: String::new(),
                started: 0,
                roots: Vec::new(),
                anchor: None,
                worker: None,
                cgroup: None,
                #[cfg(target_os = "macos")]
                signing_id: None,
                #[cfg(target_os = "macos")]
                binary_path: None,
            },
            pids: Vec::new(),
            gate: None,
            output: output::Output::default(),
        };
        let launch = (|| -> Result<()> {
            if let Some(context) = &spec.process_context {
                context.validate()?;
                unsafe { libc::umask(context.umask) };
            }
            if spec.command.is_empty() || spec.tasks == 0 {
                return Err("empty execution".into());
            }
            let mut pipe = [0; 2];
            if unsafe { libc::pipe(pipe.as_mut_ptr()) } < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            let reader = unsafe { File::from_raw_fd(pipe[0]) };
            let writer = unsafe { File::from_raw_fd(pipe[1]) };
            group.gate = Some(writer);
            group.identity.epoch = os::epoch()?;
            group.identity.started = os::own_start()?;
            group.identity.worker = os::identity(unsafe { libc::getpid() })?;
            group.identity.anchor = os::identity(group.owner.pid)?;
            group.identity.cgroup = spec.cgroup.clone();
            #[cfg(target_os = "macos")]
            {
                (group.identity.signing_id, group.identity.binary_path) =
                    os::attribution(unsafe { libc::getpid() }).unzip();
            }
            let mut forwarders = Vec::new();
            let mut inputs = Vec::new();
            let mut targets = Vec::new();
            if spec.label {
                for fd in [1, 2] {
                    let duplicate = unsafe { libc::dup(if fd == 2 { stderr } else { fd }) };
                    if duplicate < 0 {
                        return Err(std::io::Error::last_os_error().into());
                    }
                    targets.push(unsafe { File::from_raw_fd(duplicate) });
                }
            }
            for rank in 0..spec.tasks {
                let mut pipes = Vec::new();
                if spec.label {
                    for fd in [1, 2] {
                        let (reader, writer) = UnixStream::pair()?;
                        let target = targets[(fd - 1) as usize].try_clone()?;
                        pipes.push((reader, writer, target, fd));
                    }
                }
                let input = spec
                    .input_fd
                    .map(|_| crate::runtime::input::pipe())
                    .transpose()?;
                let mut redirects = vec![(stderr, 2)];
                redirects.extend(
                    pipes
                        .iter()
                        .map(|(_, writer, _, fd)| (writer.as_raw_fd(), *fd)),
                );
                if let Some((reader, _)) = &input {
                    redirects.push((reader.as_raw_fd(), 0));
                }
                let pid = spawn_task(
                    spec,
                    rank,
                    group.pgid,
                    reader.as_raw_fd(),
                    lock_fd,
                    &redirects,
                )?;
                if let Some((_, writer)) = input {
                    inputs.push(writer);
                }
                for (reader, writer, target, _) in pipes {
                    drop(writer);
                    forwarders.push((reader, target, rank));
                }
                if group.pgid == 0 {
                    group.pgid = pid;
                }
                group.pids.push(pid);
            }
            group.output = output::Output::start(forwarders)?;
            if let Some(fd) = spec.input_fd {
                crate::runtime::input::forward(unsafe { UnixStream::from_raw_fd(fd) }, inputs)?;
            }
            group.identity.pgid = group.pgid;
            for &pid in &group.pids {
                if let Some(identity) = os::identity(pid)? {
                    group.identity.roots.push(identity);
                }
            }
            super::Executor::side(super::checkpoint("forked"));
            super::persist(&spec.directory.join("group.json"), &group.identity)?;
            super::Executor::side(super::checkpoint("registered"));
            Ok(())
        })();
        if let Err(error) = launch {
            group.close_gate();
            group.finish()?;
            group.publish(&super::Drained {
                attempt: spec.attempt,
                tasks: Vec::new(),
                output_error: None,
                reason: crate::runtime::engine::EndReason::LaunchFailed(format!(
                    "cannot start task in {}: {error}",
                    spec.cwd.display()
                )),
                max_rss_kb: group.max_rss_kb,
            })?;
            return Err(error);
        }
        Ok(group)
    }
    fn terminal_request(&self, signal: i32) -> bool {
        self.terminal
            && matches!(signal, libc::SIGTTIN | libc::SIGTTOU)
            && unsafe { libc::tcgetpgrp(0) } == self.client_group
    }
    pub fn handoff(&self) {
        if self.terminal
            && unsafe { libc::tcgetpgrp(0) } == self.client_group
            && unsafe { libc::tcsetpgrp(0, self.pgid) } < 0
        {
            eprintln!("terminal handoff: {}", std::io::Error::last_os_error());
        }
    }
    pub fn restore(&self) {
        if self.terminal
            && unsafe { libc::tcgetpgrp(0) } == self.pgid
            && unsafe { libc::tcsetpgrp(0, self.client_group) } < 0
        {
            eprintln!("terminal restore: {}", std::io::Error::last_os_error());
        }
    }

    pub fn release(&mut self) -> Result<()> {
        if let Some(mut gate) = self.gate.take() {
            self.owner.release()?;
            self.handoff();
            gate.write_all(&vec![b'G'; self.pids.len()])?;
        }
        Ok(())
    }

    pub fn close_gate(&mut self) {
        self.gate.take();
    }

    pub fn signal(&self, signal: i32) -> Result<()> {
        if self.pids.is_empty() || self.pgid <= 0 {
            return Ok(());
        }
        if unsafe { libc::kill(-self.pgid, signal) } < 0 {
            let error = std::io::Error::last_os_error();
            if !matches!(error.raw_os_error(), Some(libc::ESRCH | libc::EPERM)) {
                return Err(error.into());
            }
        }
        Ok(())
    }

    pub fn signal_tasks(&self, signal: i32, roots_only: bool, exclude: &[i32]) -> Result<()> {
        if roots_only {
            for &pid in &self.pids {
                if unsafe { libc::kill(pid, signal) } < 0 {
                    let error = std::io::Error::last_os_error();
                    if error.raw_os_error() != Some(libc::ESRCH) {
                        return Err(error.into());
                    }
                }
            }
            Ok(())
        } else {
            os::signal_owned(self.owner.pid, unsafe { libc::getpid() }, signal, exclude)
        }
    }

    pub fn finish(&mut self) -> Result<Vec<Completion>> {
        if let Err(error) = self.end_steps() {
            eprintln!("step end notification: {error}");
        }
        if let Err(error) = self.kill() {
            eprintln!("task group cleanup: {error}");
        }
        let owned = self.owner.finish(&self.pids);
        super::Executor::side(super::checkpoint("empty"));
        let tasks = self.reap();
        owned?;
        tasks
    }
    fn end_steps(&self) -> Result<()> {
        let mut connection = UnixStream::connect(&self.daemon_socket)?;
        connection.set_read_timeout(Some(std::time::Duration::from_secs(2)))?;
        connection.set_write_timeout(Some(std::time::Duration::from_secs(2)))?;
        serde_json::to_writer(
            &mut connection,
            &crate::proto::ipc::Request::Ending {
                attempt: self.attempt,
            },
        )?;
        connection.write_all(b"\n")?;
        let mut line = String::new();
        BufReader::new(connection).read_line(&mut line)?;
        if !matches!(
            serde_json::from_str::<crate::proto::ipc::Response>(&line)?,
            crate::proto::ipc::Response::Committed
        ) {
            return Err("step end notification rejected".into());
        }
        Ok(())
    }
    pub fn publish(&mut self, result: &super::Drained) -> Result<()> {
        self.owner.publish(&self.directory, result)
    }

    pub fn kill(&self) -> Result<()> {
        let group = self.signal(libc::SIGKILL);
        for &pid in &self.pids {
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
        group
    }
    pub fn end_all(&mut self) -> Result<()> {
        self.close_gate();
        super::Executor::side(self.kill());
        self.owner.finish(&self.pids)
    }
    pub fn owner_departed(&mut self) -> bool {
        self.owner.departed()
    }
    pub fn reap_adopted(&self) {
        #[cfg(target_os = "linux")]
        os::reap_adopted(&self.pids);
    }

    // The 1-second peak-memory sample the keeper loop drives. Skipped while the
    // gate still holds the tasks and after reap; a failed sample is skipped,
    // not an error, so measurement can never fail a job.
    pub fn sample_peak_rss(&mut self) {
        if self.gate.is_some() || self.pids.is_empty() {
            return;
        }
        let owner = self.owner.pid;
        let worker = unsafe { libc::getpid() };
        let cgroup = self.identity.cgroup.as_deref().map(std::path::Path::new);
        match os::resident_bytes(owner, worker, cgroup) {
            Ok(bytes) => self.record_peak_bytes(bytes),
            Err(error) => eprintln!("peak memory sample: {error}"),
        }
    }
    fn record_peak_bytes(&mut self, bytes: u64) {
        let kb = bytes.div_ceil(1024);
        self.measured = true;
        self.max_rss_kb = Some(self.max_rss_kb.unwrap_or(0).max(kb));
    }

    fn exited(&self) -> Result<bool> {
        for &pid in &self.pids {
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            loop {
                if unsafe {
                    libc::waitid(
                        libc::P_PID,
                        pid as _,
                        &mut info,
                        libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                    )
                } == 0
                {
                    break;
                }
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::Interrupted {
                    return Err(error.into());
                }
            }
            if unsafe { info.si_pid() } == 0
                || !matches!(
                    info.si_code,
                    libc::CLD_EXITED | libc::CLD_KILLED | libc::CLD_DUMPED
                )
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    #[cfg(test)]
    pub fn live(&self) -> Result<Vec<i32>> {
        os::live_group(self.pgid)
    }

    pub fn owner_descriptor(&self) -> libc::pollfd {
        self.owner.descriptor()
    }
    pub fn output_descriptor(&self) -> libc::pollfd {
        self.output.descriptor()
    }
    pub fn abandon_output(&mut self) {
        self.output.abandon();
    }
    pub fn observe(&mut self, watch_stops: bool) -> Observation {
        let (output_complete, reader_closed) = self.output.observe();
        if reader_closed {
            super::Executor::side(self.signal(libc::SIGPIPE));
        }
        let stop = if watch_stops {
            match self.stop_signal() {
                Ok(Some(signal)) => Some(if self.terminal_request(signal) {
                    Stop::TerminalRequest
                } else {
                    Stop::User
                }),
                Ok(None) => None,
                Err(error) => {
                    eprintln!("stop observation: {error}");
                    None
                }
            }
        } else {
            None
        };
        Observation {
            stop,
            exited: self.exited(),
            output_complete,
        }
    }
    pub fn finish_output(&mut self) -> Option<String> {
        self.output.finish()
    }

    fn stop_signal(&self) -> Result<Option<i32>> {
        let mut signal = None;
        for &pid in &self.pids {
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            if unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid as _,
                    &mut info,
                    libc::WSTOPPED | libc::WNOHANG,
                )
            } < 0
            {
                let error = std::io::Error::last_os_error();
                // A stop-only wait can report ECHILD for an unreaped exit.
                if error.raw_os_error() == Some(libc::ECHILD) {
                    continue;
                }
                return Err(error.into());
            }
            if unsafe { info.si_pid() } != 0 {
                signal = Some(unsafe { info.si_status() });
            }
        }
        Ok(signal)
    }

    pub fn reap(&mut self) -> Result<Vec<Completion>> {
        let mut statuses = Vec::new();
        let mut failure = None;
        for pid in std::mem::take(&mut self.pids) {
            let mut status = 0;
            let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
            loop {
                if unsafe { libc::wait4(pid, &mut status, 0, &mut usage) } >= 0 {
                    break;
                }
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::Interrupted {
                    failure = Some(error);
                    break;
                }
            }
            // wait4's ru_maxrss covers only the reaped child on Linux, but on
            // macOS it also folds in every descendant that child reaped, which
            // would absorb a nested step's peak into this job. It is only the
            // fallback for a job too short to be sampled; once a sample ran,
            // the sampled peak is authoritative.
            if !self.measured {
                #[cfg(target_os = "macos")]
                let child_peak_kb = (usage.ru_maxrss as u64).div_ceil(1024);
                #[cfg(target_os = "linux")]
                let child_peak_kb = usage.ru_maxrss as u64;
                self.max_rss_kb = Some(self.max_rss_kb.unwrap_or(0).max(child_peak_kb));
            }
            statuses.push(if libc::WIFEXITED(status) {
                Completion::Exited(libc::WEXITSTATUS(status))
            } else {
                Completion::Signalled(libc::WTERMSIG(status))
            });
        }
        if let Some(error) = failure {
            Err(error.into())
        } else {
            Ok(statuses)
        }
    }
}

impl Drop for JobProcesses {
    fn drop(&mut self) {
        if self.pids.is_empty() {
            return;
        }
        self.close_gate();
        let _ = self.kill();
        for &pid in &self.pids {
            unsafe {
                libc::waitpid(pid, std::ptr::null_mut(), 0);
            }
        }
    }
}

fn spawn_task(
    spec: &Execution,
    rank: u32,
    pgid: i32,
    gate: i32,
    lock_fd: i32,
    redirects: &[(i32, i32)],
) -> Result<i32> {
    let mut command = crate::runtime::executable::command()?;
    command
        .arg("__task")
        .arg(gate.to_string())
        .args(&spec.command)
        .current_dir(&spec.cwd)
        .env_clear()
        .envs(spec.env.iter().cloned())
        .process_group(pgid);
    if spec.env.iter().any(|(key, _)| key == "SLURM_STEP_ID") {
        command
            .env("SLURM_PROCID", rank.to_string())
            .env("SLURM_LOCALID", rank.to_string())
            .env("SLURM_NODEID", "0");
    } else {
        command
            .env_remove("SLURM_PROCID")
            .env_remove("SLURM_LOCALID")
            .env_remove("SLURM_NODEID");
    }
    if rank != 0 && spec.input_fd.is_none() {
        command.stdin(std::process::Stdio::null());
    }
    let redirects = redirects.to_vec();
    let fds = crate::util::fd::open_descriptors()?;
    let context = spec.process_context.clone();
    unsafe {
        command.pre_exec(move || {
            if let Some(context) = &context {
                context.apply()?;
            }
            for &(source, target) in &redirects {
                if libc::dup2(source, target) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            for signal in [
                libc::SIGHUP,
                libc::SIGINT,
                libc::SIGQUIT,
                libc::SIGTERM,
                libc::SIGTTOU,
                libc::SIGTTIN,
                libc::SIGTSTP,
                libc::SIGCHLD,
                libc::SIGPIPE,
            ] {
                libc::signal(signal, libc::SIG_DFL);
            }
            for &fd in &fds {
                if fd > 2 && fd != gate && fd != lock_fd {
                    libc::close(fd);
                }
            }
            if libc::fcntl(gate, libc::F_SETFD, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok(command.spawn()?.id() as i32)
}

pub(crate) fn run_task(args: &[std::ffi::OsString]) -> Result<()> {
    let fd: i32 = args
        .get(2)
        .and_then(|a| a.to_str())
        .ok_or("missing task gate")?
        .parse()
        .map_err(|_| "invalid task gate")?;
    let mut gate = unsafe { File::from_raw_fd(fd) };
    let mut go = [0];
    if gate.read_exact(&mut go).is_err() || go != [b'G'] {
        return Err(crate::app::error::MslotdError::Exit(125));
    }
    drop(gate);
    let mut command = Command::new(args.get(3).ok_or("missing task command")?);
    command.args(&args[4..]);
    if std::env::var_os("SLURM_STEP_ID").is_some() {
        command.env("SLURM_TASK_PID", std::process::id().to_string());
    } else {
        command.env_remove("SLURM_TASK_PID");
    }
    let error = command.exec();
    eprintln!("exec failed: {error}");
    Err(crate::app::error::MslotdError::Exit(
        if std::env::var_os("SLURM_STEP_ID").is_none() {
            1
        } else {
            error.raw_os_error().unwrap_or(1)
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_dead_owner_cannot_authorize_task_release() {
        let root = std::env::temp_dir().join(format!("jp-closed-owner-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let spec = Execution {
            process_context: None,
            attempt: super::super::AttemptId {
                job: 44,
                generation: 0,
            },
            directory: root.clone(),
            command: vec!["/bin/sh".into(), "-c".into(), "touch executed".into()],
            cwd: root.clone(),
            env: vec![],
            tasks: 1,
            daemon_socket: root.join("missing"),
            input_fd: None,
            label: false,
            cancel_grace_ms: 0,
            cgroup: None,
        };
        let mut group = JobProcesses::held(&spec, -1, owner::closed_control(), 0, 2).unwrap();
        let mut descriptor = group.owner_descriptor();
        assert_eq!(unsafe { libc::poll(&mut descriptor, 1, 0) }, 1);
        assert!(group.release().is_err());
        watch::ExitWatch::new(&[group.pgid])
            .unwrap()
            .wait()
            .unwrap();
        assert!(group.observe(false).exited.unwrap());
        assert!(!root.join("executed").exists());
        assert!(!group.owner_departed());
        assert_eq!(group.owner_descriptor().fd, -1);
        drop(group);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn output_eof_is_consumed_while_tasks_are_still_running() {
        let root = std::env::temp_dir().join(format!("jp-eof-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let path = std::ffi::CString::new(root.join("gate").to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
        let spec = Execution {
            process_context: None,
            attempt: super::super::AttemptId {
                job: 43,
                generation: 0,
            },
            directory: root.clone(),
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                "exec 1>&- 2>&-; read reply < gate; exit 23".into(),
            ],
            cwd: root.clone(),
            env: vec![],
            tasks: 1,
            daemon_socket: root.join("missing"),
            input_fd: None,
            label: true,
            cancel_grace_ms: 0,
            cgroup: None,
        };
        let mut group = JobProcesses::held(&spec, -1, owner::test_control(), 0, 2).unwrap();
        group.release().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(180);
        loop {
            let observed = group.observe(false);
            assert!(!observed.exited.unwrap());
            if observed.output_complete {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "output EOF was not observed"
            );
            crate::util::wake::poll(&mut [group.output_descriptor()], Some(deadline)).unwrap();
        }
        assert_eq!(group.output_descriptor().fd, -1);
        let saved: os::GroupIdentity =
            serde_json::from_reader(File::open(root.join("group.json")).unwrap()).unwrap();
        let current = os::identity(group.pgid).unwrap().unwrap();
        assert!(
            saved
                .roots
                .iter()
                .any(|p| p.pid == current.pid && p.started == current.started)
        );
        std::fs::write(root.join("gate"), b"end\n").unwrap();
        watch::ExitWatch::new(&[group.pgid])
            .unwrap()
            .wait()
            .unwrap();
        assert!(group.observe(false).exited.unwrap());
        assert_eq!(group.finish().unwrap(), vec![Completion::Exited(23)]);
        assert_eq!(group.finish_output(), None);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn stop_observation_does_not_consume_an_exited_tasks_status() {
        let root = std::env::temp_dir().join(format!("jp-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let spec = Execution {
            process_context: None,
            attempt: super::super::AttemptId {
                job: 42,
                generation: 0,
            },
            directory: root.clone(),
            command: vec!["/bin/sh".into(), "-c".into(), "exit 23".into()],
            cwd: root.clone(),
            env: vec![],
            tasks: 1,
            daemon_socket: root.join("missing"),
            input_fd: None,
            label: false,
            cancel_grace_ms: 0,
            cgroup: None,
        };
        let mut group = JobProcesses::held(&spec, -1, owner::test_control(), 0, 2).unwrap();
        assert_eq!(group.live().unwrap(), vec![group.pgid]);
        group.release().unwrap();
        watch::ExitWatch::new(&[group.pgid])
            .unwrap()
            .wait()
            .unwrap();
        assert!(group.observe(false).exited.unwrap());
        assert!(group.observe(true).stop.is_none());
        assert!(group.observe(false).exited.unwrap());
        assert!(group.live().unwrap().is_empty());
        assert_eq!(group.finish().unwrap(), vec![Completion::Exited(23)]);
        assert!(group.signal(-1).is_ok());
        std::fs::remove_dir_all(root).unwrap();
    }
}
