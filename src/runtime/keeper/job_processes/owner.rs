use super::super::{Drained, Execution, persist};
use crate::app::error::Result;
use nix::libc;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;

#[cfg(target_os = "macos")]
unsafe extern "C" {
    fn responsibility_spawnattrs_setdisclaim(attr: *mut libc::posix_spawnattr_t, value: i32)
    -> i32;
    fn _NSGetEnviron() -> *mut *mut *mut libc::c_char;
}

pub(crate) fn prepare(_args: &[std::ffi::OsString]) -> Result<()> {
    #[cfg(target_os = "macos")]
    let args = _args;
    #[cfg(target_os = "macos")]
    if args
        .get(1)
        .is_some_and(|a| a == "__keeper" || a == "__attached")
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let command = crate::runtime::executable::command()?;
        let path = CString::new(command.get_program().as_bytes()).map_err(|e| e.to_string())?;
        unsafe extern "C" {
            fn responsibility_get_pid_responsible_for_pid(pid: i32) -> i32;
        }
        if unsafe { responsibility_get_pid_responsible_for_pid(libc::getpid()) == libc::getpid() } {
            return Ok(());
        }
        let mut values = vec![path.clone()];
        for arg in args.iter().skip(1) {
            values.push(CString::new(arg.as_bytes()).map_err(|e| e.to_string())?);
        }
        let mut pointers = values
            .iter()
            .map(|v| v.as_ptr().cast_mut())
            .collect::<Vec<_>>();
        pointers.push(std::ptr::null_mut());
        unsafe {
            let mut attr = std::mem::zeroed();
            let mut code = libc::posix_spawnattr_init(&mut attr);
            if code == 0 {
                code = responsibility_spawnattrs_setdisclaim(&mut attr, 1);
            }
            if code == 0 {
                code = libc::posix_spawnattr_setflags(&mut attr, libc::POSIX_SPAWN_SETEXEC as _);
            }
            if code == 0 {
                let mut pid = 0;
                code = libc::posix_spawn(
                    &mut pid,
                    path.as_ptr(),
                    std::ptr::null(),
                    &attr,
                    pointers.as_ptr(),
                    *_NSGetEnviron(),
                );
            }
            libc::posix_spawnattr_destroy(&mut attr);
            return Err(std::io::Error::from_raw_os_error(code).into());
        }
    }
    Ok(())
}

pub(in crate::runtime::keeper) fn run(
    mut spec: Execution,
    lease: Option<UnixStream>,
    lock: File,
) -> Result<()> {
    let stderr_fd = unsafe { libc::fcntl(2, libc::F_DUPFD_CLOEXEC, 3) };
    if stderr_fd < 0 {
        let error: crate::app::error::MslotdError = std::io::Error::last_os_error().into();
        startup_failed(&spec, &error);
        return Err(error);
    }
    let mut job_stderr = unsafe { File::from_raw_fd(stderr_fd) };
    let started = start(
        &mut spec,
        lease,
        lock.as_raw_fd(),
        stderr_fd,
        &mut job_stderr,
    );
    match started {
        Ok(started) => {
            drop(job_stderr);
            supervise(&spec, started.worker, started.channel, lock)
        }
        Err(error) => {
            startup_failed(&spec, &error);
            Err(error)
        }
    }
}

// Startup errors would otherwise only reach keeper.log, whose fd replaces the
// client's stderr early in the anchor. Record them in the attempt's result so
// the client and `scontrol show job` can still explain the exit.
fn startup_failed(spec: &Execution, error: &crate::app::error::MslotdError) {
    let _ = std::fs::create_dir_all(&spec.directory);
    let _ = persist(
        &spec.directory.join("result.json"),
        &Drained {
            attempt: spec.attempt,
            tasks: Vec::new(),
            output_error: None,
            reason: crate::runtime::engine::EndReason::LaunchFailed(format!(
                "keeper startup failed: {error}"
            )),
            max_rss_kb: None,
        },
    );
}

struct Started {
    worker: std::process::Child,
    channel: UnixStream,
}

fn start(
    spec: &mut Execution,
    lease: Option<UnixStream>,
    lock_fd: i32,
    stderr_fd: i32,
    job_stderr: &mut File,
) -> Result<Started> {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(spec.directory.join("keeper.log"))?;
    if unsafe { libc::dup2(log.as_raw_fd(), 2) } < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    drop(log);
    if unsafe { libc::flock(lock_fd, libc::LOCK_EX | libc::LOCK_NB) } < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if let Some(warning) = super::cgroup::join(spec.cgroup.as_deref().map(std::path::Path::new)) {
        spec.cgroup = None;
        let _ = writeln!(job_stderr, "mslotd: {warning}");
    }
    #[cfg(target_os = "linux")]
    super::os::subreaper()?;
    let client_group = unsafe { libc::getpgrp() };
    unsafe {
        libc::setpgid(0, 0);
        for signal in [
            libc::SIGINT,
            libc::SIGQUIT,
            libc::SIGTERM,
            libc::SIGHUP,
            libc::SIGTTOU,
        ] {
            libc::signal(signal, libc::SIG_IGN);
        }
    }
    let (mut channel, worker_channel) = UnixStream::pair()?;
    let control_fd = worker_channel.as_raw_fd();
    let lease_fd = lease.as_ref().map_or(-1, |stream| stream.as_raw_fd());
    let input_fd = spec.input_fd.unwrap_or(-1);
    let hook = std::env::var("MSLOTD_KEEPER_TEST_FD")
        .ok()
        .and_then(|v| v.parse::<i32>().ok());
    let fds = crate::util::fd::open_descriptors()?;
    let mut command = crate::runtime::executable::command()?;
    command.args([
        "__job_worker",
        &control_fd.to_string(),
        &lease_fd.to_string(),
        &lock_fd.to_string(),
        &client_group.to_string(),
        &stderr_fd.to_string(),
        &std::process::id().to_string(),
    ]);
    unsafe {
        command.pre_exec(move || {
            for fd in &fds {
                if *fd > 2
                    && ![control_fd, lease_fd, lock_fd, stderr_fd, input_fd].contains(fd)
                    && Some(*fd) != hook
                {
                    libc::close(*fd);
                }
            }
            for fd in [control_fd, lease_fd, lock_fd, stderr_fd, input_fd] {
                if fd >= 0 && libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
    let worker = command.spawn()?;
    drop(worker_channel);
    drop(lease);
    serde_json::to_writer(&mut channel, &spec)?;
    channel.write_all(b"\n")?;
    if let Some(fd) = spec.input_fd.take() {
        unsafe {
            libc::close(fd);
        }
    }
    spec.env = Vec::new();
    spec.command = Vec::new();
    Ok(Started { worker, channel })
}

fn supervise(
    spec: &Execution,
    mut worker: std::process::Child,
    mut channel: UnixStream,
    lock: File,
) -> Result<()> {
    enum Phase {
        Active,
        Drained,
        Published,
    }
    let mut phase = Phase::Active;
    let mut reader = BufReader::new(channel.try_clone()?);
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) if line.trim() == "G" && matches!(phase, Phase::Active) => {
                if channel.write_all(b"A\n").is_err() {
                    break;
                }
            }
            Ok(_) if line.trim() == "D" => {
                if let Err(error) =
                    super::os::finish_owned(unsafe { libc::getpid() }, worker.id() as i32, &[])
                {
                    eprintln!("owned process cleanup: {error}");
                    break;
                }
                phase = Phase::Drained;
                if channel.write_all(b"A\n").is_err() {
                    break;
                }
            }
            Ok(_) if line.starts_with("P ") => {
                if !matches!(phase, Phase::Drained) {
                    break;
                }
                let result: Drained = serde_json::from_str(&line[2..])?;
                std::fs::create_dir_all(&spec.directory)?;
                persist(&spec.directory.join("result.json"), &result)?;
                phase = Phase::Published;
                if channel.write_all(b"A\n").is_err() {
                    break;
                }
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    drop(reader);
    drop(channel);
    let _ = worker.wait();
    if matches!(phase, Phase::Active) {
        super::os::finish_owned(unsafe { libc::getpid() }, -1, &[])?;
    }
    #[cfg(target_os = "linux")]
    while unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) } > 0 {}
    if !spec.directory.join("result.json").exists() {
        persist(
            &spec.directory.join("result.json"),
            &Drained {
                attempt: spec.attempt,
                tasks: vec![],
                output_error: None,
                reason: crate::runtime::engine::EndReason::KeeperLost,
                max_rss_kb: None,
            },
        )?;
    }
    drop(lock);
    Ok(())
}

pub(crate) fn worker(args: &[std::ffi::OsString]) -> Result<()> {
    let fd = |index: usize| -> Result<i32> {
        args.get(index)
            .and_then(|v| v.to_str())
            .ok_or("missing worker descriptor")?
            .parse()
            .map_err(|_| "invalid worker descriptor".into())
    };
    let control = unsafe { UnixStream::from_raw_fd(fd(2)?) };
    let lease = fd(3)?;
    let lock = unsafe { File::from_raw_fd(fd(4)?) };
    let mut line = String::new();
    BufReader::new(control.try_clone()?).read_line(&mut line)?;
    let spec = serde_json::from_str(&line)?;
    drop(line);
    super::super::CHECKPOINT_OWNER.store(control.as_raw_fd(), std::sync::atomic::Ordering::Relaxed);
    #[cfg(target_os = "linux")]
    super::os::subreaper()?;
    super::super::execute(
        spec,
        (lease >= 0).then(|| unsafe { UnixStream::from_raw_fd(lease) }),
        lock,
        Control {
            pid: fd(7)?,
            socket: Some(control),
            scope: Scope::Gated,
            takeover: cfg!(target_os = "linux"),
        },
        fd(5)?,
        unsafe { File::from_raw_fd(fd(6)?) },
    )
}

#[derive(PartialEq, Eq)]
enum Scope {
    Gated,
    Released,
    Drained,
}
pub(in crate::runtime::keeper) struct Control {
    pub(super) pid: i32,
    socket: Option<UnixStream>,
    scope: Scope,
    takeover: bool,
}
impl Control {
    pub(super) fn descriptor(&self) -> libc::pollfd {
        libc::pollfd {
            fd: self.socket.as_ref().map_or(-1, AsRawFd::as_raw_fd),
            events: libc::POLLIN,
            revents: 0,
        }
    }
    pub(super) fn departed(&mut self) -> bool {
        self.socket.take();
        super::super::CHECKPOINT_OWNER.store(-2, std::sync::atomic::Ordering::Relaxed);
        self.scope == Scope::Drained || (self.scope == Scope::Released && self.takeover)
    }
    pub(super) fn release(&mut self) -> Result<()> {
        self.request("G")?;
        self.scope = Scope::Released;
        Ok(())
    }
    pub(super) fn finish(&mut self, managed: &[i32]) -> Result<()> {
        if self.scope == Scope::Drained {
            return Ok(());
        }
        let result = self.request("D");
        if result.is_err() {
            self.departed();
            if self.scope == Scope::Released {
                if !self.takeover {
                    return result;
                }
                super::os::finish_owned(unsafe { libc::getpid() }, -1, managed)?;
            }
        }
        let gated_loss = result.is_err() && self.scope == Scope::Gated;
        self.scope = Scope::Drained;
        if gated_loss { result } else { Ok(()) }
    }
    pub(super) fn publish(&mut self, directory: &std::path::Path, result: &Drained) -> Result<()> {
        if result.reason == crate::runtime::engine::EndReason::KeeperLost {
            return Err("ownership loss requires daemon recovery".into());
        }
        if self.scope != Scope::Drained {
            return Err("cannot publish before ownership cleanup".into());
        }
        if self
            .request(&format!("P {}", serde_json::to_string(result)?))
            .is_ok()
        {
            return Ok(());
        }
        self.departed();
        std::fs::create_dir_all(directory)?;
        persist(&directory.join("result.json"), result)
    }
    fn request(&mut self, request: &str) -> Result<()> {
        let channel = self.socket.as_mut().ok_or("ownership anchor is gone")?;
        writeln!(channel, "{request}")?;
        let mut line = String::new();
        BufReader::new(channel.try_clone()?).read_line(&mut line)?;
        if line.trim() != "A" {
            return Err("ownership anchor could not finish the operation".into());
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) fn test_control() -> Control {
    let (client, server) = UnixStream::pair().unwrap();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(server);
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            if reader.get_mut().write_all(b"A\n").is_err() {
                break;
            }
        }
    });
    Control {
        pid: unsafe { libc::getpid() },
        socket: Some(client),
        scope: Scope::Gated,
        takeover: false,
    }
}

#[cfg(test)]
pub(super) fn closed_control() -> Control {
    let (client, server) = UnixStream::pair().unwrap();
    drop(server);
    Control {
        pid: unsafe { libc::getpid() },
        socket: Some(client),
        scope: Scope::Gated,
        takeover: false,
    }
}
