use super::client_session::{Effect, Event, Session};
use super::keeper::{AttemptId, Execution};
use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::model::job::{JobRecord, SubmitRequest};
use crate::proto::channel::Channel;
use crate::proto::ipc::{Request, Response};
use crate::runtime::deadlines::{Deadline, DeadlineBook, next_wake};
use nix::libc;
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::Child;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct IoOptions<'a> {
    pub stdout_path: Option<&'a std::path::Path>,
    pub stderr_path: Option<&'a std::path::Path>,
    pub label_output: bool,
    pub broadcast_input: bool,
}
#[derive(Serialize, Deserialize)]
struct Startup {
    config: AppConfig,
    job: JobRecord,
    command: Vec<String>,
    label: bool,
    stdout: Option<String>,
    stderr: Option<String>,
    announce: bool,
    input_fd: Option<i32>,
    #[serde(default)]
    cgroup: Option<String>,
}

struct Active {
    child: Child,
    lease: Option<UnixStream>,
    input: Option<super::input::Sender>,
}

pub(crate) fn run(
    config: &AppConfig,
    request: SubmitRequest,
    command: &[String],
    io: IoOptions<'_>,
    announce: bool,
) -> Result<()> {
    config.ensure_dirs()?;
    let ticket = format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let mut ticket_lock = Some(
        super::keeper::attempt_lock(&config.run_dir.join(&ticket))?
            .ok_or("ticket already owned")?,
    );
    super::keeper::checkpoint("ticket_locked")?;
    let parent = if announce {
        None
    } else {
        std::env::var("SLURM_JOB_ID")
            .ok()
            .map(|s| s.parse::<i64>().map_err(|_| "invalid SLURM_JOB_ID"))
            .transpose()?
    };
    let mut submission = Some(Request::SubmitAttached {
        request,
        ticket: ticket.clone(),
        parent,
        implicit_step: !announce && parent.is_none(),
    });
    let mut wake = crate::util::wake::Wake::new(&[
        libc::SIGINT,
        libc::SIGTERM,
        libc::SIGHUP,
        libc::SIGCHLD,
        libc::SIGTSTP,
        libc::SIGCONT,
    ])?;
    let mut connection: Option<Channel> = None;
    let mut deadlines = DeadlineBook::default();
    deadlines.monotonic(Deadline::RetryConnectAt, Instant::now());
    deadlines.monotonic(
        Deadline::SubmissionExpires,
        Instant::now() + config.message_timeout(),
    );
    let mut connected = false;
    let mut backoff = Duration::from_millis(100);
    let mut session = Session::new();
    let mut active: Option<Active> = None;
    loop {
        let due = deadlines.consume(0, Instant::now());
        if !session.accepted() && due.contains(&Deadline::SubmissionExpires) {
            if connected {
                return Err("timed out waiting for the daemon to accept the job".into());
            }
            return Err("daemon is not running; start it with `mslotd service start`".into());
        }
        if !session.bound() && connection.is_none() && due.contains(&Deadline::RetryConnectAt) {
            match Channel::connect(&config.socket_path) {
                Ok(mut channel) => {
                    if !connected {
                        connected = true;
                        deadlines.monotonic(
                            Deadline::SubmissionExpires,
                            Instant::now() + config.message_timeout(),
                        );
                    }
                    if session.accepted() {
                        channel.send(&Request::Resume {
                            ticket: ticket.clone(),
                        })?;
                    } else {
                        channel.send(submission.as_ref().unwrap())?;
                    }
                    channel.send(&Request::ClientSuspension {
                        suspended: session.suspended(),
                    })?;
                    connection = Some(channel);
                    deadlines.cancel(Deadline::RetryConnectAt);
                    backoff = Duration::from_millis(100);
                }
                Err(_) => {
                    deadlines.monotonic(Deadline::RetryConnectAt, Instant::now() + backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                }
            }
        }
        if let Some(channel) = &mut connection {
            let result = (|| -> Result<()> {
                channel.flush()?;
                while let Some(response) = channel.receive::<Response>()? {
                    match response {
                        Response::ClientSuspended { suspended: true }
                            if session.attempt().is_none() =>
                        {
                            unsafe {
                                libc::kill(libc::getpid(), libc::SIGSTOP);
                            }
                            session.on(Event::Resumed);
                            channel.send(&Request::ClientSuspension { suspended: false })?;
                        }
                        Response::ClientSuspended { .. } => {}
                        Response::Accepted { .. } => {
                            if !session.accepted() {
                                super::keeper::checkpoint("submitted")?;
                            }
                            if !session.accepted() && parent.is_some() {
                                eprintln!("srun: step creation waiting for allocation resources");
                            }
                            session.on(Event::Accepted);
                            submission.take();
                        }
                        Response::Start {
                            job,
                            config: assignment_config,
                            cgroup,
                        } => {
                            if !session.accepted() {
                                super::keeper::checkpoint("submitted")?;
                            }
                            session.on(Event::Accepted);
                            submission.take();
                            let attempt = AttemptId {
                                job: job.id,
                                generation: job.requeue_count,
                            };
                            if session.attempt() == Some(attempt) {
                                continue;
                            }
                            if active.is_some() {
                                return Err("different attempt while keeper is running".into());
                            }
                            if announce {
                                eprintln!("salloc: Granted job allocation {}", job.id);
                            }
                            let input = io
                                .broadcast_input
                                .then(super::input::Sender::pair)
                                .transpose()?;
                            let input_fd = input.as_ref().map(|(_, worker)| worker.as_raw_fd());
                            let startup = Startup {
                                config: *assignment_config,
                                job: *job,
                                command: command.to_vec(),
                                label: io.label_output,
                                stdout: io.stdout_path.map(|p| p.to_string_lossy().into_owned()),
                                stderr: io.stderr_path.map(|p| p.to_string_lossy().into_owned()),
                                announce,
                                input_fd,
                                cgroup,
                            };
                            let (mut client, keeper) = UnixStream::pair()?;
                            let fd = keeper.as_raw_fd();
                            let mut command = crate::runtime::executable::command()?;
                            command.arg("__attached").arg(fd.to_string());
                            let hook = std::env::var("MSLOTD_KEEPER_TEST_FD")
                                .ok()
                                .and_then(|v| v.parse::<i32>().ok());
                            let fds = crate::util::fd::open_descriptors()?;
                            unsafe {
                                command.pre_exec(move || {
                                    for &other in &fds {
                                        if other > 2
                                            && other != fd
                                            && Some(other) != input_fd
                                            && Some(other) != hook
                                        {
                                            libc::close(other);
                                        }
                                    }
                                    if let Some(input) = input_fd
                                        && libc::fcntl(input, libc::F_SETFD, 0) < 0
                                    {
                                        return Err(std::io::Error::last_os_error());
                                    }
                                    if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                                        return Err(std::io::Error::last_os_error());
                                    }
                                    Ok(())
                                });
                            }
                            let child = command.spawn()?;
                            drop(keeper);
                            serde_json::to_writer(&mut client, &startup)?;
                            client.write_all(b"\n")?;
                            client.set_nonblocking(true)?;
                            let effect = session.on(Event::Start(attempt));
                            if effect == Some(Effect::Launch { suspend: true }) {
                                let _ = client.write_all(&[libc::SIGTSTP as u8]);
                            }
                            active = Some(Active {
                                child,
                                lease: Some(client),
                                input: input.map(|(sender, _)| sender),
                            });
                        }
                        Response::KeeperBound { attempt } => {
                            if Some(attempt) == session.attempt() {
                                session.on(Event::Bound(session.attempt().unwrap()));
                                ticket_lock.take();
                            }
                        }
                        Response::Rejected if active.is_some() => {
                            session.on(Event::Bound(session.attempt().unwrap()));
                            ticket_lock.take();
                        }
                        Response::Rejected => return Err(MslotdError::Exit(1)),
                        Response::Error { message } => return Err(message.into()),
                        _ => return Err("unexpected client response".into()),
                    }
                }
                Ok(())
            })();
            if let Err(error) = result {
                if matches!(error, MslotdError::Exit(_))
                    || matches!(&error,MslotdError::Message(m) if m!="connection EOF")
                {
                    return Err(error);
                }
                connection = None;
                if !session.bound() {
                    deadlines.monotonic(Deadline::RetryConnectAt, Instant::now() + backoff);
                }
            }
        }
        if session.accepted() {
            deadlines.cancel(Deadline::SubmissionExpires);
        }
        if session.bound() {
            connection = None;
            deadlines.cancel(Deadline::RetryConnectAt);
        }
        let signals = wake.take();
        for (signal, event) in [
            (libc::SIGCONT, Event::Resumed),
            (libc::SIGTSTP, Event::Suspend),
        ] {
            if signals & (1 << signal) != 0 {
                match session.on(event) {
                    Some(Effect::Signal(signal)) => {
                        if let Some(client) = active.as_mut().and_then(|a| a.lease.as_mut()) {
                            let byte = if signal == libc::SIGCONT {
                                b'C'
                            } else {
                                signal as u8
                            };
                            let _ = client.write_all(&[byte]);
                        }
                    }
                    Some(Effect::SuspendPending) => {
                        if let Some(channel) = &mut connection {
                            channel.send(&Request::ClientSuspension { suspended: true })?;
                        }
                    }
                    _ => {}
                }
            }
        }
        for signal in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
            if signals & (1 << signal) != 0 {
                if let Some(lease) = active.as_mut().and_then(|a| a.lease.as_mut()) {
                    let _ = lease.write_all(&[signal as u8]);
                } else {
                    return Err(MslotdError::Exit(1));
                }
            }
        }
        if let Some(client) = active.as_mut().and_then(|a| a.lease.as_mut()) {
            let mut byte = [0];
            match client.read(&mut byte) {
                Ok(0) => active.as_mut().unwrap().lease = None,
                Ok(_) if byte[0] == b'T' => unsafe {
                    libc::kill(libc::getpid(), libc::SIGSTOP);
                },
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(_) => active.as_mut().unwrap().lease = None,
            }
        }
        if let Some(running) = &mut active
            && running.child.try_wait()?.is_some()
            && running.lease.is_none()
        {
            if !session.bound()
                && let Some(attempt) = session.attempt()
                && let Some(c) = &mut connection
            {
                let _ = c.send(&Request::Abort { attempt });
                let _ = c.flush();
            }
            let attempt = session
                .attempt()
                .ok_or("keeper exited without an attempt")?;
            let path = super::keeper_runtime::KeeperRuntime::directory_config(config, attempt)
                .join("result.json");
            let file = match std::fs::File::open(path) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Err(MslotdError::Exit(1));
                }
                Err(error) => return Err(error.into()),
            };
            let result: super::keeper::Drained = serde_json::from_reader(file)?;
            if result.attempt != attempt {
                return Err("result attempt mismatch".into());
            }
            if let Some(error) = &result.output_error {
                eprintln!("output delivery failed: {error}");
            }
            if let super::engine::EndReason::LaunchFailed(error) = &result.reason {
                eprintln!("launch failed: {error}");
            }
            let code = completion_code(&result, announce);
            return if code == 0 {
                Ok(())
            } else {
                Err(MslotdError::Exit(code))
            };
        }

        let mut fds = vec![wake.descriptor()];
        if let Some(c) = &connection {
            fds.push(c.descriptor());
        }
        if let Some(client) = active.as_ref().and_then(|a| a.lease.as_ref()) {
            fds.push(libc::pollfd {
                fd: client.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            });
        }
        let input_index = fds.len();
        if let Some(input) = active.as_ref().and_then(|a| a.input.as_ref()) {
            fds.extend(input.descriptors());
        }
        crate::util::wake::poll(&mut fds, next_wake(&deadlines).monotonic)?;
        if let Some(input) = active.as_mut().and_then(|a| a.input.as_mut()) {
            input.ready(&fds[input_index..])?;
        }
        if let Some(channel) = &mut connection {
            channel.ready(fds[1].revents);
        }
    }
}

pub(crate) fn internal(args: &[std::ffi::OsString]) -> Result<()> {
    let fd: i32 = args
        .get(2)
        .and_then(|a| a.to_str())
        .ok_or("missing lease")?
        .parse()
        .map_err(|_| "invalid lease")?;
    let mut lease = unsafe { UnixStream::from_raw_fd(fd) };
    let mut line = Vec::new();
    loop {
        let mut byte = [0];
        lease.read_exact(&mut byte)?;
        if byte[0] == b'\n' {
            break;
        }
        line.push(byte[0]);
    }
    let startup: Startup = serde_json::from_slice(&line)?;
    drop(line);
    let config = startup.config;
    let job = startup.job;
    let id = AttemptId {
        job: job.id,
        generation: job.requeue_count,
    };
    let directory = super::keeper_runtime::KeeperRuntime::directory_config(&config, id);
    let lock = super::keeper::attempt_lock(&directory)?.ok_or("attempt already owned")?;
    super::keeper::checkpoint("ready")?;
    let mut environment = super::slurm_env::build(&config, &job, std::env::vars());
    if !startup.announce {
        if let Some(context) = &job.process_context {
            environment.insert("SLURM_UMASK".into(), format!("{:04o}", context.umask));
        }
        environment.insert("SLURM_STEP_ID".into(), job.step_id.unwrap_or(0).to_string());
        environment.insert("SLURM_STEP_NAME".into(), job.name.clone());
        environment.insert("SLURM_NTASKS".into(), job.requested_tasks.to_string());
        environment.insert(
            "SLURM_STEP_NUM_TASKS".into(),
            job.requested_tasks.to_string(),
        );
    }
    if !job.assigned_gpu_ids.is_empty() {
        environment.insert(
            "SLURM_JOB_GPUS".into(),
            crate::store::support::join_gpu_ids(&job.assigned_gpu_ids),
        );
        environment.insert(
            "CUDA_VISIBLE_DEVICES".into(),
            crate::store::support::join_gpu_ids(&job.assigned_gpu_ids),
        );
    }
    let env = environment.into_iter().collect();
    if let Some(context) = &job.process_context {
        unsafe { libc::umask(context.umask) };
    }
    let mut outputs = std::collections::BTreeMap::<std::path::PathBuf, std::fs::File>::new();
    for (path, target) in [(startup.stdout, 1), (startup.stderr, 2)] {
        if let Some(path) = path {
            let path = crate::submit::sbatch::expand_output_pattern(
                &path,
                job.parent_job_id.unwrap_or(job.id),
                &job.name,
                &job.user_name,
                &config.hostname,
                job.array_job_id,
                job.array_task_id,
            );
            let path = std::path::Path::new(&job.cwd).join(path);
            let file = if let Some(file) = outputs.get(&path) {
                file.try_clone()?
            } else {
                std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&path)?
            };
            if unsafe { libc::dup2(file.as_raw_fd(), target) } < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            outputs.insert(path, file);
        }
    }
    let spec = Execution {
        process_context: job.process_context.clone(),
        attempt: id,
        directory: directory.clone(),
        command: startup.command,
        cwd: job.cwd.into(),
        env,
        tasks: if startup.announce {
            1
        } else {
            job.requested_tasks
        },
        daemon_socket: config.socket_path.clone(),
        label: startup.label,
        cancel_grace_ms: config.cancel_grace_secs.saturating_mul(1000),
        input_fd: startup.input_fd,
        cgroup: startup.cgroup,
    };
    drop(job.export_env);
    super::keeper::run_locked(spec, Some(lease), lock)?;
    let result: super::keeper::Drained =
        serde_json::from_reader(std::fs::File::open(directory.join("result.json"))?)?;
    let code = completion_code(&result, startup.announce);
    if code == 0 {
        Ok(())
    } else {
        Err(MslotdError::Exit(code))
    }
}

fn completion_code(result: &super::keeper::Drained, allocation: bool) -> i32 {
    if result.output_error.is_some()
        || matches!(
            result.reason,
            super::engine::EndReason::KeeperLost | super::engine::EndReason::LaunchFailed(_)
        )
    {
        return 1;
    }
    if allocation && let Some(super::keeper::Completion::Signalled(signal)) = result.tasks.first() {
        return if matches!(
            *signal,
            libc::SIGHUP | libc::SIGINT | libc::SIGQUIT | libc::SIGKILL
        ) {
            0
        } else {
            1
        };
    }
    result
        .tasks
        .iter()
        .filter_map(|c| match c {
            super::keeper::Completion::Exited(0) => None,
            super::keeper::Completion::Exited(code) => Some(*code),
            super::keeper::Completion::Signalled(signal) => Some(128 + signal),
        })
        .max()
        .unwrap_or(0)
}
