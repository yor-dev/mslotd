mod job_processes;
pub(crate) use job_processes::{
    ProcessIdentity, cgroup, owner as ownership, process_identity, recovery, saved_cgroup,
    saved_owners,
};
mod session;

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::{Duration, Instant};

use nix::libc;
use serde::{Deserialize, Serialize};

use crate::app::error::{MslotdError, Result};
use job_processes::JobProcesses;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct AttemptId {
    pub job: i64,
    pub generation: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Completion {
    Exited(i32),
    Signalled(i32),
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Drained {
    pub attempt: AttemptId,
    pub tasks: Vec<Completion>,
    pub output_error: Option<String>,
    pub reason: crate::runtime::engine::EndReason,
    pub max_rss_kb: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Execution {
    #[serde(default)]
    pub(crate) process_context: Option<crate::model::process_context::ProcessContext>,
    pub attempt: AttemptId,
    pub directory: PathBuf,
    pub command: Vec<String>,
    pub cwd: PathBuf,
    pub env: Vec<(String, String)>,
    pub tasks: u32,
    pub daemon_socket: PathBuf,
    pub label: bool,
    pub cancel_grace_ms: u64,
    #[serde(default)]
    pub input_fd: Option<i32>,
    #[serde(default)]
    pub cgroup: Option<String>,
}

pub(crate) fn checkpoint(phase: &str) -> Result<()> {
    let Some(fd) = std::env::var_os("MSLOTD_KEEPER_TEST_FD") else {
        return Ok(());
    };
    let fd: i32 = fd
        .to_str()
        .ok_or("invalid test fd")?
        .parse()
        .map_err(|_| MslotdError::from("invalid test fd"))?;
    let mut channel = unsafe { File::from_raw_fd(libc::dup(fd)) };
    let owner = CHECKPOINT_OWNER.load(Ordering::Relaxed);
    if owner == -2 {
        return Ok(());
    }
    let mut guard = [libc::pollfd {
        fd: owner,
        events: libc::POLLIN,
        revents: 0,
    }];
    crate::util::wake::poll(&mut guard, Some(Instant::now()))?;
    if guard[0].revents != 0 {
        CHECKPOINT_OWNER.store(-2, Ordering::Relaxed);
        return Ok(());
    }
    channel.write_all(phase.as_bytes())?;
    channel.write_all(b"\n")?;
    let mut fds = [
        libc::pollfd {
            fd: channel.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        guard[0],
    ];
    loop {
        crate::util::wake::poll(&mut fds, None)?;
        if fds[1].revents != 0 {
            CHECKPOINT_OWNER.store(-2, Ordering::Relaxed);
            return Ok(());
        }
        if fds[0].revents != 0 {
            break;
        }
    }
    let mut ack = [0];
    channel.read_exact(&mut ack)?;
    Ok(())
}

static CHECKPOINT_OWNER: AtomicI32 = AtomicI32::new(-1);

static CHILD_EVENTS: AtomicBool = AtomicBool::new(false);
static SIGNAL: AtomicI32 = AtomicI32::new(0);
static WAKE_FD: AtomicI32 = AtomicI32::new(-1);

extern "C" fn receive_signal(signal: i32) {
    if signal == libc::SIGCHLD {
        CHILD_EVENTS.store(true, Ordering::Relaxed);
    } else {
        SIGNAL.store(signal, Ordering::Relaxed);
    }
    unsafe {
        #[cfg(target_os = "macos")]
        let errno = libc::__error();
        #[cfg(target_os = "linux")]
        let errno = libc::__errno_location();
        let saved = *errno;
        libc::write(WAKE_FD.load(Ordering::Relaxed), b"S".as_ptr().cast(), 1);
        *errno = saved;
    }
}

fn persist(path: &Path, value: &impl Serialize) -> Result<()> {
    let temporary = path.with_extension("tmp");
    let mut file = File::create(&temporary)?;
    serde_json::to_writer(&mut file, value)?;
    file.sync_all()?;
    checkpoint("synced")?;
    fs::rename(temporary, path)?;
    checkpoint("renamed")?;
    File::open(path.parent().ok_or("result path has no parent")?)?.sync_all()?;
    Ok(())
}

pub(crate) fn attempt_lock(directory: &Path) -> Result<Option<File>> {
    fs::create_dir_all(directory)?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join("keeper.lock"))?;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(Some(file));
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::WouldBlock {
        Ok(None)
    } else {
        Err(error.into())
    }
}

pub(crate) fn run_locked(spec: Execution, lease: Option<UnixStream>, lock: File) -> Result<()> {
    ownership::run(spec, lease, lock)
}

enum Client {
    Batch,
    Attached(UnixStream),
    Gone,
}
enum Link {
    Offline { retry: Instant, backoff: Duration },
    Online(crate::proto::channel::Channel),
}
struct Executor {
    session: session::Session,
    group: JobProcesses,
    client: Client,
    link: Link,
    spec: Execution,
}
impl Executor {
    fn side(result: Result<()>) {
        if let Err(error) = result {
            eprintln!("job side concern: {error}");
        }
    }
    fn event(&mut self, event: session::Event) -> Result<()> {
        use session::{Effect as F, Event as E};
        let Some(effect) = self.session.on(event) else {
            return Ok(());
        };
        match effect {
            F::Release => {
                Self::side(checkpoint("go"));
                if let Err(error) = self.group.release() {
                    eprintln!("gate release: {error}");
                    self.event(E::OwnerLost)?;
                }
                Self::side(checkpoint("released"));
            }
            F::Continue => {
                self.group.handoff();
                Self::side(self.group.signal(libc::SIGCONT));
            }
            F::Signal(signal) => {
                Self::side(self.group.signal(libc::SIGCONT));
                Self::side(self.group.signal(signal));
                self.group.close_gate();
            }
            F::Kill => {
                self.group.abandon_output();
                Self::side(self.group.end_all());
            }
            F::AbandonOutput => self.group.abandon_output(),
            F::SuspendClient => {
                self.group.restore();
                if let Client::Attached(client) = &mut self.client
                    && let Err(error) = client.write_all(b"T")
                {
                    eprintln!("client stop notification: {error}");
                    self.client = Client::Gone;
                    self.event(E::ClientLost)?;
                }
            }
            F::Drain => {
                Self::side(checkpoint("exited"));
                let tasks = self.group.finish().map_err(|error| {
                    eprintln!("task status: {error}");
                    error.to_string()
                });
                Self::side(checkpoint("reaped"));
                self.group.restore();
                self.event(E::Reaped(tasks))?;
            }
            F::Publish {
                tasks,
                reason,
                output_error,
            } => {
                self.group.publish(&Drained {
                    attempt: self.spec.attempt,
                    tasks,
                    reason,
                    output_error,
                    max_rss_kb: self.group.max_rss_kb,
                })?;
                self.event(E::Published)?;
                self.client = Client::Gone;
                if let Link::Online(channel) = &mut self.link {
                    Self::side(channel.send(&crate::proto::ipc::Request::Finished {
                        attempt: self.spec.attempt,
                    }));
                }
            }
        }
        Ok(())
    }
    fn stop(&mut self, reason: crate::runtime::engine::EndReason, signal: i32) -> Result<()> {
        self.event(session::Event::Stop {
            reason,
            signal,
            until: Instant::now() + Duration::from_millis(self.spec.cancel_grace_ms),
        })
    }
    fn daemon(&mut self) -> Result<bool> {
        use crate::proto::{
            channel::Channel,
            ipc::{Request, Response},
        };
        use session::{Event as E, Phase as P};
        let link = std::mem::replace(
            &mut self.link,
            Link::Offline {
                retry: Instant::now(),
                backoff: Duration::from_millis(100),
            },
        );
        let mut channel = match link {
            Link::Offline { retry, backoff } => {
                if self.session.phase() == &P::Published {
                    return Ok(true);
                }
                if Instant::now() < retry {
                    self.link = Link::Offline { retry, backoff };
                    return Ok(false);
                }
                match Channel::connect(&self.spec.daemon_socket).and_then(|mut c| {
                    c.send(&Request::Registered {
                        attempt: self.spec.attempt,
                        pgid: self.group.pgid,
                    })?;
                    Ok(c)
                }) {
                    Ok(c) => c,
                    Err(_) => {
                        self.link = Link::Offline {
                            retry: Instant::now() + backoff,
                            backoff: (backoff * 2).min(Duration::from_secs(1)),
                        };
                        return Ok(false);
                    }
                }
            }
            Link::Online(channel) => channel,
        };
        let receive = (|| -> Result<bool> {
            channel.flush()?;
            while let Some(response) = channel.receive::<Response>()? {
                match response {
                    Response::Go => self.event(E::Go)?,
                    Response::Stop { reason } => self.stop(reason, libc::SIGTERM)?,
                    Response::Signal {
                        signal,
                        roots_only,
                        exclude,
                    } => Self::side(self.group.signal_tasks(signal, roots_only, &exclude)),
                    Response::Rejected => self.event(E::ClientLost)?,
                    Response::Committed if self.session.phase() == &P::Published => {
                        return Ok(true);
                    }
                    _ => {}
                }
            }
            Ok(false)
        })();
        match receive {
            Ok(done) => {
                self.link = Link::Online(channel);
                Ok(done)
            }
            Err(error) => {
                if self.session.phase() == &P::Published {
                    return Ok(true);
                }
                eprintln!("daemon disconnected: {error}");
                self.link = Link::Offline {
                    retry: Instant::now() + Duration::from_millis(100),
                    backoff: Duration::from_millis(200),
                };
                Ok(false)
            }
        }
    }
}

fn execute(
    mut spec: Execution,
    lease: Option<UnixStream>,
    lock: File,
    owner: ownership::Control,
    client_group: i32,
    job_stderr: File,
) -> Result<()> {
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } < 0
        || unsafe { libc::fcntl(lock.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0
    {
        return Err(std::io::Error::last_os_error().into());
    }
    checkpoint("started")?;
    checkpoint("locked")?;
    let (mut wake_reader, wake_writer) = crate::util::wake::notification()?;
    WAKE_FD.store(wake_writer.as_raw_fd(), Ordering::Relaxed);
    unsafe {
        if libc::getpgrp() != libc::getpid() && libc::setpgid(0, 0) < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        libc::signal(libc::SIGTTOU, libc::SIG_IGN);
        for signal in [
            libc::SIGHUP,
            libc::SIGINT,
            libc::SIGQUIT,
            libc::SIGTERM,
            libc::SIGCHLD,
        ] {
            libc::signal(signal, receive_signal as *const () as libc::sighandler_t);
        }
    }
    let group = JobProcesses::held(
        &spec,
        lock.as_raw_fd(),
        owner,
        client_group,
        job_stderr.as_raw_fd(),
    )?;
    drop(job_stderr);
    spec.env = Vec::new();
    spec.command = Vec::new();
    let client = if let Some(lease) = lease {
        if let Err(error) = lease.set_nonblocking(true) {
            eprintln!("client lease: {error}");
            Client::Gone
        } else {
            Client::Attached(lease)
        }
    } else {
        Client::Batch
    };
    let mut executor = Executor {
        session: session::Session::new(),
        group,
        client,
        link: Link::Offline {
            retry: Instant::now(),
            backoff: Duration::from_millis(100),
        },
        spec,
    };
    if matches!(executor.client, Client::Gone) {
        executor.event(session::Event::ClientLost)?;
    }
    let mut next_sample = Instant::now() + Duration::from_secs(1);
    loop {
        use session::{Event as E, Phase as P};
        let mut bytes = [0; 128];
        while wake_reader.read(&mut bytes).is_ok_and(|n| n > 0) {}
        if CHILD_EVENTS.swap(false, Ordering::Relaxed) {
            executor.group.reap_adopted();
        }
        let signal = SIGNAL.swap(0, Ordering::Relaxed);
        if signal != 0 {
            executor.stop(crate::runtime::engine::EndReason::Natural, signal)?;
        }
        if let Client::Attached(client) = &mut executor.client {
            let mut byte = [0];
            match client.read(&mut byte) {
                Ok(0) => {
                    executor.client = Client::Gone;
                    executor.event(E::ClientLost)?;
                }
                Ok(_) if byte[0] == b'C' => executor.event(E::Continue)?,
                Ok(_) if byte[0] == libc::SIGTSTP as u8 => {
                    Executor::side(executor.group.signal(libc::SIGTSTP))
                }
                Ok(_) => executor.stop(
                    crate::runtime::engine::EndReason::Natural,
                    i32::from(byte[0]),
                )?,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) => {
                    eprintln!("client disconnected: {e}");
                    executor.client = Client::Gone;
                    executor.event(E::ClientLost)?;
                }
            }
        }
        if executor.daemon()? {
            return Ok(());
        }
        if executor
            .session
            .deadline()
            .is_some_and(|at| Instant::now() >= at)
        {
            executor.event(E::Deadline)?;
        }
        if Instant::now() >= next_sample {
            executor.group.sample_peak_rss();
            next_sample = Instant::now() + Duration::from_secs(1);
        }
        let observation = executor.group.observe(
            matches!(executor.client, Client::Attached(_))
                && executor.session.phase() == &P::Running,
        );
        if let Some(stop) = observation.stop {
            executor.event(E::TaskStopped {
                terminal_request: matches!(stop, job_processes::Stop::TerminalRequest),
            })?;
        }
        if executor.session.waits_for_tasks() {
            match observation.exited {
                Ok(true) => executor.event(E::TasksExited)?,
                Ok(false) => {}
                Err(error) => {
                    eprintln!("task observation: {error}");
                    executor.event(E::TasksExited)?;
                }
            }
        }
        if matches!(executor.session.phase(), P::Delivering { .. }) {
            if observation.output_complete {
                let error = executor.group.finish_output();
                executor.event(E::OutputComplete(error))?;
            } else {
                Executor::side(checkpoint("output_wait"));
            }
        }
        let client_fd = if let Client::Attached(client) = &executor.client {
            client.as_raw_fd()
        } else {
            -1
        };
        let descriptor = if let Link::Online(channel) = &executor.link {
            channel.descriptor()
        } else {
            libc::pollfd {
                fd: -1,
                events: 0,
                revents: 0,
            }
        };
        let mut fds = [
            executor.group.output_descriptor(),
            libc::pollfd {
                fd: wake_reader.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: client_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            descriptor,
            executor.group.owner_descriptor(),
        ];
        let retry = if let Link::Offline { retry, .. } = &executor.link {
            Some(*retry)
        } else {
            None
        };
        let until = retry
            .into_iter()
            .chain(executor.session.deadline())
            .chain(Some(next_sample))
            .min();
        crate::util::wake::poll(&mut fds, until)?;
        if let Link::Online(channel) = &mut executor.link {
            channel.ready(fds[3].revents);
        }
        if fds[4].revents != 0 && !executor.group.owner_departed() {
            executor.event(E::OwnerLost)?;
        }
    }
}

pub(crate) fn internal(args: &[std::ffi::OsString]) -> Result<()> {
    let path = args.get(2).ok_or("missing execution file")?;
    let lock: i32 = args
        .get(3)
        .and_then(|a| a.to_str())
        .ok_or("missing lock fd")?
        .parse()
        .map_err(|_| MslotdError::from("invalid lock fd"))?;
    let lease: i32 = args
        .get(4)
        .and_then(|arg| arg.to_str())
        .unwrap_or("-1")
        .parse()
        .map_err(|_| MslotdError::from("invalid lease fd"))?;
    let spec = serde_json::from_reader(File::open(path)?)?;
    run_locked(
        spec,
        if lease < 0 {
            None
        } else {
            Some(unsafe { UnixStream::from_raw_fd(lease) })
        },
        unsafe { File::from_raw_fd(lock) },
    )
}

pub(crate) use job_processes::run_task;
