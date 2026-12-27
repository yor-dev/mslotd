use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{ErrorKind, Write};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use nix::libc;

use crate::app::config::{RuntimePaths, home_dir};
use crate::app::error::Result;

const LOCK: &str = "supervisor.lock";
const STOP_LIMIT: Duration = Duration::from_secs(30);

pub(super) fn start(binary: &Path) -> Result<()> {
    let paths = RuntimePaths::load()?;
    fs::create_dir_all(&paths.run_dir)?;
    if locked(&paths.run_dir.join("daemon.lock"))? {
        return Err(
            "a daemon started without `mslotd service start` is running; stop it first".into(),
        );
    }
    let mut lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(paths.run_dir.join(LOCK))?;
    lock.try_lock()
        .map_err(|_| "another `mslotd service start` is running")?;
    lock.set_len(0)?;
    let log_path = paths.root().join("daemon.log");
    let log = File::create(&log_path)?;
    let mut command = Command::new(binary);
    command
        .arg("__supervise")
        .current_dir(home_dir()?)
        // The supervisor holds the lock through stdin for as long as it lives.
        .stdin(Stdio::from(lock.try_clone()?))
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log));
    unsafe {
        command.pre_exec(|| {
            nix::unistd::setsid()?;
            // An ignored SIGTERM is inherited and would make stop fail.
            if libc::signal(libc::SIGTERM, libc::SIG_DFL) == libc::SIG_ERR {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = command.spawn()?;
    write!(lock, "{}", child.id())?;
    println!(
        "systemd is not running, so mslotd supervises its own daemon; log: {}\n\
         After this machine or container restarts, run `mslotd service start` again.",
        log_path.display()
    );
    Ok(())
}

pub(super) fn running() -> Result<bool> {
    locked(&RuntimePaths::load()?.run_dir.join(LOCK))
}

pub(super) fn stop() -> Result<bool> {
    let run_dir = RuntimePaths::load()?.run_dir;
    let lock = run_dir.join(LOCK);
    if !locked(&lock)? {
        return Ok(false);
    }
    // The held lock proves that the recorded PID is still the supervisor.
    let pid = fs::read_to_string(&lock)?
        .parse()
        .map_err(|_| "the mslotd service is still starting; retry")?;
    if unsafe { libc::kill(pid, libc::SIGTERM) } < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let deadline = Instant::now() + STOP_LIMIT;
    while locked(&lock)? || locked(&run_dir.join("daemon.lock"))? {
        if Instant::now() >= deadline {
            return Err("the daemon did not stop within 30 seconds".into());
        }
        sleep(Duration::from_millis(50));
    }
    Ok(true)
}

fn locked(path: &Path) -> Result<bool> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    match file.try_lock() {
        Ok(()) => Ok(false),
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

pub(crate) fn supervise() -> Result<()> {
    let binary = std::env::current_exe()?;
    let supervisor = nix::unistd::getpid();
    loop {
        let mut command = Command::new(&binary);
        command.arg("daemon").stdin(Stdio::null());
        // Stopping the supervisor stops the daemon; jobs keep running.
        unsafe {
            command.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if nix::unistd::getppid() != supervisor {
                    return Err(ErrorKind::Interrupted.into());
                }
                Ok(())
            });
        }
        match command.status() {
            Ok(status) => eprintln!("daemon exited ({status}); restarting"),
            Err(error) => eprintln!("could not start the daemon: {error}; retrying"),
        }
        sleep(Duration::from_secs(1));
    }
}
