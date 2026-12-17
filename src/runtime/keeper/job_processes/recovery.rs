use super::ProcessIdentity;
use crate::app::error::Result;
use nix::libc;
use std::fs::File;
use std::path::Path;

pub(crate) fn drain(directory: &Path, _lock: File, live: &[ProcessIdentity]) -> Result<bool> {
    let file = match File::open(directory.join("group.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error.into()),
    };
    let identity = serde_json::from_reader(file)?;
    drain_group(&identity)?;
    if let Some(cgroup) = &identity.cgroup {
        return super::cgroup::kill(std::path::Path::new(cgroup));
    }
    super::os::finish_orphans(&identity, live)
}

pub(super) fn drain_group(identity: &super::os::GroupIdentity) -> Result<()> {
    if identity.pgid <= 0 {
        return Err("invalid saved process group".into());
    }
    loop {
        if identity.epoch != super::os::epoch()?
            || !identity.roots.iter().any(|root| {
                (unsafe { libc::getpgid(root.pid) }) == identity.pgid
                    && super::os::identity(root.pid)
                        .ok()
                        .flatten()
                        .is_some_and(|current| current.started == root.started)
            })
        {
            return Ok(());
        }
        let processes = super::os::snapshot_since(identity.pgid, identity.started)
            .map_err(|e| format!("drain group {}: {e}", identity.pgid))?;
        if processes.is_empty() {
            break;
        }
        let watch =
            super::watch::ExitWatch::new(&processes.iter().map(|p| p.pid).collect::<Vec<_>>())?;
        for process in processes {
            for signal in [libc::SIGCONT, libc::SIGKILL] {
                super::os::signal_identity(process.pid, process.started, signal)
                    .map_err(|error| format!("signal pid {}: {error}", process.pid))?;
            }
        }
        watch.wait()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    #[test]
    fn recovery_requires_matching_task_identity_and_start_boundary() {
        for case in ["older", "reused", "wrong_epoch", "owned"] {
            let mut command = Command::new("/bin/cat");
            command.stdin(Stdio::piped()).stdout(Stdio::null());
            unsafe {
                command.pre_exec(|| {
                    if libc::setsid() < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let mut child = command.spawn().unwrap();
            let current = super::super::os::identity(child.id() as i32)
                .unwrap()
                .unwrap();
            let identity = super::super::os::GroupIdentity {
                pgid: child.id() as i32,
                epoch: if case == "wrong_epoch" {
                    "other boot".into()
                } else {
                    super::super::os::epoch().unwrap()
                },
                started: if case == "older" {
                    current.started + 1
                } else {
                    0
                },
                anchor: None,
                worker: None,
                cgroup: None,
                #[cfg(target_os = "macos")]
                signing_id: None,
                #[cfg(target_os = "macos")]
                binary_path: None,
                roots: vec![super::super::os::ProcessIdentity {
                    pid: current.pid,
                    started: if case == "reused" {
                        current.started - 1
                    } else {
                        current.started
                    },
                }],
            };
            let result = drain_group(&identity);
            let alive = child.try_wait().unwrap().is_none();
            let _ = child.kill();
            let _ = child.wait();
            result.unwrap();
            assert_eq!(alive, case != "owned", "group recovery case={case}");
        }
    }
}
