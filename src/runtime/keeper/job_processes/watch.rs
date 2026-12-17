use crate::app::error::Result;
use nix::libc;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

pub(crate) struct ExitWatch {
    fds: Vec<OwnedFd>,
    #[cfg(target_os = "macos")]
    pending: usize,
}
impl ExitWatch {
    pub(crate) fn new(pids: &[i32]) -> Result<Self> {
        let mut fds = Vec::new();
        #[cfg(target_os = "macos")]
        let pending;
        #[cfg(target_os = "linux")]
        for &pid in pids {
            let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) } as i32;
            if fd >= 0 {
                fds.push(unsafe { OwnedFd::from_raw_fd(fd) });
            } else {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::ESRCH) {
                    return Err(format!("watch pid {pid}: {error}").into());
                }
            }
        }
        #[cfg(target_os = "macos")]
        {
            let raw = unsafe { libc::kqueue() };
            if raw < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            let mut registered = 0;
            for &pid in pids {
                let event = libc::kevent {
                    ident: pid as _,
                    filter: libc::EVFILT_PROC,
                    flags: libc::EV_ADD | libc::EV_ONESHOT,
                    fflags: libc::NOTE_EXIT,
                    data: 0,
                    udata: std::ptr::null_mut(),
                };
                if unsafe {
                    libc::kevent(raw, &event, 1, std::ptr::null_mut(), 0, std::ptr::null())
                } < 0
                {
                    let error = std::io::Error::last_os_error();
                    if error.raw_os_error() != Some(libc::ESRCH) {
                        return Err(format!("watch pid {pid}: {error}").into());
                    }
                } else {
                    registered += 1;
                }
            }
            let flags = unsafe { libc::fcntl(raw, libc::F_GETFD) };
            if unsafe { libc::fcntl(raw, libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            pending = registered;
            if registered > 0 {
                fds.push(fd);
            }
        }
        Ok(Self {
            fds,
            #[cfg(target_os = "macos")]
            pending,
        })
    }
    #[cfg(target_os = "linux")]
    pub(super) fn living(pids: &[i32]) -> Result<Vec<i32>> {
        let mut living = Vec::new();
        for &pid in pids {
            let watch = Self::new(&[pid])?;
            let Some(fd) = watch.fds.first() else {
                continue;
            };
            let mut event = [libc::pollfd {
                fd: fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            }];
            crate::util::wake::poll(&mut event, Some(std::time::Instant::now()))?;
            if event[0].revents == 0 {
                living.push(pid);
            }
        }
        Ok(living)
    }
    pub(crate) fn wait(self) -> Result<()> {
        #[cfg(target_os = "linux")]
        {
            let mut fds = self
                .fds
                .iter()
                .map(|fd| libc::pollfd {
                    fd: fd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                })
                .collect::<Vec<_>>();
            while fds.iter().any(|fd| fd.fd >= 0) {
                crate::util::wake::poll(&mut fds, None)?;
                for fd in &mut fds {
                    if fd.revents != 0 {
                        fd.fd = -1;
                    }
                }
            }
        }
        #[cfg(target_os = "macos")]
        {
            let mut remaining = self.pending;
            while remaining > 0 {
                let mut events: [libc::kevent; 16] = unsafe { std::mem::zeroed() };
                let count = unsafe {
                    libc::kevent(
                        self.fds[0].as_raw_fd(),
                        std::ptr::null(),
                        0,
                        events.as_mut_ptr(),
                        events.len() as _,
                        std::ptr::null(),
                    )
                };
                if count < 0 {
                    let error = std::io::Error::last_os_error();
                    if error.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(error.into());
                }
                remaining -= count as usize;
            }
        }
        Ok(())
    }
}
