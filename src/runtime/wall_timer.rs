use crate::app::error::Result;
use nix::libc;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

pub(crate) struct WallTimer {
    fd: OwnedFd,
    armed: Option<i64>,
}
impl WallTimer {
    pub(crate) fn new() -> Result<Self> {
        #[cfg(target_os = "linux")]
        let fd = unsafe {
            libc::timerfd_create(libc::CLOCK_REALTIME, libc::TFD_CLOEXEC | libc::TFD_NONBLOCK)
        };
        #[cfg(target_os = "macos")]
        let fd = unsafe { libc::kqueue() };
        if fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(Self { fd, armed: None })
    }
    pub(crate) fn arm(&mut self, at: Option<i64>) -> Result<()> {
        if self.armed == at {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            let value = libc::itimerspec {
                it_interval: libc::timespec {
                    tv_sec: 0,
                    tv_nsec: 0,
                },
                it_value: libc::timespec {
                    tv_sec: at.unwrap_or(0) as _,
                    tv_nsec: 0,
                },
            };
            if unsafe {
                libc::timerfd_settime(
                    self.fd.as_raw_fd(),
                    libc::TFD_TIMER_ABSTIME,
                    &value,
                    std::ptr::null_mut(),
                )
            } < 0
            {
                return Err(std::io::Error::last_os_error().into());
            }
        }
        #[cfg(target_os = "macos")]
        {
            let event = libc::kevent {
                ident: 1,
                filter: libc::EVFILT_TIMER,
                flags: if at.is_some() {
                    libc::EV_ADD | libc::EV_ONESHOT
                } else {
                    libc::EV_DELETE
                },
                fflags: libc::NOTE_ABSOLUTE | libc::NOTE_NSECONDS | libc::NOTE_MACH_CONTINUOUS_TIME,
                data: at.unwrap_or(0).saturating_mul(1_000_000_000) as _,
                udata: std::ptr::null_mut(),
            };
            if unsafe {
                libc::kevent(
                    self.fd.as_raw_fd(),
                    &event,
                    1,
                    std::ptr::null_mut(),
                    0,
                    std::ptr::null(),
                )
            } < 0
            {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::ENOENT) {
                    return Err(error.into());
                }
            }
        }
        self.armed = at;
        Ok(())
    }
    pub(crate) fn descriptor(&self) -> libc::pollfd {
        libc::pollfd {
            fd: self.fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        }
    }
    pub(crate) fn consume(&mut self) -> Result<()> {
        #[cfg(target_os = "linux")]
        {
            let mut value = 0u64;
            if unsafe { libc::read(self.fd.as_raw_fd(), (&mut value as *mut u64).cast(), 8) } < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
        }
        #[cfg(target_os = "macos")]
        {
            let mut value: libc::kevent = unsafe { std::mem::zeroed() };
            let zero = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            if unsafe {
                libc::kevent(
                    self.fd.as_raw_fd(),
                    std::ptr::null(),
                    0,
                    &mut value,
                    1,
                    &zero,
                )
            } < 0
            {
                return Err(std::io::Error::last_os_error().into());
            }
        }
        self.armed = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn absolute_timer_consumes_a_past_deadline_once_and_can_be_disarmed() {
        let mut timer = WallTimer::new().unwrap();
        timer.arm(Some(crate::util::time::now_ts() - 1)).unwrap();
        let mut fds = [timer.descriptor()];
        crate::util::wake::poll(
            &mut fds,
            Some(std::time::Instant::now() + std::time::Duration::from_secs(10)),
        )
        .unwrap();
        assert_ne!(fds[0].revents & libc::POLLIN, 0);
        timer.consume().unwrap();
        timer.arm(Some(crate::util::time::now_ts() + 3600)).unwrap();
        timer.arm(None).unwrap();
        let mut fds = [timer.descriptor()];
        crate::util::wake::poll(&mut fds, Some(std::time::Instant::now())).unwrap();
        assert_eq!(fds[0].revents, 0);
    }
}
