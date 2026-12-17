use crate::app::error::Result;
use nix::libc;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};

static FD: AtomicI32 = AtomicI32::new(-1);
static SIGNALS: AtomicU64 = AtomicU64::new(0);
extern "C" fn receive(signal: i32) {
    SIGNALS.fetch_or(1u64 << signal, Ordering::Relaxed);
    unsafe {
        #[cfg(target_os = "macos")]
        let errno = libc::__error();
        #[cfg(target_os = "linux")]
        let errno = libc::__errno_location();
        let saved = *errno;
        libc::write(FD.load(Ordering::Relaxed), b"S".as_ptr().cast(), 1);
        *errno = saved;
    }
}

pub(crate) fn notification() -> Result<(UnixStream, UnixStream)> {
    let (reader, writer) = UnixStream::pair()?;
    reader.set_nonblocking(true)?;
    writer.set_nonblocking(true)?;
    Ok((reader, writer))
}

pub(crate) struct Wake {
    reader: UnixStream,
    _writer: UnixStream,
    actions: Vec<(nix::sys::signal::Signal, nix::sys::signal::SigAction)>,
}
impl Wake {
    pub(crate) fn new(signals: &[i32]) -> Result<Self> {
        let (reader, writer) = notification()?;
        FD.store(writer.as_raw_fd(), Ordering::Relaxed);
        SIGNALS.store(0, Ordering::Relaxed);
        let mut actions = Vec::new();
        for &number in signals {
            let signal = nix::sys::signal::Signal::try_from(number)?;
            let action = nix::sys::signal::SigAction::new(
                nix::sys::signal::SigHandler::Handler(receive),
                nix::sys::signal::SaFlags::SA_RESTART,
                nix::sys::signal::SigSet::empty(),
            );
            actions.push((signal, unsafe {
                nix::sys::signal::sigaction(signal, &action)?
            }));
        }
        Ok(Self {
            reader,
            _writer: writer,
            actions,
        })
    }
    pub(crate) fn descriptor(&self) -> libc::pollfd {
        libc::pollfd {
            fd: self.reader.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        }
    }
    pub(crate) fn take(&mut self) -> u64 {
        let mut bytes = [0; 128];
        while self.reader.read(&mut bytes).is_ok_and(|n| n > 0) {}
        SIGNALS.swap(0, Ordering::Relaxed)
    }
}
impl Drop for Wake {
    fn drop(&mut self) {
        for (signal, action) in &self.actions {
            unsafe {
                let _ = nix::sys::signal::sigaction(*signal, action);
            }
        }
        FD.store(-1, Ordering::Relaxed);
    }
}
pub(crate) fn poll(fds: &mut [libc::pollfd], at: Option<std::time::Instant>) -> Result<()> {
    let timeout = at.map_or(-1, |at| {
        let duration = at.saturating_duration_since(std::time::Instant::now());
        duration
            .as_millis()
            .saturating_add(u128::from(duration.subsec_nanos() % 1_000_000 != 0))
            .min(i32::MAX as u128) as i32
    });
    if unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, timeout) } < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error.into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn completed_producers_do_not_wait_for_the_notification_consumer() {
        let (mut reader, mut writer) = notification().unwrap();
        let capacity = 1024i32;
        assert_eq!(
            unsafe {
                libc::setsockopt(
                    writer.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_SNDBUF,
                    (&capacity as *const i32).cast(),
                    std::mem::size_of_val(&capacity) as _,
                )
            },
            0
        );
        let (events, received) = std::sync::mpsc::channel();
        let (done, finished) = std::sync::mpsc::channel();
        let producer = std::thread::spawn(move || {
            for n in 0..10000 {
                events.send(n).unwrap();
            }
            for _ in 0..10000 {
                let _ = writer.write_all(b"N");
            }
            done.send(()).unwrap();
        });
        let completion = finished.recv_timeout(std::time::Duration::from_secs(10));
        let mut byte = [0];
        let notified = completion.is_ok() && reader.read(&mut byte).unwrap() == 1;
        drop(reader);
        producer.join().unwrap();
        assert!(
            completion.is_ok(),
            "notification backpressure blocked a completed producer"
        );
        assert!(
            notified,
            "completed work did not make the consumer readable"
        );
        assert_eq!(
            received.try_iter().collect::<Vec<_>>(),
            (0..10000).collect::<Vec<_>>()
        );
    }
}
