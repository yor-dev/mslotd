use crate::app::error::Result;
use nix::libc;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;

pub(super) struct Sender {
    socket: Option<UnixStream>,
    bytes: Vec<u8>,
    written: usize,
    eof: bool,
}

impl Sender {
    pub(super) fn pair() -> Result<(Self, UnixStream)> {
        let (client, worker) = UnixStream::pair()?;
        client.set_nonblocking(true)?;
        Ok((
            Self {
                socket: Some(client),
                bytes: Vec::new(),
                written: 0,
                eof: false,
            },
            worker,
        ))
    }

    pub(super) fn descriptors(&self) -> [libc::pollfd; 2] {
        let foreground = unsafe { libc::isatty(0) != 1 || libc::tcgetpgrp(0) == libc::getpgrp() };
        [
            libc::pollfd {
                fd: if self.socket.is_some() && self.bytes.is_empty() && !self.eof && foreground {
                    0
                } else {
                    -1
                },
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: self.socket.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                events: if self.bytes.is_empty() {
                    0
                } else {
                    libc::POLLOUT
                },
                revents: 0,
            },
        ]
    }

    pub(super) fn ready(&mut self, descriptors: &[libc::pollfd]) -> Result<()> {
        if self.socket.is_none() {
            return Ok(());
        }
        if descriptors[1].revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0 {
            self.socket.take();
            return Ok(());
        }
        if descriptors[0].revents != 0
            && unsafe { libc::isatty(0) != 1 || libc::tcgetpgrp(0) == libc::getpgrp() }
        {
            let mut bytes = [0u8; 32768];
            let count = unsafe { libc::read(0, bytes.as_mut_ptr().cast(), bytes.len()) };
            if count < 0 {
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::Interrupted {
                    return Err(error.into());
                }
            } else if count == 0 {
                self.eof = true;
            } else {
                self.bytes.extend_from_slice(&bytes[..count as usize]);
            }
        }
        if let Some(socket) = &mut self.socket {
            while self.written < self.bytes.len() {
                match socket.write(&self.bytes[self.written..]) {
                    Ok(0) => {
                        self.socket.take();
                        return Ok(());
                    }
                    Ok(count) => self.written += count,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                        ) =>
                    {
                        self.socket.take();
                        return Ok(());
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        if self.written == self.bytes.len() {
            self.bytes.clear();
            self.written = 0;
            if self.eof {
                self.socket.take();
            }
        }
        Ok(())
    }
}

pub(super) fn pipe() -> Result<(File, File)> {
    let mut fds = [0; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { (File::from_raw_fd(fds[0]), File::from_raw_fd(fds[1])) })
}

pub(super) fn forward(mut source: UnixStream, mut targets: Vec<File>) -> Result<()> {
    std::thread::Builder::new()
        .name("task-stdin".into())
        .spawn(move || {
            let mut bytes = [0; 32768];
            while !targets.is_empty() {
                let count = match source.read(&mut bytes) {
                    Ok(0) => break,
                    Ok(count) => count,
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                };
                targets.retain_mut(|target| target.write_all(&bytes[..count]).is_ok());
            }
        })?;
    Ok(())
}
