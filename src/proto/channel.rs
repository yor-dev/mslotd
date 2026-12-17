use std::collections::VecDeque;
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::Path;

use crate::app::error::Result;
use serde::{Serialize, de::DeserializeOwned};

pub(crate) struct Channel {
    stream: UnixStream,
    incoming: Vec<u8>,
    outgoing: VecDeque<Vec<u8>>,
    sent: usize,
    ended: bool,
}

impl Channel {
    pub(crate) fn new(stream: UnixStream) -> Result<Self> {
        stream.set_nonblocking(true)?;
        Ok(Self {
            stream,
            incoming: Vec::new(),
            outgoing: VecDeque::new(),
            sent: 0,
            ended: false,
        })
    }
    pub(crate) fn connect(path: &Path) -> Result<Self> {
        Self::new(UnixStream::connect(path)?)
    }
    pub(crate) fn send(&mut self, value: &impl Serialize) -> Result<()> {
        let mut bytes = serde_json::to_vec(value)?;
        bytes.push(b'\n');
        self.outgoing.push_back(bytes);
        Ok(())
    }
    pub(crate) fn flush(&mut self) -> Result<()> {
        while let Some(bytes) = self.outgoing.front() {
            match self.stream.write(&bytes[self.sent..]) {
                Ok(0) => return Err("connection closed during write".into()),
                Ok(n) => self.sent += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
            if self.sent == bytes.len() {
                self.outgoing.pop_front();
                self.sent = 0;
            }
        }
        Ok(())
    }
    pub(crate) fn receive<T: DeserializeOwned>(&mut self) -> Result<Option<T>> {
        loop {
            if let Some(end) = self.incoming.iter().position(|b| *b == b'\n') {
                let value = serde_json::from_slice(&self.incoming[..end])?;
                self.incoming.drain(..=end);
                if self.incoming.capacity() > 65536 && self.incoming.is_empty() {
                    self.incoming = Vec::new();
                }
                return Ok(Some(value));
            }
            let mut bytes = [0; 8192];
            match self.stream.read(&mut bytes) {
                Ok(0) => return Err("connection EOF".into()),
                Ok(n) => self.incoming.extend_from_slice(&bytes[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    return if self.ended {
                        Err("connection EOF".into())
                    } else {
                        Ok(None)
                    };
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
            if self.incoming.len() > 16 * 1024 * 1024 {
                return Err("frame too large".into());
            }
        }
    }
    pub(crate) fn ready(&mut self, events: i16) {
        self.ended |= events & (nix::libc::POLLHUP | nix::libc::POLLERR | nix::libc::POLLNVAL) != 0;
    }
    pub(crate) fn pending(&self) -> bool {
        !self.outgoing.is_empty()
    }
    pub(crate) fn descriptor(&self) -> nix::libc::pollfd {
        nix::libc::pollfd {
            fd: if self.ended {
                -1
            } else {
                self.stream.as_raw_fd()
            },
            events: nix::libc::POLLIN
                | if self.pending() {
                    nix::libc::POLLOUT
                } else {
                    0
                },
            revents: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn terminal_readiness_preserves_buffered_frames_and_retires_the_descriptor() {
        for event in [nix::libc::POLLHUP, nix::libc::POLLERR, nix::libc::POLLNVAL] {
            let (a, mut b) = UnixStream::pair().unwrap();
            let mut channel = Channel::new(a).unwrap();
            b.write_all(b"42\n{\"partial\":").unwrap();
            channel.ready(event);
            assert_eq!(channel.descriptor().fd, -1);
            assert_eq!(channel.receive::<i32>().unwrap(), Some(42));
            assert!(channel.receive::<serde_json::Value>().is_err());
        }
    }
    #[test]
    fn partial_and_coalesced_frames_survive_and_write_interest_is_finite() {
        let (a, mut b) = UnixStream::pair().unwrap();
        let mut channel = Channel::new(a).unwrap();
        b.write_all(b"{\"value\":").unwrap();
        assert!(channel.receive::<serde_json::Value>().unwrap().is_none());
        b.write_all(b"42}\n43\n").unwrap();
        assert_eq!(
            channel.receive::<serde_json::Value>().unwrap().unwrap()["value"],
            42
        );
        assert_eq!(channel.receive::<i32>().unwrap(), Some(43));
        assert_eq!(channel.descriptor().events, nix::libc::POLLIN);
        channel.send(&44).unwrap();
        assert_ne!(channel.descriptor().events & nix::libc::POLLOUT, 0);
        channel.flush().unwrap();
        assert_eq!(channel.descriptor().events, nix::libc::POLLIN);
        let mut out = [0; 3];
        b.read_exact(&mut out).unwrap();
        assert_eq!(&out, b"44\n");
    }
}
