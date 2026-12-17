use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};

use crate::app::error::Result;
use nix::libc;

enum Delivery {
    Complete,
    ReaderClosed,
    Failed(String),
}

#[derive(Default)]
pub(super) struct Output {
    active: Option<Transfer>,
}

struct Transfer {
    reader: UnixStream,
    receiver: std::sync::mpsc::Receiver<Delivery>,
    remaining: usize,
    handles: Vec<std::thread::JoinHandle<()>>,
    error: Option<String>,
}

impl Output {
    pub fn start(forwarders: Vec<(UnixStream, File, u32)>) -> Result<Self> {
        if forwarders.is_empty() {
            return Ok(Self::default());
        }
        let (reader, writer) = crate::util::wake::notification()?;
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut output = Transfer {
            reader,
            receiver,
            remaining: forwarders.len(),
            handles: Vec::new(),
            error: None,
        };
        let output_lock = Arc::new(Mutex::new(()));
        for (reader, mut target, rank) in forwarders {
            let output_lock = output_lock.clone();
            let sender = sender.clone();
            let mut writer = writer.try_clone()?;
            output.handles.push(std::thread::spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    || -> Result<Delivery> {
                        let prefix = format!("{rank}: ");
                        let mut reader = BufReader::new(reader);
                        let mut bytes = Vec::with_capacity(8192);
                        let mut line_start = true;
                        loop {
                            bytes.clear();
                            let count = reader.by_ref().take(8192).read_until(b'\n', &mut bytes)?;
                            if count == 0 {
                                return Ok(Delivery::Complete);
                            }
                            let _guard = output_lock.lock().map_err(|_| "output lock poisoned")?;
                            for chunk in bytes[..count].split_inclusive(|b| *b == b'\n') {
                                let result = (|| -> std::io::Result<()> {
                                    if line_start {
                                        target.write_all(prefix.as_bytes())?;
                                    }
                                    target.write_all(chunk)
                                })();
                                if let Err(error) = result {
                                    if error.kind() == std::io::ErrorKind::BrokenPipe {
                                        return Ok(Delivery::ReaderClosed);
                                    }
                                    return Err(error.into());
                                }
                                line_start = chunk.last() == Some(&b'\n');
                            }
                        }
                    },
                ))
                .unwrap_or_else(|_| Err("output thread panicked".into()));
                let _ =
                    sender.send(result.unwrap_or_else(|error| Delivery::Failed(error.to_string())));
                let _ = writer.write_all(b"O");
            }));
        }

        Ok(Self {
            active: Some(output),
        })
    }
    pub fn descriptor(&self) -> libc::pollfd {
        libc::pollfd {
            fd: self
                .active
                .as_ref()
                .filter(|o| o.remaining > 0)
                .map_or(-1, |o| o.reader.as_raw_fd()),
            events: libc::POLLIN,
            revents: 0,
        }
    }
    pub fn observe(&mut self) -> (bool, bool) {
        let Some(output) = &mut self.active else {
            return (true, false);
        };
        let mut bytes = [0; 256];
        while output.reader.read(&mut bytes).is_ok_and(|n| n > 0) {}
        let mut reader_closed = false;
        for result in output.receiver.try_iter() {
            output.remaining -= 1;
            match result {
                Delivery::Complete => {}
                Delivery::ReaderClosed => reader_closed = true,
                Delivery::Failed(error) => output.error = Some(error),
            }
        }
        (output.remaining == 0, reader_closed)
    }
    pub fn abandon(&mut self) {
        self.active.take();
    }
    pub fn finish(&mut self) -> Option<String> {
        let mut output = self.active.take()?;
        if output.remaining == 0 {
            for handle in output.handles {
                if handle.join().is_err() {
                    output.error = Some("output thread panicked".into());
                }
            }
        }
        output.error
    }
}
