use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::proto::channel::Channel;
use crate::proto::ipc::{Request, Response};
use crate::runtime::deadlines::{Deadline, DeadlineBook, next_wake};
use std::time::{Duration, Instant};

pub(super) fn wait_for_submission_completion(config: &AppConfig, job_id: i64) -> Result<()> {
    let mut connection: Option<Channel> = None;
    let mut deadlines = DeadlineBook::default();
    deadlines.monotonic(Deadline::RetryConnectAt, Instant::now());
    let mut backoff = Duration::from_millis(100);
    loop {
        let due = deadlines.consume(0, Instant::now());
        if connection.is_none() && due.contains(&Deadline::RetryConnectAt) {
            match Channel::connect(&config.socket_path) {
                Ok(mut channel) => {
                    channel.send(&Request::WaitSubmission { job_id })?;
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
            let result = (|| -> Result<Option<i32>> {
                channel.flush()?;
                while let Some(response) = channel.receive::<Response>()? {
                    match response {
                        Response::TerminalSummary { code } => return Ok(Some(code)),
                        Response::Error { message } => return Err(message.into()),
                        _ => {}
                    }
                }
                Ok(None)
            })();
            match result {
                Ok(Some(0)) => return Ok(()),
                Ok(Some(code)) => return Err(MslotdError::Exit(code)),
                Ok(None) => {}
                Err(_) => {
                    connection = None;
                    deadlines.monotonic(Deadline::RetryConnectAt, Instant::now() + backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                }
            }
        }

        let mut fds = connection
            .as_ref()
            .map(|c| vec![c.descriptor()])
            .unwrap_or_default();
        crate::util::wake::poll(&mut fds, next_wake(&deadlines).monotonic)?;
        if let Some(channel) = &mut connection {
            channel.ready(fds[0].revents);
        }
    }
}
