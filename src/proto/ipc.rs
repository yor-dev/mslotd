use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;

use serde::{Deserialize, Serialize};

use crate::app::config::{AppConfig, RuntimePaths};
use crate::app::error::{MslotdError, Result};
use crate::model::job::{JobRecord, JobState, NodeInfo, SubmitRequest};

#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize)]
pub enum SignalScope {
    #[default]
    Steps,
    Batch,
    Full,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    Config,
    ClientSuspension {
        suspended: bool,
    },
    SubmitAttached {
        request: SubmitRequest,
        ticket: String,
        parent: Option<i64>,
        implicit_step: bool,
    },
    Resume {
        ticket: String,
    },
    Abort {
        attempt: crate::runtime::keeper::AttemptId,
    },
    Registered {
        attempt: crate::runtime::keeper::AttemptId,
        pgid: i32,
    },
    Ending {
        attempt: crate::runtime::keeper::AttemptId,
    },
    Finished {
        attempt: crate::runtime::keeper::AttemptId,
    },
    WaitSubmission {
        job_id: i64,
    },
    SubmitBatch(SubmitRequest),
    ListJobs {
        estimate_start: bool,
        states: Option<Vec<JobState>>,
        ids: Option<Vec<i64>>,
        user_name: Option<String>,
        partitions: Option<Vec<String>>,
    },
    ListAccountingJobs {
        states: Option<Vec<JobState>>,
        ids: Option<Vec<i64>>,
        user_name: Option<String>,
        partitions: Option<Vec<String>>,
        start_time: Option<i64>,
        end_time: Option<i64>,
    },
    ListSteps {
        parent_job_id: i64,
    },
    GetJob {
        job_id: i64,
    },
    HoldJob {
        job_id: i64,
    },
    ReleaseJob {
        job_id: i64,
    },
    UpdateJob {
        job_id: i64,
        name: Option<String>,
        partition: Option<String>,
        time_limit_secs: Option<u64>,
        priority: Option<u32>,
        nice: Option<i32>,
    },
    SignalJob {
        job_id: i64,
        signal: i32,
        #[serde(default)]
        scope: SignalScope,
    },
    Cancel {
        job_id: i64,
    },
    NodeInfo,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Response {
    Config {
        config: Box<AppConfig>,
    },
    ClientSuspended {
        suspended: bool,
    },
    Accepted {
        job_id: i64,
    },
    Start {
        config: Box<AppConfig>,
        job: Box<JobRecord>,
        #[serde(default)]
        cgroup: Option<String>,
    },
    KeeperBound {
        attempt: crate::runtime::keeper::AttemptId,
    },
    Go,
    Stop {
        reason: crate::runtime::engine::EndReason,
    },
    Signal {
        signal: i32,
        roots_only: bool,
        exclude: Vec<i32>,
    },
    Committed,
    Rejected,
    TerminalSummary {
        code: i32,
    },
    Submitted {
        job_id: i64,
    },
    Jobs {
        jobs: Vec<JobRecord>,
    },
    Job {
        job: Box<Option<JobRecord>>,
    },
    Cancelled {
        job_id: i64,
    },
    NodeInfo {
        info: NodeInfo,
    },
    Error {
        message: String,
    },
}

pub fn send_request(config: &RuntimePaths, request: &Request) -> Result<Response> {
    let stream = connect(
        config,
        std::time::Instant::now() + std::time::Duration::from_secs(3),
    )?;
    exchange(stream, request)
}

pub fn send_request_until(
    config: &RuntimePaths,
    request: &Request,
    deadline: std::time::Instant,
) -> Result<Response> {
    let connect_until = deadline.min(std::time::Instant::now() + std::time::Duration::from_secs(3));
    let stream = connect(config, connect_until)?;
    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
    if remaining.is_zero() {
        return Err("timed out waiting for the daemon".into());
    }
    stream.set_read_timeout(Some(remaining))?;
    stream.set_write_timeout(Some(remaining))?;
    match exchange(stream, request) {
        Err(MslotdError::Io(error))
            if matches!(
                error.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ) =>
        {
            Err("timed out waiting for the daemon response".into())
        }
        result => result,
    }
}

fn connect(config: &RuntimePaths, until: std::time::Instant) -> Result<UnixStream> {
    let mut backoff = std::time::Duration::from_millis(100);
    loop {
        match UnixStream::connect(&config.socket_path) {
            Ok(stream) => return Ok(stream),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) =>
            {
                let now = std::time::Instant::now();
                if now >= until {
                    return Err(format!(
                        "daemon is not running: {error}; start it with `mslotd service start`"
                    )
                    .into());
                }
                std::thread::sleep(backoff.min(until - now));
                backoff = (backoff * 2).min(std::time::Duration::from_secs(1));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn exchange(mut stream: UnixStream, request: &Request) -> Result<Response> {
    let body = serde_json::to_vec(request)?;
    stream.write_all(&body)?;
    stream.write_all(b"\n")?;
    stream.flush()?;

    let mut response = String::new();
    let mut reader = BufReader::new(stream);
    reader.read_line(&mut response)?;
    if response.is_empty() {
        return Err(MslotdError::from(
            "daemon closed connection without a response",
        ));
    }

    let response: Response = serde_json::from_str(&response)?;
    Ok(response)
}
