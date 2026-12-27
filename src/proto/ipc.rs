use std::io::{BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::app::config::{AppConfig, RuntimePaths};
use crate::app::error::Result;
use crate::model::job::{JobRecord, JobState, NodeInfo, SubmitRequest};
use nix::libc;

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
    ResolveJob {
        job_id: i64,
        task_id: Option<i32>,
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
    ResolvedJobs {
        ids: Vec<i64>,
        all_elements: bool,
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
    let stream = connect(config, Instant::now() + config.message_timeout())?;
    exchange(stream, request, Instant::now() + config.message_timeout())
}

pub fn send_request_until(
    config: &RuntimePaths,
    request: &Request,
    deadline: Instant,
) -> Result<Response> {
    let limit = || deadline.min(Instant::now() + config.message_timeout());
    let stream = connect(config, limit())?;
    exchange(stream, request, limit())
}

fn connect(config: &RuntimePaths, until: Instant) -> Result<UnixStream> {
    let mut backoff = Duration::from_millis(100);
    loop {
        match UnixStream::connect(&config.socket_path) {
            Ok(stream) => return Ok(stream),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) =>
            {
                let now = Instant::now();
                if now >= until {
                    return Err(format!(
                        "daemon is not running: {error}; start it with `mslotd service start`"
                    )
                    .into());
                }
                std::thread::sleep(backoff.min(until - now));
                backoff = (backoff * 2).min(Duration::from_secs(1));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn exchange(stream: UnixStream, request: &Request, deadline: Instant) -> Result<Response> {
    stream.set_nonblocking(true)?;
    let mut body = serde_json::to_vec(request)?;
    body.push(b'\n');
    let mut pending = body.as_slice();
    let mut reader = BufReader::new(&stream);
    let mut response = Vec::new();
    while Instant::now() < deadline {
        let writing = !pending.is_empty();
        let result = if writing {
            (&stream).write(pending)
        } else {
            reader.read_until(b'\n', &mut response)
        };
        match result {
            Ok(0) => return Err("daemon closed connection without a response".into()),
            Ok(n) if writing => pending = &pending[n..],
            Ok(_) => return Ok(serde_json::from_slice(&response)?),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                let mut fds = [libc::pollfd {
                    fd: stream.as_raw_fd(),
                    events: if writing { libc::POLLOUT } else { libc::POLLIN },
                    revents: 0,
                }];
                crate::util::wake::poll(&mut fds, Some(deadline))?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err("timed out waiting for the daemon response".into())
}
