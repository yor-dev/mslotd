use std::fs::{self, File};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use crate::app::config::RuntimePaths;
use crate::app::error::Result;
use crate::model::job::{JobRecord, JobState};
use crate::proto::ipc::{Request, Response, send_request_until};

const ACTIVE_STATES: [JobState; 4] = [
    JobState::Pending,
    JobState::Configuring,
    JobState::Running,
    JobState::Completing,
];

const DEADLINE: Duration = Duration::from_secs(30);

pub(crate) fn cancel_unfinished(
    paths: &RuntimePaths,
    confirm: impl FnOnce(&[JobRecord]) -> Result<()>,
) -> Result<()> {
    let mut temporary = None;
    let jobs = loop {
        match active_jobs(paths, Instant::now() + DEADLINE) {
            Ok(jobs) => break jobs,
            Err(error) => {
                if temporary.is_none() && error.to_string().contains("daemon is not running") {
                    eprintln!("daemon unavailable; starting temporary daemon to recover jobs");
                    temporary = Some(TemporaryDaemon::start()?);
                    continue;
                }
                eprintln!("error: mslotd uninstall aborted: {error}");
                if let Some(daemon) = &temporary {
                    daemon.report();
                }
                report_remaining(&[], paths);
                return Err("could not list unfinished jobs".into());
            }
        }
    };
    if jobs.is_empty() {
        return Ok(());
    }
    confirm(&jobs)?;

    let deadline = Instant::now() + DEADLINE;
    let mut last = jobs;
    loop {
        for job in &last {
            if job.state != JobState::Completing && Instant::now() < deadline {
                let _ = send_request_until(paths, &Request::Cancel { job_id: job.id }, deadline);
            }
        }
        if Instant::now() >= deadline {
            return fail_remaining(&last, paths);
        }
        sleep(Duration::from_millis(100));
        match active_jobs(paths, deadline) {
            Ok(jobs) if jobs.is_empty() => return Ok(()),
            Ok(jobs) => last = jobs,
            Err(error) => {
                if Instant::now() >= deadline {
                    return fail_remaining(&last, paths);
                }
                eprintln!("error: mslotd uninstall aborted: {error}");
                if let Some(daemon) = &temporary {
                    daemon.report();
                }
                report_remaining(&last, paths);
                return Err("could not cancel unfinished jobs".into());
            }
        }
    }
}

fn fail_remaining(jobs: &[JobRecord], paths: &RuntimePaths) -> Result<()> {
    eprintln!("error: mslotd uninstall aborted; remaining jobs:");
    report_remaining(jobs, paths);
    Err("unfinished jobs remain after 30 seconds".into())
}

fn active_jobs(paths: &RuntimePaths, deadline: Instant) -> Result<Vec<JobRecord>> {
    match send_request_until(
        paths,
        &Request::ListJobs {
            estimate_start: false,
            states: Some(ACTIVE_STATES.to_vec()),
            ids: None,
            user_name: None,
            partitions: None,
        },
        deadline,
    )? {
        Response::Jobs { jobs } => Ok(jobs),
        Response::Error { message } => Err(message.into()),
        other => Err(format!("unexpected response while listing jobs: {other:?}").into()),
    }
}

fn report_remaining(jobs: &[JobRecord], paths: &RuntimePaths) {
    if jobs.is_empty() {
        eprintln!("unknown; saved state: {}", paths.db_path.display());
    } else {
        for job in jobs {
            eprintln!("{} {}", job.id, job.state.as_str());
        }
    }
}

struct TemporaryDaemon {
    child: Child,
    log: PathBuf,
}

impl TemporaryDaemon {
    fn start() -> Result<Self> {
        let log =
            std::env::temp_dir().join(format!("mslotd-service-drain-{}.log", std::process::id()));
        let file = File::create(&log)?;
        let child = Command::new(std::env::current_exe()?)
            .arg("daemon")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(file))
            .spawn()?;
        Ok(Self { child, log })
    }

    fn report(&self) {
        if let Ok(text) = fs::read_to_string(&self.log) {
            let text = text.trim();
            if !text.is_empty() {
                eprintln!("{text}");
            }
        }
    }
}

impl Drop for TemporaryDaemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_file(&self.log);
    }
}
