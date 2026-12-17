use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::{helpers::load_job, job_reference};
use crate::model::display::display_job_id;
use crate::model::job::{JobRecord, JobState};
use crate::proto::ipc::{Request, Response, send_request};
use std::io::Write;

pub(super) enum Action {
    Cancel,
    Signal(i32, crate::proto::ipc::SignalScope),
    Hold,
    Release,
    Update(super::scontrol::update::Update),
}

impl Action {
    fn applicable(&self, job: &JobRecord) -> bool {
        match self {
            Self::Cancel => !job.state.is_terminal(),
            Self::Hold | Self::Release => job.state == JobState::Pending,
            Self::Update(update) if update.pending_only() => job.state == JobState::Pending,
            _ => !job.state.is_terminal(),
        }
    }
    fn apply(&self, config: &AppConfig, job: &JobRecord) -> Result<Option<String>> {
        if matches!(self, Self::Cancel) && job.state.is_terminal() {
            return if job.parent_job_id.is_some() {
                Err("Invalid job id specified: the step has already completed".into())
            } else {
                Ok(None)
            };
        }
        let job_id = job.id;
        let request = match self {
            Self::Cancel => Request::Cancel { job_id },
            Self::Signal(signal, scope) => Request::SignalJob {
                job_id,
                signal: *signal,
                scope: *scope,
            },
            Self::Hold => Request::HoldJob { job_id },
            Self::Release => Request::ReleaseJob { job_id },
            Self::Update(update) => update.request(config, job)?,
        };
        match send_request(config, &request)? {
            Response::Cancelled { .. } => {
                Ok(Some(format!("Cancelled job {}", display_job_id(job))))
            }
            Response::Submitted { .. } => Ok(matches!(self, Self::Signal(..))
                .then(|| format!("Signaled job {}", display_job_id(job)))),
            Response::Error { message } => Err(message.into()),
            other => Err(format!("unexpected control response: {other:?}").into()),
        }
    }
}

pub(super) fn run(config: &AppConfig, reference: &str, action: Action) -> Result<()> {
    let selection = job_reference::resolve(config, reference)?;
    let mut jobs = selection
        .ids
        .into_iter()
        .map(|id| load_job(config, id))
        .collect::<Result<Vec<_>>>()?;
    if selection.all_elements && matches!(action, Action::Cancel) {
        jobs.sort_by_key(|job| {
            (
                !matches!(job.state, JobState::Pending | JobState::Configuring),
                std::cmp::Reverse(job.id),
            )
        });
    }
    let mut lines = Vec::new();
    let mut skipped = 0;
    let mut applied = 0;
    for job in jobs {
        if selection.all_elements && !action.applicable(&job) {
            skipped += 1;
            continue;
        }
        match action.apply(config, &job) {
            Ok(line) => {
                applied += 1;
                lines.extend(line);
            }
            Err(_) if selection.all_elements && !action.applicable(&load_job(config, job.id)?) => {
                skipped += 1;
            }
            Err(error) => return Err(error),
        }
    }
    if selection.all_elements {
        lines.push(format!("Skipped {skipped} inapplicable elements"));
    }
    let mut output = std::io::stdout().lock();
    for line in lines {
        if let Err(error) = writeln!(output, "{line}") {
            if error.kind() != std::io::ErrorKind::BrokenPipe {
                return Err(error.into());
            }
            break;
        }
    }
    if applied == 0 && !matches!(action, Action::Cancel) {
        return Err(MslotdError::from("no applicable elements"));
    }
    if skipped > 0
        && match &action {
            Action::Hold | Action::Release => true,
            Action::Update(update) => update.pending_only(),
            _ => false,
        }
    {
        return Err("operation is unsupported for some array elements; applicable pending elements were changed".into());
    }
    Ok(())
}
