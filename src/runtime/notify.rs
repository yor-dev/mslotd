use std::process::{Child, Command};

use crate::app::config::AppConfig;
use crate::app::error::Result;
use crate::model::job::JobRecord;

pub fn spawn(config: &AppConfig, job: &JobRecord) -> Result<Option<Child>> {
    if job.parent_job_id.is_some() || !job.state.is_terminal() {
        return Ok(None);
    }
    let Some(command) = config.notify_command.as_deref() else {
        return Ok(None);
    };

    let mut child = Command::new("/bin/sh");
    child.arg("-lc").arg(command);
    child.env("MSLOTD_JOB_ID", job.id.to_string());
    child.env("MSLOTD_JOB_NAME", &job.name);
    child.env("MSLOTD_JOB_STATE", job.state.as_str());
    child.env("MSLOTD_JOB_PARTITION", &job.partition);
    child.env(
        "MSLOTD_JOB_REASON",
        job.state_reason.as_deref().unwrap_or_default(),
    );
    Ok(Some(child.spawn()?))
}
