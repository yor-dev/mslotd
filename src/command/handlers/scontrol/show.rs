use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::helpers::print_scontrol_job;
use crate::model::job::JobRecord;
use crate::proto::ipc::{Request, Response, send_request};

pub(super) fn run_show_job(config: &AppConfig, job: &JobRecord) -> Result<()> {
    match send_request(
        config,
        &Request::ListSteps {
            parent_job_id: job.id,
        },
    )? {
        Response::Jobs { jobs: steps } => {
            print_scontrol_job(config, job, &steps);
            Ok(())
        }
        Response::Error { message } => Err(MslotdError::from(message)),
        other => Err(MslotdError::from(format!(
            "unexpected response to scontrol step listing: {other:?}"
        ))),
    }
}
