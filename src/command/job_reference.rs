use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::model::job::JobRecord;
use crate::proto::ipc::{Request, Response, send_request};

pub(crate) struct Selection {
    pub ids: Vec<i64>,
    pub all_elements: bool,
}

pub(crate) fn resolve(config: &AppConfig, value: &str) -> Result<Selection> {
    if value.contains('.') {
        return Ok(Selection {
            ids: vec![resolve_job_reference(config, value)?],
            all_elements: false,
        });
    }
    let (base, index) = match value.split_once('_') {
        Some((base, index)) => (
            base,
            Some(
                index
                    .parse::<i32>()
                    .ok()
                    .filter(|index| *index >= 0)
                    .ok_or_else(|| MslotdError::from(format!("invalid array index: {value}")))?,
            ),
        ),
        None => (value, None),
    };
    let id = base
        .parse::<i64>()
        .map_err(|_| MslotdError::from(format!("invalid job id: {value}")))?;
    match send_request(
        config,
        &Request::ResolveJob {
            job_id: id,
            task_id: index,
        },
    )? {
        Response::ResolvedJobs { ids, .. } if ids.is_empty() => {
            Err(MslotdError::JobNotFound(value.into()))
        }
        Response::ResolvedJobs { ids, all_elements } => Ok(Selection { ids, all_elements }),
        Response::Error { message } => Err(message.into()),
        other => Err(format!("unexpected job resolution: {other:?}").into()),
    }
}

pub(crate) fn load(config: &AppConfig, selection: &Selection) -> Result<Vec<JobRecord>> {
    if let [id] = selection.ids[..] {
        return Ok(vec![crate::command::helpers::load_job(config, id)?]);
    }
    match send_request(
        config,
        &Request::ListJobs {
            estimate_start: false,
            states: None,
            ids: Some(selection.ids.clone()),
            user_name: None,
            partitions: None,
        },
    )? {
        Response::Jobs { mut jobs } => {
            jobs.sort_by_key(|job| job.id);
            Ok(jobs)
        }
        Response::Error { message } => Err(message.into()),
        other => Err(format!("unexpected job listing: {other:?}").into()),
    }
}

pub(crate) fn filters(config: &AppConfig, values: Option<Vec<String>>) -> Result<Option<Vec<i64>>> {
    values
        .map(|values| {
            let mut ids = Vec::new();
            for value in values {
                match resolve(config, &value) {
                    Ok(selection) => ids.extend(selection.ids),
                    Err(MslotdError::JobNotFound(_)) if !value.contains('_') => {}
                    Err(error) => return Err(error),
                }
            }
            ids.sort_unstable();
            ids.dedup();
            Ok(ids)
        })
        .transpose()
}

fn resolve_job_reference(config: &AppConfig, value: &str) -> Result<i64> {
    if let Some((parent, step)) = value.split_once('.') {
        let parent_job_id = parent
            .parse::<i64>()
            .map_err(|_| MslotdError::from(format!("invalid job id: {value}")))?;
        let step_id = step
            .parse::<u32>()
            .map_err(|_| MslotdError::from(format!("invalid step id: {value}")))?;
        return match send_request(config, &Request::ListSteps { parent_job_id })? {
            Response::Jobs { jobs } => jobs
                .into_iter()
                .find(|job| job.step_id == Some(step_id))
                .map(|job| job.id)
                .ok_or_else(|| MslotdError::from(format!("unknown step reference: {value}"))),
            Response::Error { message } => Err(MslotdError::from(message)),
            other => Err(MslotdError::from(format!(
                "unexpected response while resolving step reference {value}: {other:?}"
            ))),
        };
    }

    value
        .parse::<i64>()
        .map_err(|_| MslotdError::from(format!("invalid job id: {value}")))
}
