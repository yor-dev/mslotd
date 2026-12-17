use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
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
    let jobs = match send_request(
        config,
        &Request::ListJobs {
            estimate_start: false,
            states: None,
            ids: None,
            user_name: None,
            partitions: None,
        },
    )? {
        Response::Jobs { jobs } => jobs,
        Response::Error { message } => return Err(message.into()),
        other => return Err(format!("unexpected job listing: {other:?}").into()),
    };
    let all_elements = index.is_none() && jobs.iter().any(|job| job.array_job_id == Some(id));
    let mut ids: Vec<_> = jobs
        .into_iter()
        .filter(|job| match index {
            Some(index) => job.array_job_id == Some(id) && job.array_task_id == Some(index),
            None => job.id == id || job.array_job_id == Some(id),
        })
        .map(|job| job.id)
        .collect();
    ids.sort_unstable();
    if ids.is_empty() {
        if index.is_some() {
            return Err(MslotdError::JobNotFound(value.into()));
        }
        ids.push(id);
    }
    Ok(Selection { ids, all_elements })
}

pub(crate) fn filters(config: &AppConfig, values: Option<Vec<String>>) -> Result<Option<Vec<i64>>> {
    values
        .map(|values| {
            let mut ids = Vec::new();
            for value in values {
                ids.extend(resolve(config, &value)?.ids);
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
