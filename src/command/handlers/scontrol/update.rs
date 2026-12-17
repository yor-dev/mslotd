use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::helpers::validate_constraint;
use crate::model::job::JobRecord;
use crate::proto::ipc::Request;
use crate::submit::sbatch::parse_time_limit_secs;

pub(in crate::command::handlers) struct Update {
    name: Option<String>,
    partition: Option<String>,
    time_limit_secs: Option<u64>,
    priority: Option<i32>,
}
impl Update {
    pub(in crate::command::handlers) fn parse(updates: &[String]) -> Result<Self> {
        let mut name = None;
        let mut partition = None;
        let mut time_limit_secs = None;
        let mut priority = None;
        for update in updates {
            let Some((key, value)) = update.split_once('=') else {
                return Err(MslotdError::from(format!(
                    "invalid update expression: {update}"
                )));
            };
            match key.to_ascii_lowercase().as_str() {
                "jobname" => name = Some(value.to_string()),
                "partition" => partition = Some(value.to_string()),
                "timelimit" => time_limit_secs = Some(parse_time_limit_secs(value)?),
                "priority" => {
                    if value == "0" {
                        return Err(
                            "Priority=0 is unsupported through update; use mslotd scontrol hold ID"
                                .into(),
                        );
                    }
                    priority = Some(
                        value
                            .parse::<i32>()
                            .ok()
                            .filter(|value| *value > 0)
                            .ok_or_else(|| {
                                MslotdError::from(format!("unsupported priority: {value}"))
                            })?,
                    )
                }
                other => {
                    return Err(MslotdError::from(format!(
                        "unsupported update key: {other}"
                    )));
                }
            }
        }
        if name.is_none() && partition.is_none() && time_limit_secs.is_none() && priority.is_none()
        {
            return Err("no update fields provided".into());
        }
        Ok(Self {
            name,
            partition,
            time_limit_secs,
            priority,
        })
    }
    pub(in crate::command::handlers) fn pending_only(&self) -> bool {
        self.name.is_some() || self.partition.is_some() || self.priority.is_some()
    }
    pub(in crate::command::handlers) fn request(
        &self,
        config: &AppConfig,
        job: &JobRecord,
    ) -> Result<Request> {
        if self
            .partition
            .as_ref()
            .is_some_and(|p| !config.has_partition(p))
        {
            return Err("unknown partition".into());
        }
        if let (Some(partition), Some(constraint)) =
            (self.partition.as_deref(), job.constraint.as_deref())
        {
            validate_constraint(config, constraint, partition)?;
        }
        Ok(Request::UpdateJob {
            job_id: job.id,
            name: self.name.clone(),
            partition: self.partition.clone(),
            time_limit_secs: self.time_limit_secs,
            priority: self.priority,
        })
    }
}
