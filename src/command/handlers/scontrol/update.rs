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
    priority: Option<u32>,
    nice: Option<i32>,
}
impl Update {
    pub(in crate::command::handlers) fn parse(updates: &[String]) -> Result<Self> {
        let mut name = None;
        let mut partition = None;
        let mut time_limit_secs = None;
        let mut priority = None;
        let mut nice = None;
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
                "nice" => nice = Some(crate::command::args::parse_nice(value)?),
                "priority" => {
                    priority = Some(
                        value
                            .parse::<u32>()
                            .map_err(|_| format!("unsupported priority: {value}"))?,
                    )
                }
                other => {
                    return Err(MslotdError::from(format!(
                        "unsupported update key: {other}"
                    )));
                }
            }
        }
        if priority.is_some() && nice.is_some() {
            return Err("set Priority or Nice separately".into());
        }
        if nice.is_none()
            && name.is_none()
            && partition.is_none()
            && time_limit_secs.is_none()
            && priority.is_none()
        {
            return Err("no update fields provided".into());
        }
        Ok(Self {
            name,
            partition,
            time_limit_secs,
            priority,
            nice,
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
            nice: self.nice,
        })
    }
}
