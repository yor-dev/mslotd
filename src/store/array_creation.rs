use crate::app::error::{MslotdError, Result};
use crate::model::job::SubmitRequest;
use crate::store::support::default_name;
use crate::submit::sbatch::parse_array_spec;

use super::Store;

impl Store {
    pub(super) fn create_array_jobs(&self, mut request: SubmitRequest) -> Result<i64> {
        let spec = parse_array_spec(
            request
                .array_spec
                .as_deref()
                .ok_or_else(|| MslotdError::from("missing array specification"))?,
        )?;
        for (key, value) in [
            ("SLURM_ARRAY_TASK_MIN", spec.task_ids.first()),
            ("SLURM_ARRAY_TASK_MAX", spec.task_ids.last()),
        ] {
            request.export_env.retain(|(name, _)| name != key);
            request
                .export_env
                .push((key.into(), value.ok_or("empty array")?.to_string()));
        }
        let base_name = request
            .name
            .clone()
            .unwrap_or_else(|| default_name(&request.script_name));
        let task_count = spec.task_ids.len() as u32;
        let mut array_job_id = None;
        let transaction = self.conn.unchecked_transaction()?;
        let mut created = Vec::new();

        let result = (|| -> Result<i64> {
            for task_id in spec.task_ids {
                let job_id = self.create_job_entry(
                    &request,
                    array_job_id,
                    Some(task_id),
                    Some(task_count),
                    spec.limit,
                    base_name.clone(),
                )?;
                created.push(job_id);
                if array_job_id.is_none() {
                    array_job_id = Some(job_id);
                    self.conn
                        .execute("UPDATE jobs SET array_job_id = ?1 WHERE id = ?1", [job_id])?;
                }
            }

            array_job_id.ok_or_else(|| MslotdError::from("array specification produced no jobs"))
        })();
        if result.is_err() {
            for job_id in created {
                let _ = std::fs::remove_dir_all(self.config.jobs_dir.join(job_id.to_string()));
            }
        }
        let id = result?;
        transaction.commit()?;
        Ok(id)
    }
}
