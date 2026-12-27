use crate::app::error::{MslotdError, Result};
use crate::model::cpu::Cpu;
use crate::model::job::JobRecord;
use crate::util::time::now_ts;
use rusqlite::params;

use super::job_paths::validate_output_paths;
use super::{JOB_SELECT_COLUMNS, Store, next_step_id_query};

impl Store {
    pub fn create_step(
        &self,
        parent_job_id: i64,
        request: &crate::model::job::SubmitRequest,
    ) -> Result<i64> {
        let parent = self
            .get_job(parent_job_id)?
            .ok_or_else(|| MslotdError::from(format!("parent job {parent_job_id} not found")))?;
        if parent.state != crate::model::job::JobState::Running && !parent.allocation_only {
            return Err("parent is not running".into());
        }
        let tasks = request.requested_tasks;
        let cpus = request.requested_cpus.for_tasks(tasks).0;
        if tasks == 0 || cpus == 0 || cpus > parent.allocation(&self.config)[0] {
            return Err("step CPU request must be positive and within its allocation".into());
        }
        let name = request
            .name
            .clone()
            .unwrap_or_else(|| request.script_name.clone());
        let next_step_id = self.next_step_id(parent_job_id)?;
        let submit_time = now_ts();
        self.conn.execute(
            "INSERT INTO jobs (
                parent_job_id, step_id, held, priority, name, user_name, state, partition, command, cwd,
                requested_cpus, requested_memory_mb, requested_tasks, requested_gpus, allocation_only,
                dependency, array_job_id, array_task_id, array_task_count, array_task_limit,
                submit_time, start_time, state_reason, time_limit_secs, begin_time, exclusive, script_path, stdout_path, stderr_path,
                export_env, open_mode, [constraint], requeue, requeue_count, allocated_cpus, allocated_gpus, step_overlap, process_context, requested_shards
            ) VALUES (?1, ?2, 0, ?18, ?3, ?4, 'PENDING', ?5, ?6, ?7, ?8, ?9, ?10, ?11, 1, NULL, NULL, NULL, NULL, NULL, ?12, NULL, '', NULL, NULL, 0, '', '', '', ?16, 'truncate', NULL, 0, 0, ?13, ?14, ?15, ?17, ?19)",
            params![
                parent_job_id,
                next_step_id as i64,
                name,
                request.user_name,
                parent.partition,
                request.command_override.clone().unwrap_or_default(),
                request.cwd,
                request.requested_cpus,
                parent.requested_memory_mb,
                tasks,
                parent.allocation(&self.config)[2],
                submit_time,
                Cpu(if request.step.exact { cpus } else { parent.allocation(&self.config)[0] }),
                parent.allocation(&self.config)[2],
                request.step.overlap,
                serde_json::to_string(&request.export_env)?,
                request.process_context.as_ref().map(serde_json::to_string).transpose()?,
                parent.priority,
                parent.requested_shards,
            ],
        )?;
        let step_id = self.conn.last_insert_rowid();
        validate_output_paths(&self.config, request, parent_job_id, &name, None, None)?;
        Ok(step_id)
    }

    pub fn list_steps(&self, parent_job_id: i64) -> Result<Vec<JobRecord>> {
        let columns = JOB_SELECT_COLUMNS.replace("export_env", "'[]' AS export_env");
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {columns}
             FROM jobs
             WHERE parent_job_id = ?1
             ORDER BY step_id ASC, id ASC"
        ))?;
        let rows = stmt.query_map([parent_job_id], super::row::map_job(self.config()))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub(crate) fn pending_steps(&self) -> Result<Vec<JobRecord>> {
        let mut stmt = self.conn.prepare(&format!("SELECT {JOB_SELECT_COLUMNS} FROM jobs WHERE state='PENDING' AND parent_job_id IS NOT NULL AND held=0 AND NOT EXISTS(SELECT 1 FROM client_suspensions s WHERE s.job_id=jobs.id) ORDER BY id"))?;
        let rows = stmt.query_map([], super::row::map_job(self.config()))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    pub(crate) fn step_ready(&self, step: &JobRecord) -> Result<bool> {
        let parent = self
            .get_job(step.parent_job_id.ok_or("step has no parent")?)?
            .ok_or("step parent missing")?;
        if parent.state != crate::model::job::JobState::Running {
            return Ok(false);
        }
        if step.step_overlap {
            return Ok(true);
        }
        let mut used = [0u64; 3];
        for sibling in self.list_steps(parent.id)? {
            if matches!(
                sibling.state,
                crate::model::job::JobState::Configuring
                    | crate::model::job::JobState::Running
                    | crate::model::job::JobState::Completing
            ) && !sibling.step_overlap
            {
                for (used, amount) in used.iter_mut().zip(sibling.allocation(&self.config)) {
                    *used += amount;
                }
            }
        }
        let available = parent.allocation(&self.config);
        let requested = step.allocation(&self.config);
        Ok([0, 2]
            .into_iter()
            .all(|i| requested[i] <= available[i].saturating_sub(used[i])))
    }

    fn next_step_id(&self, parent_job_id: i64) -> Result<u32> {
        next_step_id_query(&self.conn, parent_job_id)
    }
}
