use rusqlite::params;

use crate::app::error::Result;
use crate::model::job::{JobRecord, JobState};
use crate::store::support::filter_jobs;

use super::{JOB_SELECT_COLUMNS, ReadView, map_job};

impl ReadView<'_> {
    pub fn list_jobs(
        &self,
        states: Option<&[JobState]>,
        ids: Option<&[i64]>,
        user_name: Option<&str>,
        partitions: Option<&[String]>,
    ) -> Result<Vec<JobRecord>> {
        let columns = JOB_SELECT_COLUMNS.replace("export_env", "'[]' AS export_env");
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {columns}
             FROM jobs
             WHERE parent_job_id IS NULL"
        ))?;
        let rows = stmt.query_map([], map_job(self.config()))?;
        let mut jobs = rows.collect::<std::result::Result<Vec<_>, _>>()?;
        jobs.sort_by_key(|job| std::cmp::Reverse(job.id));
        Ok(filter_jobs(
            jobs, states, ids, user_name, partitions, None, None,
        ))
    }

    pub fn list_accounting_jobs(
        &self,
        states: Option<&[JobState]>,
        ids: Option<&[i64]>,
        user_name: Option<&str>,
        partitions: Option<&[String]>,
        start_time: Option<i64>,
        end_time: Option<i64>,
    ) -> Result<Vec<JobRecord>> {
        let columns = JOB_SELECT_COLUMNS.replace("export_env", "'[]' AS export_env");
        let mut stmt = self.conn.prepare(&format!("SELECT {columns} FROM jobs"))?;
        let rows = stmt.query_map([], map_job(self.config()))?;
        let mut jobs = rows.collect::<std::result::Result<Vec<_>, _>>()?;
        for job in &mut jobs {
            if job.state == JobState::Configuring {
                job.state = JobState::Running;
            }
        }

        jobs.sort_by_key(|job| std::cmp::Reverse(job.id));
        if ids.is_some()
            && states.is_some_and(|states| states.iter().any(|state| !state.is_terminal()))
            && jobs
                .iter()
                .any(|job| ids.is_some_and(|ids| ids.contains(&job.id)) && job.state.is_terminal())
        {
            return Err("historical active-state queries for finished jobs are unsupported".into());
        }
        if let Some(ids) = ids {
            jobs.retain(|job| {
                ids.contains(&job.id)
                    || job
                        .parent_job_id
                        .is_some_and(|parent| ids.contains(&parent))
            });
        }
        Ok(filter_jobs(
            jobs, states, None, user_name, partitions, start_time, end_time,
        ))
    }

    pub fn has_active_job_with_name(
        &self,
        user_name: &str,
        job_name: &str,
        exclude_job_id: i64,
    ) -> Result<bool> {
        let count = self.conn.query_row(
            "SELECT COUNT(*) FROM jobs
             WHERE user_name = ?1 AND name = ?2 AND id < ?3 AND parent_job_id IS NULL AND state IN ('PENDING', 'CONFIGURING', 'RUNNING', 'COMPLETING')",
            params![user_name, job_name, exclude_job_id],
            |row| row.get::<_, i64>(0),
        )?;
        Ok(count > 0)
    }
}
