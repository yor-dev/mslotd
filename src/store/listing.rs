use rusqlite::params;

use crate::app::error::Result;
use crate::model::job::{JobRecord, JobState};
use crate::store::support::filter_jobs;

use super::{JOB_SELECT_COLUMNS, ReadView, map_job};

/// Finished jobs leave the queue after Slurm's default MinJobAge; accounting keeps them.
const MIN_JOB_AGE_SECS: i64 = 300;

pub(super) const QUEUED_IDS: &str =
    "parent_job_id IS NULL AND id IN (SELECT value FROM json_each(?1))";
pub(super) const QUEUED_SINCE: &str =
    "parent_job_id IS NULL AND (end_time IS NULL OR end_time >= ?1)";
pub(super) const ACCOUNTING_IDS: &str = "id IN (SELECT value FROM json_each(?1))
     OR parent_job_id IN (SELECT value FROM json_each(?1))";
pub(super) const ACCOUNTING_SINCE: &str = "end_time IS NULL OR end_time >= ?1";

pub(super) fn select_query(condition: &str) -> String {
    let columns = JOB_SELECT_COLUMNS.replace("export_env", "'[]' AS export_env");
    // The unary plus keeps SQLite from scanning every job just to avoid the sort.
    format!("SELECT {columns} FROM jobs WHERE {condition} ORDER BY +id DESC")
}

impl ReadView<'_> {
    fn select_jobs(
        &self,
        condition: &str,
        params: impl rusqlite::Params,
    ) -> Result<Vec<JobRecord>> {
        let mut stmt = self.conn.prepare(&select_query(condition))?;
        let rows = stmt.query_map(params, map_job(self.config()))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    pub fn list_jobs(
        &self,
        states: Option<&[JobState]>,
        ids: Option<&[i64]>,
        user_name: Option<&str>,
        partitions: Option<&[String]>,
    ) -> Result<Vec<JobRecord>> {
        let jobs = if let Some(ids) = ids {
            self.select_jobs(QUEUED_IDS, [serde_json::to_string(ids)?])
        } else {
            self.select_jobs(
                QUEUED_SINCE,
                [crate::util::time::now_ts() - MIN_JOB_AGE_SECS],
            )
        }?;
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
        let mut jobs = if let Some(ids) = ids {
            self.select_jobs(ACCOUNTING_IDS, [serde_json::to_string(ids)?])
        } else if let Some(start) = start_time {
            self.select_jobs(ACCOUNTING_SINCE, [start])
        } else {
            self.select_jobs("TRUE", [])
        }?;
        for job in &mut jobs {
            if job.state == JobState::Configuring {
                job.state = JobState::Running;
            }
        }
        if ids.is_some()
            && states.is_some_and(|states| states.iter().any(|state| !state.is_terminal()))
            && jobs
                .iter()
                .any(|job| ids.is_some_and(|ids| ids.contains(&job.id)) && job.state.is_terminal())
        {
            return Err("historical active-state queries for finished jobs are unsupported".into());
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
