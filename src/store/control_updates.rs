use rusqlite::params;

use crate::app::error::{MslotdError, Result};
use crate::model::job::JobState;

use super::Store;

impl Store {
    fn require_pending(&self, id: i64) -> Result<()> {
        if self
            .get_job(id)?
            .is_some_and(|j| j.state == JobState::Pending)
        {
            Ok(())
        } else {
            Err("job is not pending".into())
        }
    }

    pub fn hold_job(&self, job_id: i64) -> Result<()> {
        self.require_pending(job_id)?;
        self.conn.execute(
            "UPDATE jobs SET held = 1, state_reason = 'JobHeldUser' WHERE id = ?1 AND state = 'PENDING'",
            [job_id],
        )?;
        Ok(())
    }

    pub fn release_job(&self, job_id: i64) -> Result<()> {
        self.require_pending(job_id)?;
        self.conn.execute(
            "UPDATE jobs SET held = 0, state_reason = 'Resources' WHERE id = ?1 AND state = 'PENDING'",
            [job_id],
        )?;
        Ok(())
    }

    pub fn update_job_fields(
        &self,
        job_id: i64,
        name: Option<&str>,
        partition: Option<&str>,
        time_limit_secs: Option<u64>,
        priority: Option<u32>,
        nice: Option<i32>,
    ) -> Result<()> {
        let job = self
            .get_job(job_id)?
            .ok_or_else(|| MslotdError::from(format!("job {job_id} not found")))?;

        nice.map(crate::model::job::validate_nice).transpose()?;
        if priority.is_some() && job.state != JobState::Pending {
            return Err("priority can only be updated while pending".into());
        }
        if nice.is_some() && job.state.is_terminal() {
            return Err("cannot change Nice after the job has finished".into());
        }
        if let Some(value) = name {
            if job.state != JobState::Pending {
                return Err(MslotdError::from(
                    "job name can only be updated while pending",
                ));
            }
            self.conn.execute(
                "UPDATE jobs SET name = ?1 WHERE id = ?2",
                params![value, job_id],
            )?;
        }
        if let Some(value) = partition {
            if job.state != JobState::Pending {
                return Err(MslotdError::from(
                    "partition can only be updated while pending",
                ));
            }
            self.conn.execute(
                "UPDATE jobs SET partition = ?1 WHERE id = ?2 AND state = 'PENDING'",
                params![value, job_id],
            )?;
        }
        if let Some(value) = time_limit_secs {
            if job.state.is_terminal() {
                return Err(MslotdError::from(
                    "time limit cannot be updated after the job has finished",
                ));
            }
            self.conn.execute(
                "UPDATE jobs SET time_limit_secs = ?1 WHERE id = ?2",
                params![value as i64, job_id],
            )?;
        }
        if let Some(value) = priority {
            if value == 0 {
                return self.hold_job(job_id);
            }
            self.conn.execute(
                "UPDATE jobs SET priority = ?1, nice = 0, held = 0, state_reason = 'Resources' WHERE id = ?2",
                params![value, job_id],
            )?;
        }
        if let Some(value) = nice {
            self.conn.execute(
                "UPDATE jobs SET nice = ?1 WHERE id = ?2 AND priority = 0",
                params![value, job_id],
            )?;
        }
        Ok(())
    }
}
