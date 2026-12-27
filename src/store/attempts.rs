use crate::model::cpu::Cpu;
use rusqlite::params;

use crate::app::error::Result;
use crate::runtime::engine::Attempt;

use super::Store;

impl Store {
    pub(crate) fn client_suspension(&self, job: i64, suspended: bool) -> Result<bool> {
        let sql = if suspended {
            "INSERT OR IGNORE INTO client_suspensions(job_id) VALUES(?1)"
        } else {
            "DELETE FROM client_suspensions WHERE job_id=?1"
        };
        Ok(self.conn.execute(sql, [job])? != 0)
    }

    pub(crate) fn client_suspended(&self, job: i64) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM client_suspensions WHERE job_id=?1)",
            [job],
            |r| r.get(0),
        )?)
    }

    pub(crate) fn ticket_job(&self, ticket: &str) -> Result<Option<i64>> {
        use rusqlite::OptionalExtension;
        Ok(self
            .conn
            .query_row(
                "SELECT job_id FROM attached_tickets WHERE ticket=?1",
                [ticket],
                |r| r.get(0),
            )
            .optional()?)
    }
    pub(crate) fn submission_members(
        &self,
        job: i64,
    ) -> Result<Vec<(i64, crate::model::job::JobState, Option<i32>)>> {
        let mut statement=self.conn.prepare("SELECT id,state,exit_code FROM jobs WHERE parent_job_id IS NULL AND (id=?1 OR array_job_id=?1)")?;
        let rows = statement.query_map([job], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i32>>(2)?,
            ))
        })?;
        rows.map(|row| {
            let (id, state, code) = row?;
            Ok((
                id,
                state
                    .parse()
                    .map_err(crate::app::error::MslotdError::from)?,
                code,
            ))
        })
        .collect()
    }
    pub(crate) fn execution_owner(&self, job: i64) -> Result<i64> {
        use rusqlite::OptionalExtension;
        Ok(self
            .conn
            .query_row(
                "SELECT parent_job_id FROM task_steps WHERE step_job_id=?1",
                [job],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(job))
    }

    pub(crate) fn attached_tickets(&self) -> Result<Vec<(String, i64)>> {
        let mut statement = self.conn.prepare("SELECT t.ticket, t.job_id FROM attached_tickets t JOIN jobs j ON j.id=t.job_id WHERE j.state NOT IN ('COMPLETED','FAILED','CANCELLED','NODE_FAIL')")?;
        let rows = statement.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub(crate) fn create_attached(
        &self,
        request: crate::model::job::SubmitRequest,
        ticket: &str,
        parent: Option<i64>,
        implicit_step: bool,
    ) -> Result<i64> {
        use rusqlite::OptionalExtension;
        if let Some(id) = self
            .conn
            .query_row(
                "SELECT job_id FROM attached_tickets WHERE ticket=?1",
                [ticket],
                |r| r.get(0),
            )
            .optional()?
        {
            return Ok(id);
        }
        let transaction = self.conn.unchecked_transaction()?;
        let requeue = request.requeue;
        let id = if let Some(parent) = parent {
            self.create_step(parent, &request)?
        } else {
            self.create_job(request.clone())?
        };
        if implicit_step {
            let step = self.create_step(id, &request)?;
            transaction.execute(
                "INSERT INTO task_steps(parent_job_id,step_job_id) VALUES(?1,?2)",
                params![id, step],
            )?;
        }

        let attempt = Attempt {
            id: crate::runtime::keeper::AttemptId {
                job: id,
                generation: 0,
            },
            parent,
            phase: crate::runtime::engine::Phase::Pending,
            requeue,
        };
        transaction.execute(
            "INSERT INTO attempts(job_id,body) VALUES(?1,?2)",
            params![id, serde_json::to_string(&attempt)?],
        )?;
        transaction.execute(
            "INSERT INTO attached_tickets(ticket,job_id) VALUES(?1,?2)",
            params![ticket, id],
        )?;
        transaction.commit()?;
        Ok(id)
    }

    pub(super) fn priority_snapshot(&self, id: i64, now: i64) -> Result<Option<u32>> {
        use rusqlite::OptionalExtension;

        let mut query = self.conn.prepare_cached(
            "SELECT saved_priority,held,priority,nice,submit_seq,
                    COALESCE(start_time,end_time,?2),submit_time,begin_time,requested_cpus,requested_tasks
             FROM jobs WHERE id=?1"
        )?;
        Ok(query
            .query_row((id, now), |row| {
                super::row::priority(row, &self.config, row.get(5)?)
            })
            .optional()?)
    }

    pub(crate) fn save_attempt(&self, attempt: &Attempt) -> Result<()> {
        let transaction = self.conn.unchecked_transaction()?;
        transaction.execute(
            "INSERT INTO attempts(job_id, body) VALUES (?1, ?2)
             ON CONFLICT(job_id) DO UPDATE SET body = excluded.body",
            params![attempt.id.job, serde_json::to_string(attempt)?],
        )?;
        use crate::runtime::engine::{EndReason, Phase};
        use crate::runtime::keeper::Completion;
        use crate::util::time::now_ts;
        let (state, pgid, completion, reason) = match &attempt.phase {
            Phase::Pending => (
                "PENDING",
                None,
                None,
                if attempt.id.generation == 0 {
                    "Resources"
                } else {
                    "Requeued"
                }
                .to_string(),
            ),
            Phase::Starting { .. } => ("CONFIGURING", None, None, "Starting".to_string()),
            Phase::Running { pgid, .. } => ("RUNNING", Some(*pgid), None, String::new()),
            Phase::Draining { pgid, reason, .. } => {
                ("COMPLETING", *pgid, None, format!("{reason:?}"))
            }
            Phase::Terminal { completion, reason } => {
                let state = if matches!(
                    reason,
                    EndReason::Cancelled
                        | EndReason::ClientGone
                        | EndReason::ClientStopped
                        | EndReason::ParentEnded
                ) {
                    "CANCELLED"
                } else if *reason == EndReason::NodeDown {
                    "NODE_FAIL"
                } else if *reason == EndReason::Natural
                    && *completion == Some(Completion::Exited(0))
                {
                    "COMPLETED"
                } else {
                    "FAILED"
                };
                let label = match reason {
                    EndReason::Natural if state == "COMPLETED" => "Completed".to_string(),
                    EndReason::Natural if matches!(completion, Some(Completion::Signalled(_))) => {
                        "Signal".to_string()
                    }
                    EndReason::Natural => "NonZeroExitCode".to_string(),
                    EndReason::Cancelled => "CancelledByUser".to_string(),
                    other => format!("{other:?}"),
                };
                (state, None, completion.clone(), label)
            }
        };
        let (code, signal) = match completion {
            Some(Completion::Exited(c)) => (Some(c), None),
            Some(Completion::Signalled(s)) => (None, Some(s)),
            None => (None, None),
        };
        let gpu_ids = attempt
            .phase
            .reservation()
            .map(|r| super::support::join_gpu_ids(&r.gpu_ids))
            .unwrap_or_default();
        let starting = matches!(
            attempt.phase,
            Phase::Starting { .. } | Phase::Running { .. }
        );
        let now = now_ts();
        let saved_priority = if state == "PENDING" {
            None
        } else {
            self.priority_snapshot(attempt.id.job, now)?
        };
        transaction.execute("UPDATE jobs SET state=?1, saved_priority=?15,
            state_reason=CASE WHEN ?1='PENDING' AND ?7>?14 AND requeue_count<?7 THEN 'JobHeldAdmin' WHEN ?1='PENDING' AND held=1 AND state_reason='JobHeldAdmin' THEN state_reason ELSE ?2 END,
            held=CASE WHEN ?1='PENDING' AND ?7>?14 AND requeue_count<?7 THEN 1 ELSE held END,
            pgid=CASE WHEN ?1='PENDING' THEN NULL ELSE COALESCE(?3,pgid) END, pid=CASE WHEN ?1='PENDING' THEN NULL ELSE COALESCE(?3,pid) END,
            exit_code=?4, term_signal=?5, assigned_gpus=?6, requeue_count=?7,
            allocated_cpus=CASE WHEN ?1='PENDING' AND parent_job_id IS NULL THEN NULL ELSE COALESCE(?12,allocated_cpus) END,
            allocated_gpus=CASE WHEN ?1='PENDING' AND parent_job_id IS NULL THEN NULL ELSE COALESCE(?13,allocated_gpus) END,
            max_rss_kb=CASE WHEN ?1='PENDING' THEN NULL ELSE max_rss_kb END,
            reserved=?10, start_time=CASE WHEN ?1='PENDING' THEN NULL WHEN ?11 THEN COALESCE(start_time,?8) ELSE start_time END,
            end_time=CASE WHEN ?1 IN ('COMPLETED','FAILED','CANCELLED','NODE_FAIL') THEN ?8 ELSE NULL END WHERE id=?9",
            params![state, reason, pgid, code, signal, gpu_ids, attempt.id.generation, now, attempt.id.job, attempt.phase.reservation().is_some(), starting, attempt.phase.reservation().map(|r| Cpu(r.declared[0])), attempt.phase.reservation().map(|r| r.declared[2] as i64), crate::runtime::engine::MAX_BATCH_REQUEUE, saved_priority])?;
        transaction.execute("UPDATE jobs SET (state,state_reason,pgid,pid,exit_code,term_signal,start_time,end_time,allocated_cpus,allocated_gpus,max_rss_kb,saved_priority) =
            (SELECT state,state_reason,pgid,pid,exit_code,term_signal,start_time,end_time,allocated_cpus,allocated_gpus,max_rss_kb,saved_priority FROM jobs WHERE id=?1)
            WHERE id=(SELECT step_job_id FROM task_steps WHERE parent_job_id=?1)", [attempt.id.job])?;
        transaction.commit()?;
        Ok(())
    }

    pub(crate) fn load_attempts(&self) -> Result<Vec<Attempt>> {
        let mut statement = self
            .conn
            .prepare("SELECT body FROM attempts ORDER BY job_id")?;
        let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
        rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::config::AppConfig;
    use crate::runtime::engine::{EndReason, Phase, Reservation};
    use crate::runtime::keeper::{AttemptId, Completion};

    #[test]
    fn attempt_store_roundtrips_and_replaces_one_generation() {
        let root = std::env::temp_dir().join(format!("sd-u3-{}", std::process::id()));
        let mut config = AppConfig::load().unwrap();
        config.run_dir = root.join("run");
        config.jobs_dir = root.join("jobs");
        config.db_path = root.join("state.db");
        config.socket_path = root.join("run/sock");
        let store = Store::open(config.clone()).unwrap();
        store.conn.execute("INSERT INTO jobs(id,name,state,command,cwd,requested_cpus,requested_memory_mb,requested_gpus,submit_time) VALUES(1,'job','PENDING','true','/tmp',2,256,1,0)",[]).unwrap();
        let mut attempt = Attempt {
            id: AttemptId {
                job: 1,
                generation: 0,
            },
            parent: None,
            phase: Phase::Starting {
                reservation: Some(Reservation {
                    declared: [2000, 256, 1],
                    gpu_ids: vec![0],
                }),
            },
            requeue: true,
        };
        store.save_attempt(&attempt).unwrap();
        assert_eq!(
            store.get_job(1).unwrap().unwrap().state.as_str(),
            "CONFIGURING"
        );
        assert_eq!(store.get_job(1).unwrap().unwrap().state.short_code(), "CF");
        assert_eq!(
            store.running_usage_totals(None).unwrap(),
            (Cpu::whole(2), 256, 1)
        );
        assert_eq!(store.view().reserved_jobs().unwrap()[0].gpu_ids, vec![0]);
        assert_eq!(
            store
                .view()
                .reserved_jobs()
                .unwrap()
                .iter()
                .map(|j| j.id)
                .collect::<Vec<_>>(),
            vec![1]
        );

        drop(store);
        let store = Store::open(config).unwrap();
        assert_eq!(store.load_attempts().unwrap(), vec![attempt.clone()]);
        attempt.phase = Phase::Terminal {
            completion: Some(Completion::Signalled(9)),
            reason: EndReason::Natural,
        };
        store.save_attempt(&attempt).unwrap();
        assert_eq!(store.load_attempts().unwrap(), vec![attempt]);
        assert_eq!(store.running_usage_totals(None).unwrap(), (Cpu(0), 0, 0));
        assert!(store.view().reserved_jobs().unwrap().is_empty());
        store.conn.execute("INSERT INTO jobs(id,name,state,command,cwd,requested_cpus,requested_memory_mb,requested_gpus,submit_time) VALUES(2,'cancelled','PENDING','true','/tmp',2,256,1,0)",[]).unwrap();
        store
            .save_attempt(&Attempt {
                id: AttemptId {
                    job: 2,
                    generation: 0,
                },
                parent: None,
                requeue: false,
                phase: Phase::Draining {
                    reservation: None,
                    pgid: None,
                    reason: EndReason::Cancelled,
                },
            })
            .unwrap();
        assert_eq!(store.running_usage_totals(None).unwrap(), (Cpu(0), 0, 0));
        assert!(store.view().reserved_jobs().unwrap().is_empty());
        assert_eq!(store.get_job(2).unwrap().unwrap().start_time, None);

        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
