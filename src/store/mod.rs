mod array_creation;
mod attempts;
mod control_updates;
mod job_creation;
mod job_paths;
mod listing;
mod lookup;
mod node_reporting;
mod partition_reporting;
mod partition_stats;
mod planning;
mod resource_accounting;
mod row;
mod state_updates;
mod step_creation;
pub(crate) mod support;
mod updates;
mod view;
pub(crate) use view::ReadView;

use rusqlite::Connection;

use crate::app::config::AppConfig;
use crate::app::error::Result;
use crate::submit::sbatch::default_batch_output_pattern;
pub(crate) use row::{JOB_SELECT_COLUMNS, map_job};

const MIGRATION_SQL: &str = include_str!("../../migrations/0001_init.sql");

pub struct Store {
    conn: Connection,
    config: AppConfig,
}

impl Store {
    pub fn open(config: AppConfig) -> Result<Self> {
        config.ensure_dirs()?;
        let conn = Connection::open(&config.db_path)?;
        conn.execute_batch(MIGRATION_SQL)?;
        let columns = conn
            .prepare("PRAGMA table_info(jobs)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for (column, definition) in [
            ("allocated_cpus", "INTEGER"),
            ("allocated_gpus", "INTEGER"),
            ("step_overlap", "INTEGER NOT NULL DEFAULT 0"),
            ("process_context", "TEXT"),
            ("nice", "INTEGER NOT NULL DEFAULT 0"),
            ("requested_shards", "INTEGER NOT NULL DEFAULT 0"),
        ] {
            if !columns.iter().any(|existing| existing == column) {
                conn.execute(
                    &format!("ALTER TABLE jobs ADD COLUMN {column} {definition}"),
                    [],
                )?;
            }
        }
        if !columns.iter().any(|column| column == "submit_seq") {
            conn.execute_batch(
                "BEGIN;
                 ALTER TABLE jobs ADD COLUMN submit_seq INTEGER NOT NULL DEFAULT 0;
                 WITH submissions AS (
                     SELECT id, dense_rank() OVER (ORDER BY COALESCE(array_job_id, id)) AS seq
                     FROM jobs WHERE parent_job_id IS NULL
                 )
                 UPDATE jobs SET submit_seq = submissions.seq FROM submissions
                 WHERE submissions.id = COALESCE(jobs.parent_job_id, jobs.id);
                 COMMIT;",
            )?;
        }
        let store = Self { conn, config };
        if !columns.iter().any(|column| column == "saved_priority") {
            let tx = store.conn.unchecked_transaction()?;
            tx.execute("ALTER TABLE jobs ADD COLUMN saved_priority INTEGER", [])?;
            if columns.iter().any(|column| column == "nice") {
                let ids = tx
                    .prepare("SELECT id FROM jobs WHERE state != 'PENDING'")?
                    .query_map([], |row| row.get::<_, i64>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let now = crate::util::time::now_ts();
                for id in ids {
                    let priority = store.priority_snapshot(id, now)?;
                    tx.execute(
                        "UPDATE jobs SET saved_priority=?1 WHERE id=?2",
                        (priority, id),
                    )?;
                }
            } else {
                tx.execute(
                    "UPDATE jobs SET saved_priority=priority WHERE state != 'PENDING'",
                    [],
                )?;
            }
            tx.commit()?;
        }
        Ok(store)
    }

    pub fn config(&self) -> &AppConfig {
        &self.config
    }
}

fn default_output_pattern(array_task_id: Option<i32>) -> &'static str {
    if array_task_id.is_some() {
        "slurm-%A_%a.out"
    } else {
        default_batch_output_pattern()
    }
}

fn next_step_id_query(conn: &Connection, parent_job_id: i64) -> Result<u32> {
    let current = conn.query_row(
        "SELECT COALESCE(MAX(step_id), -1) FROM jobs WHERE parent_job_id = ?1",
        [parent_job_id],
        |row| row.get::<_, i64>(0),
    )?;
    Ok((current + 1).max(0) as u32)
}

#[cfg(test)]
mod tests {
    use super::Store;
    use crate::app::config::AppConfig;
    use crate::model::job::{JobRecord, JobState, OpenMode, SubmitRequest};
    use crate::store::support::order_pending_jobs;
    use crate::util::time::now_ts;

    fn finish(
        store: &Store,
        id: i64,
        state: JobState,
        code: Option<i32>,
        signal: Option<i32>,
        _reason: Option<&str>,
    ) -> crate::app::error::Result<JobRecord> {
        use crate::runtime::engine::{Attempt, EndReason, Engine, Phase, Reservation};
        use crate::runtime::keeper::{AttemptId, Completion, Drained};
        let job = store.get_job(id)?.unwrap();
        let attempt = AttemptId {
            job: id,
            generation: job.requeue_count,
        };
        let mut engine = Engine::default();
        engine.insert(Attempt {
            id: attempt,
            parent: None,
            phase: Phase::Pending,
            requeue: job.requeue,
        })?;
        engine.start(
            attempt,
            Some(Reservation {
                declared: [0; 3],
                gpu_ids: vec![],
            }),
            [0; 3],
        )?;
        engine.drain(
            attempt,
            if state == JobState::Cancelled {
                EndReason::Cancelled
            } else {
                EndReason::Natural
            },
        )?;
        engine.drained(&Drained {
            reason: crate::runtime::engine::EndReason::Natural,
            max_rss_kb: None,
            attempt,
            tasks: code
                .map(Completion::Exited)
                .or(signal.map(Completion::Signalled))
                .into_iter()
                .collect(),
            output_error: None,
        })?;
        store.save_attempt(&engine.attempts[&id])?;
        Ok(store.get_job(id)?.unwrap())
    }

    fn pending_job(
        id: i64,
        array_job_id: Option<i64>,
        priority: u32,
        submit_time: i64,
    ) -> crate::runtime::backfill::PlanningRow {
        crate::runtime::backfill::PlanningRow {
            id,
            array_job_id,
            priority,
            submit_time,
            requested_cpus: crate::model::cpu::Cpu::whole(1),
            requested_tasks: 1,
            requested_memory_mb: 1,
            requested_gpus: 0,
            requested_shards: 0,
            time_limit_secs: Some(10),
            exclusive: false,
            array_task_limit: None,
            held: false,
            client_suspended: false,
            begin_time: None,
            dependency: None,
            name: format!("job-{id}"),
            user_name: "test".into(),
            partition: "cpu".into(),
        }
    }

    #[test]
    fn scheduler_interleaves_array_groups() {
        let ordered = order_pending_jobs(vec![
            pending_job(1, Some(1), 0, 0),
            pending_job(2, Some(1), 0, 1),
            pending_job(3, Some(3), 0, 2),
            pending_job(4, Some(3), 0, 3),
        ]);
        let ids = ordered.into_iter().map(|job| job.id).collect::<Vec<_>>();
        assert_eq!(ids, vec![1, 3, 2, 4]);
    }

    #[test]
    fn array_rounds_do_not_mix_priorities() {
        let ordered = order_pending_jobs(vec![
            pending_job(1, None, 1, 0),
            pending_job(2, Some(2), 2, 1),
            pending_job(3, Some(2), 2, 1),
        ]);
        assert_eq!(
            ordered.iter().map(|job| job.id).collect::<Vec<_>>(),
            [2, 3, 1]
        );
    }

    #[test]
    fn scheduler_prefers_higher_explicit_priority() {
        let older = pending_job(10, None, 0, 0);
        let newer = pending_job(11, None, 100, 100);
        let ordered = order_pending_jobs(vec![older, newer]);
        assert_eq!(ordered[0].id, 11);
    }

    #[test]
    fn requeue_eligibility_preserves_failed_result() {
        let root = std::env::temp_dir().join(format!(
            "mslotd-phase5-requeue-{}-{}",
            std::process::id(),
            now_ts()
        ));
        std::fs::create_dir_all(&root).expect("create temp root");
        let mut config = AppConfig::load().unwrap();
        config.run_dir = root.join("run");
        config.jobs_dir = root.join("lib/jobs");
        config.db_path = root.join("lib/state.db");
        config.socket_path = root.join("run/mslotd.sock");
        let store = Store::open(config).expect("open store");
        let request = SubmitRequest {
            nice: 0,
            process_context: None,
            step: Default::default(),
            name: Some("demo".to_string()),
            user_name: "test".to_string(),
            partition: store.config().default_partition().to_string(),
            cwd: root.to_string_lossy().to_string(),
            script_name: "job.sh".to_string(),
            script_body: "#!/usr/bin/env bash\nexit 1\n".to_string(),
            command_override: None,
            requested_cpus: crate::model::cpu::Cpu::whole(1),
            requested_tasks: 1,
            requested_memory_mb: 64,
            requested_gpus: 0,
            requested_shards: 0,
            allocation_only: false,
            dependency: None,
            array_spec: None,
            time_limit_secs: None,
            begin_time: None,
            exclusive: false,
            stdout_path: None,
            stderr_path: None,
            constraint: None,
            export_env: Vec::new(),
            open_mode: OpenMode::Truncate,
            requeue: true,
        };

        let job_id = store.create_job(request).expect("create job");
        let job = finish(
            &store,
            job_id,
            JobState::Failed,
            Some(1),
            None,
            Some("NonZeroExitCode"),
        )
        .expect("first finish");
        assert_eq!(job.state, JobState::Failed);
        assert_eq!(job.requeue_count, 0);
        assert_eq!(job.exit_code, Some(1));

        std::fs::remove_dir_all(&root).expect("remove temp root");
    }

    #[test]
    fn phase5_does_not_requeue_cancelled_job() {
        let root = std::env::temp_dir().join(format!(
            "mslotd-phase5-cancel-{}-{}",
            std::process::id(),
            now_ts()
        ));
        std::fs::create_dir_all(&root).expect("create temp root");
        let mut config = AppConfig::load().unwrap();
        config.run_dir = root.join("run");
        config.jobs_dir = root.join("lib/jobs");
        config.db_path = root.join("lib/state.db");
        config.socket_path = root.join("run/mslotd.sock");
        let store = Store::open(config).expect("open store");
        let request = SubmitRequest {
            nice: 0,
            process_context: None,
            step: Default::default(),
            name: Some("demo".to_string()),
            user_name: "test".to_string(),
            partition: store.config().default_partition().to_string(),
            cwd: root.to_string_lossy().to_string(),
            script_name: "job.sh".to_string(),
            script_body: "#!/usr/bin/env bash\nsleep 1\n".to_string(),
            command_override: None,
            requested_cpus: crate::model::cpu::Cpu::whole(1),
            requested_tasks: 1,
            requested_memory_mb: 64,
            requested_gpus: 0,
            requested_shards: 0,
            allocation_only: false,
            dependency: None,
            array_spec: None,
            time_limit_secs: None,
            begin_time: None,
            exclusive: false,
            stdout_path: None,
            stderr_path: None,
            constraint: None,
            export_env: Vec::new(),
            open_mode: OpenMode::Truncate,
            requeue: true,
        };

        let job_id = store.create_job(request).expect("create job");
        let job = finish(
            &store,
            job_id,
            JobState::Cancelled,
            None,
            Some(15),
            Some("CancelledByUser"),
        )
        .expect("finish");
        assert_eq!(job.state, JobState::Cancelled);
        assert_eq!(job.requeue_count, 0);

        std::fs::remove_dir_all(&root).expect("remove temp root");
    }
}
