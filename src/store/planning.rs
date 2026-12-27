use crate::model::cpu::Cpu;
use rusqlite::OptionalExtension;

use super::ReadView;
use crate::app::error::Result;
use crate::model::job::JobState;
use crate::runtime::backfill::PlanningRow;

const PENDING_COLUMNS: &str = "id, requested_cpus, requested_tasks, requested_memory_mb, requested_gpus, time_limit_secs, exclusive, array_job_id, array_task_limit, priority, submit_time, held, begin_time, dependency, CASE WHEN dependency LIKE '%singleton%' THEN name ELSE '' END, CASE WHEN dependency LIKE '%singleton%' THEN user_name ELSE '' END, EXISTS(SELECT 1 FROM client_suspensions s WHERE s.job_id=jobs.id), partition, nice, submit_seq, saved_priority, requested_shards";
const DEPENDENCY_QUERY: &str = "SELECT state,start_time FROM jobs WHERE (id=?1 OR array_job_id=?1) AND (?2 IS NULL OR array_task_id=?2)";
#[cfg(test)]
thread_local! {static ROWS:std::cell::Cell<usize>=const {std::cell::Cell::new(0)};}
fn map_pending(
    config: &crate::app::config::AppConfig,
    now: i64,
    r: &rusqlite::Row<'_>,
) -> rusqlite::Result<PlanningRow> {
    #[cfg(test)]
    ROWS.with(|rows| rows.set(rows.get() + 1));
    Ok(PlanningRow {
        id: r.get(0)?,
        requested_cpus: r.get(1)?,
        requested_tasks: r.get(2)?,
        requested_memory_mb: r.get(3)?,
        requested_gpus: r.get(4)?,
        requested_shards: r.get(21)?,
        time_limit_secs: r.get(5)?,
        exclusive: r.get(6)?,
        array_job_id: r.get(7)?,
        array_task_limit: r.get(8)?,
        priority: super::row::priority(r, config, now)?,
        submit_time: r.get(10)?,
        held: r.get(11)?,
        begin_time: r.get(12)?,
        dependency: r.get(13)?,
        name: r.get(14)?,
        user_name: r.get(15)?,
        client_suspended: r.get(16)?,
        partition: r.get(17)?,
    })
}
impl ReadView<'_> {
    #[cfg(test)]
    pub(crate) fn take_planning_reads(&self) -> usize {
        ROWS.with(|r| r.replace(0))
    }
    pub(crate) fn next_pending_jobs(&self) -> Result<Vec<PlanningRow>> {
        let mut statement=self.conn.prepare(&format!("SELECT {PENDING_COLUMNS} FROM jobs WHERE state='PENDING' AND parent_job_id IS NULL ORDER BY id"))?;
        let now = crate::util::time::now_ts();
        let rows = statement.query_map([], |r| map_pending(self.config(), now, r))?;
        Ok(super::support::order_pending_jobs(
            rows.collect::<std::result::Result<_, _>>()?,
        ))
    }
    pub(crate) fn fitting_pending(
        &self,
        free: crate::runtime::backfill::Resources,
        now: i64,
    ) -> Result<bool> {
        Ok(self.conn.query_row("SELECT EXISTS(SELECT 1 FROM jobs WHERE state='PENDING' AND parent_job_id IS NULL AND ROUND(requested_cpus*1000)*requested_tasks<=?1 AND requested_memory_mb<=?2 AND requested_gpus<=?3 AND held=0 AND (begin_time IS NULL OR begin_time<=?4))",rusqlite::params![free[0],free[1],free[2],now],|r|r.get(0))?)
    }
    pub(crate) fn has_pending(&self) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE state='PENDING' AND parent_job_id IS NULL)",
            [],
            |r| r.get(0),
        )?)
    }
    pub(crate) fn next_begin(&self, now: i64) -> Result<Option<(i64, i64)>> {
        Ok(self.conn.query_row("SELECT id,begin_time FROM jobs WHERE state='PENDING' AND parent_job_id IS NULL AND held=0 AND begin_time>?1 ORDER BY begin_time,id LIMIT 1",[now],|r|Ok((r.get(0)?,r.get(1)?))).optional()?)
    }

    pub(crate) fn reserved_jobs(&self) -> Result<Vec<crate::runtime::backfill::ActiveReservation>> {
        let mut statement=self.conn.prepare("SELECT id,COALESCE(allocated_cpus,requested_cpus*requested_tasks),requested_memory_mb,COALESCE(allocated_gpus,requested_gpus),start_time,time_limit_secs,exclusive,array_job_id,requested_shards,assigned_gpus FROM jobs WHERE reserved=1 AND parent_job_id IS NULL ORDER BY id")?;
        let rows = statement.query_map([], |r| {
            let start: Option<i64> = r.get(4)?;
            let duration: Option<i64> = r.get(5)?;
            let gpus: u64 = r.get(3)?;
            Ok(crate::runtime::backfill::ActiveReservation {
                id: r.get(0)?,
                declared: [r.get::<_, Cpu>(1)?.0, r.get(2)?, gpus],
                // An exclusive job takes whole GPUs even if it asked for shards.
                shards: if gpus == 0 { r.get(8)? } else { 0 },
                gpu_ids: super::row::gpu_ids(r, 9)?,
                end: start.zip(duration).map(|(s, d)| s.saturating_add(d)),
                exclusive: r.get(6)?,
                array_job_id: r.get(7)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    pub(crate) fn dependency_rows(&self, reference: &str) -> Result<Vec<DependencyRow>> {
        let (base, index) = reference
            .split_once('_')
            .map_or((reference, None), |(base, index)| (base, Some(index)));
        let id: i64 = base
            .parse()
            .ok()
            .filter(|id| *id > 0)
            .ok_or_else(|| format!("invalid dependency job ID: {reference}"))?;
        let index: Option<i32> = index
            .map(|index| {
                index
                    .parse()
                    .ok()
                    .filter(|i| *i >= 0)
                    .ok_or_else(|| format!("invalid dependency array index: {reference}"))
            })
            .transpose()?;
        let mut stmt = self.conn.prepare_cached(DEPENDENCY_QUERY)?;
        let rows = stmt.query_map(rusqlite::params![id, index], |row| {
            Ok((row.get::<_, String>(0)?, row.get(1)?))
        })?;
        rows.map(|row| {
            let (state, start_time) = row?;
            Ok(DependencyRow {
                state: state
                    .parse()
                    .map_err(crate::app::error::MslotdError::from)?,
                start_time,
            })
        })
        .collect()
    }
}

pub(crate) struct DependencyRow {
    pub state: JobState,
    pub start_time: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;

    #[test]
    fn planning_and_dependencies_do_not_parse_execution_environment() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(super::super::MIGRATION_SQL).unwrap();
        let mut config = crate::app::config::AppConfig::load().unwrap();
        config.total_cpus = 2;
        config.total_memory_mb = 256;
        config.total_gpus = 1;
        let store = Store { conn, config };
        store.conn.execute("INSERT INTO jobs(id,name,state,command,cwd,requested_cpus,requested_memory_mb,requested_gpus,submit_time,time_limit_secs,export_env) VALUES(1,'job','PENDING','true','/tmp',2,256,1,0,10,'invalid json')", []).unwrap();
        store
            .conn
            .execute(
                "UPDATE jobs SET partition=?1",
                [store.config.default_partition()],
            )
            .unwrap();
        let pending = store.view().next_pending_jobs().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, 1);
        assert_eq!(pending[0].requested_cpus, crate::model::cpu::Cpu::whole(2));
        assert_eq!(pending[0].requested_memory_mb, 256);
        assert_eq!(pending[0].requested_gpus, 1);
        assert_eq!(
            store.view().dependency_rows("1").unwrap()[0].state,
            JobState::Pending
        );
        let changes = store.conn.total_changes();
        let snapshot = crate::runtime::query::planning_snapshot(&store.view()).unwrap();
        assert_eq!(
            snapshot.decisions,
            vec![(1, crate::runtime::backfill::Decision::Start)]
        );
        let listed = store.view().list_jobs(None, None, None, None).unwrap();
        assert_eq!(listed.len(), 1);
        assert!(listed[0].export_env.is_empty());
        assert_eq!(store.conn.total_changes(), changes);
        assert!(store.get_job(1).is_err());
        store
            .conn
            .execute(
                "UPDATE jobs SET reserved=1, state='RUNNING', start_time=0 WHERE id=1",
                [],
            )
            .unwrap();
        let active = store.view().reserved_jobs().unwrap();
        let plan = crate::runtime::backfill::plan(store.config.capacity(), 0, &active, &pending, 1);
        assert_eq!(
            plan.decisions,
            vec![(1, crate::runtime::backfill::Decision::Resources)]
        );
        assert_eq!(
            plan.reservation,
            Some((1, crate::runtime::backfill::StartTime::At(10)))
        );
    }
    #[test]
    fn queries_do_not_read_unrelated_history() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(super::super::MIGRATION_SQL).unwrap();
        let config = crate::app::config::AppConfig::load().unwrap();
        let store = Store { conn, config };
        // Reading a history row fails because its open mode is invalid.
        store.conn.execute_batch("INSERT INTO jobs(id,parent_job_id,array_job_id,array_task_id,name,state,command,cwd,requested_cpus,requested_memory_mb,submit_time,end_time,open_mode) VALUES
            (1,NULL,NULL,NULL,'old','COMPLETED','true','/tmp',1,1,0,10,'broken'),
            (2,NULL,2,0,'array','RUNNING','true','/tmp',1,1,20,NULL,'append'),
            (3,NULL,2,1,'array','COMPLETED','true','/tmp',1,1,20,30,'append'),
            (4,2,NULL,NULL,'step','COMPLETED','true','/tmp',1,1,20,30,'append')").unwrap();
        let view = store.view();
        let ids = |jobs: Vec<crate::model::job::JobRecord>| {
            jobs.iter().map(|job| job.id).collect::<Vec<_>>()
        };
        let list = |states, wanted| ids(view.list_jobs(states, wanted, None, None).unwrap());
        assert_eq!(list(Some(&[JobState::Running]), None), [2]);
        assert_eq!(list(None, Some(&[2, 3, 4])), [3, 2]);
        assert_eq!(list(None, None), [2]);
        store
            .conn
            .execute(
                "UPDATE jobs SET end_time=?1 WHERE id=3",
                [crate::util::time::now_ts()],
            )
            .unwrap();
        assert_eq!(list(None, None), [3, 2]);
        store
            .conn
            .execute("UPDATE jobs SET end_time=30 WHERE id=3", [])
            .unwrap();
        let account = |wanted, start| {
            ids(view
                .list_accounting_jobs(None, wanted, None, None, start, None)
                .unwrap())
        };
        assert_eq!(account(None, Some(20)), [4, 3, 2]);
        assert_eq!(account(Some(&[2]), None), [4, 2]);
        assert_eq!(view.resolve_job(2, None).unwrap(), (vec![2, 3], true));
        assert_eq!(view.resolve_job(2, Some(1)).unwrap(), (vec![3], false));
        assert_eq!(view.resolve_job(1, None).unwrap(), (vec![1], false));
        assert_eq!(view.resolve_job(9, None).unwrap(), (vec![], false));
        assert_eq!(view.dependency_rows("2").unwrap().len(), 2);
        assert_eq!(view.dependency_rows("2_1").unwrap().len(), 1);
        use super::super::listing::{self, select_query};
        for query in [
            DEPENDENCY_QUERY.to_string(),
            select_query(listing::QUEUED_IDS),
            select_query(listing::QUEUED_SINCE),
            select_query(listing::ACCOUNTING_IDS),
            select_query(listing::ACCOUNTING_SINCE),
        ] {
            let mut statement = store
                .conn
                .prepare(&format!("EXPLAIN QUERY PLAN {query}"))
                .unwrap();
            let count = statement.parameter_count();
            let plan = statement
                .query_map(rusqlite::params_from_iter(vec!["1"; count]), |row| {
                    row.get::<_, String>(3)
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert!(
                !plan.iter().any(|step| step.starts_with("SCAN jobs")),
                "{query}: {plan:?}"
            );
        }
    }
    #[test]
    fn thousand_blocked_pending_queries_leave_store_unchanged() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(super::super::MIGRATION_SQL).unwrap();
        let mut config = crate::app::config::AppConfig::load().unwrap();
        config.total_cpus = 1;
        config.total_memory_mb = 256;
        config.total_gpus = 0;
        let store = Store { conn, config };
        store.conn.execute("INSERT INTO jobs(id,name,state,command,cwd,requested_cpus,requested_memory_mb,requested_gpus,submit_time,time_limit_secs,start_time,reserved,export_env) VALUES(1,'running','RUNNING','true','/tmp',1,256,0,0,3600,?1,1,'invalid json')", [crate::util::time::now_ts()]).unwrap();
        store.conn.execute_batch("WITH RECURSIVE ids(id) AS (VALUES(2) UNION ALL SELECT id+1 FROM ids WHERE id<1001) INSERT INTO jobs(id,name,state,command,cwd,requested_cpus,requested_memory_mb,requested_gpus,submit_time,time_limit_secs,export_env) SELECT id,'pending','PENDING','true','/tmp',1,256,0,0,3600,'invalid json' FROM ids").unwrap();
        store
            .conn
            .execute(
                "UPDATE jobs SET partition=?1",
                [store.config.default_partition()],
            )
            .unwrap();
        let changes = store.conn.total_changes();
        let mut deadlines = crate::runtime::deadlines::DeadlineBook::default();
        assert_eq!(deadlines.take_schedule(), None);
        assert_eq!(
            crate::runtime::deadlines::next_wake(&deadlines),
            crate::runtime::deadlines::NextWake::default()
        );
        let service = crate::runtime::query::QueryService::new(store.view());
        for request in [
            crate::proto::ipc::Request::ListJobs {
                estimate_start: false,
                states: None,
                ids: None,
                user_name: None,
                partitions: None,
            },
            crate::proto::ipc::Request::ListJobs {
                estimate_start: true,
                states: None,
                ids: None,
                user_name: None,
                partitions: None,
            },
            crate::proto::ipc::Request::ListAccountingJobs {
                states: None,
                ids: None,
                user_name: None,
                partitions: None,
                start_time: None,
                end_time: None,
            },
            crate::proto::ipc::Request::GetJob { job_id: 2 },
            crate::proto::ipc::Request::NodeInfo,
        ] {
            assert!(service.handle(&request).unwrap().is_some());
            assert_eq!(store.conn.total_changes(), changes);
            assert_eq!(deadlines.take_schedule(), None);
        }

        for _ in 0..5 {
            let start = std::time::Instant::now();
            let snapshot = crate::runtime::query::planning_snapshot(&store.view()).unwrap();
            let elapsed = start.elapsed();
            assert_eq!(snapshot.decisions.len(), 1000);
            assert!(
                snapshot
                    .decisions
                    .iter()
                    .all(|(_, d)| *d == crate::runtime::backfill::Decision::Resources)
            );
            assert_eq!(snapshot.reservation.map(|(id, _)| id), Some(2));
            assert_eq!(store.conn.total_changes(), changes);
            eprintln!("planning rows=1000 elapsed_ns={}", elapsed.as_nanos());
        }
    }
}
