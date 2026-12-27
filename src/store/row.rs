use crate::app::error::MslotdError;
use crate::model::job::JobRecord;
use crate::store::support::{parse_export_env_json, parse_gpu_ids};

pub(crate) const JOB_SELECT_COLUMNS: &str = "id, parent_job_id, step_id, held, priority, name, user_name, state, partition, command, cwd, requested_cpus, requested_memory_mb,
                    requested_tasks, requested_gpus, allocation_only, dependency, array_job_id,
                    array_task_id, array_task_count, array_task_limit, max_rss_kb,
                    submit_time, start_time, end_time, pid, pgid, exit_code, state_reason, term_signal, time_limit_secs, begin_time, exclusive,
                    assigned_gpus, script_path, stdout_path, stderr_path, export_env, open_mode, [constraint], requeue, requeue_count, allocated_cpus, allocated_gpus, step_overlap, process_context, nice, submit_seq, saved_priority, requested_shards";

pub(super) fn priority(
    row: &rusqlite::Row<'_>,
    config: &crate::app::config::AppConfig,
    at: i64,
) -> rusqlite::Result<u32> {
    if let Some(saved) = row.get("saved_priority")? {
        return Ok(saved);
    }
    let submitted: i64 = row.get("submit_time")?;
    let begin: Option<i64> = row.get("begin_time")?;
    let cpus: crate::model::cpu::Cpu = row.get("requested_cpus")?;
    let requested = cpus.for_tasks(row.get("requested_tasks")?);
    Ok(config.priority.score(
        row.get("held")?,
        row.get("priority")?,
        row.get("nice")?,
        row.get("submit_seq")?,
        at.saturating_sub(submitted.max(begin.unwrap_or(submitted))),
        requested.0 as f64 / config.capacity()[0].max(1) as f64,
    ))
}

pub(crate) fn map_job(
    config: &crate::app::config::AppConfig,
) -> impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<JobRecord> + '_ {
    let now = crate::util::time::now_ts();
    move |row| read_job(row, config, now)
}

pub(super) fn gpu_ids(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<Vec<u32>> {
    parse_gpu_ids(&row.get::<_, String>(index)?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            index,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

fn read_job(
    row: &rusqlite::Row<'_>,
    config: &crate::app::config::AppConfig,
    now: i64,
) -> rusqlite::Result<JobRecord> {
    let state_text: String = row.get(7)?;
    let state = state_text.parse().map_err(|message: String| {
        rusqlite::Error::FromSqlConversionFailure(
            7,
            rusqlite::types::Type::Text,
            Box::new(MslotdError::from(message)),
        )
    })?;
    Ok(JobRecord {
        process_context: row
            .get::<_, Option<String>>(45)?
            .map(|text| {
                serde_json::from_str(&text).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        45,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })
            })
            .transpose()?,
        id: row.get(0)?,
        parent_job_id: row.get(1)?,
        step_id: row.get::<_, Option<i64>>(2)?.map(|value| value as u32),
        held: row.get::<_, bool>(3)?,
        priority: priority(row, config, now)?,
        nice: row.get(46)?,
        name: row.get(5)?,
        user_name: row.get(6)?,
        state,
        partition: row.get(8)?,
        command: row.get(9)?,
        cwd: row.get(10)?,
        requested_cpus: row.get(11)?,
        requested_memory_mb: row.get(12)?,
        requested_tasks: row.get(13)?,
        requested_gpus: row.get(14)?,
        requested_shards: row.get(49)?,
        allocation_only: row.get::<_, bool>(15)?,
        dependency: row.get(16)?,
        array_job_id: row.get(17)?,
        array_task_id: row.get(18)?,
        array_task_count: row.get::<_, Option<i64>>(19)?.map(|value| value as u32),
        array_task_limit: row.get::<_, Option<i64>>(20)?.map(|value| value as u32),
        max_rss_kb: row.get::<_, Option<i64>>(21)?.map(|value| value as u64),
        submit_time: row.get(22)?,
        start_time: row.get(23)?,
        estimated_start_time: None,
        end_time: row.get(24)?,
        pid: row.get(25)?,
        pgid: row.get(26)?,
        exit_code: row.get(27)?,
        state_reason: row
            .get::<_, String>(28)
            .ok()
            .filter(|value| !value.is_empty()),
        term_signal: row.get(29)?,
        time_limit_secs: row.get::<_, Option<i64>>(30)?.map(|value| value as u64),
        begin_time: row.get(31)?,
        exclusive: row.get::<_, bool>(32)?,
        assigned_gpu_ids: gpu_ids(row, 33)?,
        script_path: row.get(34)?,
        stdout_path: row.get(35)?,
        stderr_path: row.get(36)?,
        export_env: parse_export_env_json(&row.get::<_, String>(37)?).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                37,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
        open_mode: row
            .get::<_, String>(38)?
            .parse()
            .map_err(|message: String| {
                rusqlite::Error::FromSqlConversionFailure(
                    38,
                    rusqlite::types::Type::Text,
                    Box::new(MslotdError::from(message)),
                )
            })?,
        constraint: row.get(39)?,
        requeue: row.get::<_, bool>(40)?,
        requeue_count: row.get::<_, i64>(41)? as u32,
        allocated_cpus: row.get(42)?,
        allocated_gpus: row.get(43)?,
        step_overlap: row.get(44)?,
    })
}
