use crate::model::cpu::Cpu;
use std::path::Path;

use crate::app::error::{MslotdError, Result};
use crate::model::job::{JobRecord, JobState};

pub(crate) fn default_name(script_name: &str) -> String {
    Path::new(script_name)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("batch-job")
        .to_string()
}

pub(crate) fn parse_export_env_json(value: &str) -> Result<Vec<(String, String)>> {
    if value.trim().is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str(value).map_err(Into::into)
}

pub(crate) fn order_pending_jobs(
    mut jobs: Vec<crate::runtime::backfill::PlanningRow>,
) -> Vec<crate::runtime::backfill::PlanningRow> {
    use std::cmp::Reverse;
    use std::collections::BTreeMap;

    // Within each priority, take one element per array before its next element.
    jobs.sort_by_key(|job| (job.submit_time, job.id));
    let mut counts = BTreeMap::new();
    let mut rounds = BTreeMap::new();
    for job in jobs {
        let group = (job.priority, job.array_job_id.unwrap_or(job.id));
        let round = counts.entry(group).or_insert(0usize);
        rounds
            .entry((Reverse(job.priority), *round))
            .or_insert_with(Vec::new)
            .push(job);
        *round += 1;
    }
    rounds.into_values().flatten().collect()
}

pub(crate) fn script_command(script_name: &str) -> String {
    format!("bash {script_name}")
}

pub(crate) fn path_string(path: &Path) -> String {
    path.to_string_lossy().to_string()
}

pub(crate) fn require_parent_dir(path: &Path, option: &str) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.is_dir()
    {
        return Err(format!(
            "{option}: output directory does not exist: {}",
            parent.display()
        )
        .into());
    }
    Ok(())
}

pub(crate) fn join_gpu_ids(ids: &[u32]) -> String {
    ids.iter().map(u32::to_string).collect::<Vec<_>>().join(",")
}

pub(crate) fn parse_gpu_ids(value: &str) -> Result<Vec<u32>> {
    if value.trim().is_empty() {
        return Ok(Vec::new());
    }

    value
        .split(',')
        .map(|part| {
            part.trim()
                .parse::<u32>()
                .map_err(|_| MslotdError::from(format!("invalid GPU id list: {value}")))
        })
        .collect()
}

pub(crate) fn filter_jobs(
    jobs: Vec<JobRecord>,
    states: Option<&[JobState]>,
    ids: Option<&[i64]>,
    user_name: Option<&str>,
    partitions: Option<&[String]>,
    start_time: Option<i64>,
    end_time: Option<i64>,
) -> Vec<JobRecord> {
    jobs.into_iter()
        .filter(|job| {
            let state_ok = states
                .map(|states| states.contains(&job.state))
                .unwrap_or(true);
            let id_ok = ids.map(|ids| ids.contains(&job.id)).unwrap_or(true);
            let user_ok = user_name.map(|name| job.user_name == name).unwrap_or(true);
            let partition_ok = partitions
                .map(|partitions| {
                    partitions
                        .iter()
                        .any(|partition| partition == &job.partition)
                })
                .unwrap_or(true);
            let start_ok = start_time
                .map(|start| job.end_time.is_none_or(|end| end >= start))
                .unwrap_or(true);
            let end_ok = end_time.map(|end| job.submit_time <= end).unwrap_or(true);
            state_ok && id_ok && user_ok && partition_ok && start_ok && end_ok
        })
        .collect()
}

pub(crate) fn partition_state(allocated_cpus: Cpu, total_cpus: u32) -> String {
    if allocated_cpus.0 == 0 {
        "idle"
    } else if allocated_cpus.0 >= Cpu::whole(total_cpus).0 {
        "alloc"
    } else {
        "mix"
    }
    .into()
}

pub(crate) fn partition_gres_used(
    is_gpu_partition: bool,
    gpu_model: &str,
    shards_per_gpu: u32,
    ids: &[u32],
    used_shards: &[u32],
) -> String {
    if !is_gpu_partition {
        return "N/A".to_string();
    }

    let idx = if ids.is_empty() {
        "IDX:N/A".to_string()
    } else {
        format!(
            "IDX:{}",
            ids.iter().map(u32::to_string).collect::<Vec<_>>().join(",")
        )
    };

    let mut used = if gpu_model.is_empty() {
        format!("gpu:{}({idx})", ids.len())
    } else {
        format!("gpu:{gpu_model}:{}({idx})", ids.len())
    };
    if shards_per_gpu > 0 {
        let each = used_shards
            .iter()
            .map(|used| format!("{used}/{shards_per_gpu}"))
            .collect::<Vec<_>>();
        used += &format!(
            ",shard:{}({})",
            used_shards.iter().sum::<u32>(),
            each.join(",")
        );
    }
    used
}
