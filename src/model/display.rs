use crate::app::config::AppConfig;
use crate::model::cpu::Cpu;
use crate::model::job::{JobRecord, JobState};

pub(crate) fn display_job_id(job: &JobRecord) -> String {
    if let (Some(parent_job_id), Some(step_id)) = (job.parent_job_id, job.step_id) {
        return format!("{parent_job_id}.{step_id}");
    }
    match (job.array_job_id, job.array_task_id) {
        (Some(array_job_id), Some(array_task_id)) => format!("{array_job_id}_{array_task_id}"),
        _ => job.id.to_string(),
    }
}

pub(crate) fn format_exit_status(job: &JobRecord) -> String {
    if matches!(
        job.state_reason.as_deref(),
        Some("KeeperLost") | Some("KeeperLostOrphansUnconfirmed")
    ) {
        return "Unknown".to_string();
    }
    format!(
        "{}:{}",
        job.exit_code.unwrap_or(0),
        job.term_signal.unwrap_or(0)
    )
}

pub(crate) fn format_job_req_tres(job: &JobRecord) -> String {
    let mut values = vec![
        format!("cpu={}", job.requested_cpus.for_tasks(job.requested_tasks)),
        format!("mem={}M", job.requested_memory_mb),
    ];
    if job.requested_gpus > 0 {
        values.push(format!("gres/gpu={}", job.requested_gpus));
    }
    if job.requested_shards > 0 {
        values.push(format!("gres/shard={}", job.requested_shards));
    }
    values.join(",")
}

pub(crate) fn format_job_alloc_tres(config: &AppConfig, job: &JobRecord) -> String {
    if job.start_time.is_none() {
        return String::new();
    }
    let [cpus, memory, gpus] = job.allocation(config);
    let mut values = vec![format!("cpu={}", Cpu(cpus)), format!("mem={memory}M")];
    if job.state != JobState::Pending {
        values.push("node=1".to_string());
    }
    if gpus > 0 {
        values.push(format!("gres/gpu={gpus}"));
    } else if job.requested_shards > 0 {
        values.push(format!("gres/shard={}", job.requested_shards));
    }
    values.join(",")
}
