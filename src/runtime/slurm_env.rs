use crate::model::cpu::Cpu;
use std::collections::BTreeMap;

use crate::app::config::AppConfig;
use crate::model::job::JobRecord;

pub(crate) fn build(
    config: &AppConfig,
    job: &JobRecord,
    base: impl IntoIterator<Item = (String, String)>,
) -> BTreeMap<String, String> {
    let mut environment = base.into_iter().collect::<BTreeMap<_, _>>();
    // Callers set the assigned GPUs; steps inherit their job's value.
    if job.parent_job_id.is_none() {
        environment.insert("CUDA_VISIBLE_DEVICES".into(), String::new());
        environment.remove("SLURM_SHARDS_ON_NODE");
    }
    if job.requested_shards > 0 {
        environment.insert(
            "SLURM_SHARDS_ON_NODE".into(),
            job.requested_shards.to_string(),
        );
    }
    environment.insert(
        "SLURM_JOB_ID".into(),
        job.parent_job_id.unwrap_or(job.id).to_string(),
    );
    if job.parent_job_id.is_none() || !environment.contains_key("SLURM_JOB_NAME") {
        environment.insert("SLURM_JOB_NAME".into(), job.name.clone());
    }
    if job.requeue_count > 0 {
        environment.insert("SLURM_RESTART_COUNT".into(), job.requeue_count.to_string());
    } else {
        environment.remove("SLURM_RESTART_COUNT");
    }
    environment.insert("SLURM_JOB_PARTITION".into(), job.partition.clone());
    environment.insert("SLURM_JOB_NODELIST".into(), config.hostname.clone());
    environment
        .entry("SLURM_SUBMIT_DIR".to_string())
        .or_insert_with(|| {
            std::env::current_dir()
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_else(|_| job.cwd.clone())
        });
    environment.insert("SLURM_SUBMIT_HOST".into(), config.node_hostname.clone());
    environment.insert("SLURM_JOB_NUM_NODES".into(), "1".into());
    environment.insert("SLURM_NNODES".into(), "1".into());
    environment.insert(
        "SLURM_CPUS_ON_NODE".into(),
        Cpu(job.allocation(config)[0]).to_string(),
    );
    environment.insert(
        "SLURM_JOB_CPUS_PER_NODE".into(),
        Cpu(job.allocation(config)[0]).to_string(),
    );
    environment.insert(
        "SLURM_MEM_PER_NODE".into(),
        job.requested_memory_mb.to_string(),
    );
    for key in ["SLURM_NTASKS", "SLURM_CPUS_PER_TASK", "SLURM_GPUS"] {
        if job.parent_job_id.is_none() && !job.export_env.iter().any(|(name, _)| name == key) {
            environment.remove(key);
        }
    }
    if job.export_env.iter().any(|(key, _)| key == "SLURM_NTASKS") || job.parent_job_id.is_some() {
        environment.insert("SLURM_NTASKS".into(), job.requested_tasks.to_string());
    }
    if job
        .export_env
        .iter()
        .any(|(key, _)| key == "SLURM_CPUS_PER_TASK")
    {
        environment.insert("SLURM_CPUS_PER_TASK".into(), job.requested_cpus.to_string());
    }
    if job.export_env.iter().any(|(key, _)| key == "SLURM_GPUS") {
        environment.insert("SLURM_GPUS".into(), job.requested_gpus.to_string());
    }
    environment.insert("SLURM_CLUSTER_NAME".into(), "mslotd".into());
    environment.insert(
        "SLURM_JOBID".into(),
        job.parent_job_id.unwrap_or(job.id).to_string(),
    );
    environment.insert("SLURM_NODELIST".into(), config.hostname.clone());
    environment.insert(
        "SLURM_TASKS_PER_NODE".into(),
        job.requested_tasks.to_string(),
    );
    if let Some(array_job_id) = job.array_job_id {
        environment.insert("SLURM_ARRAY_JOB_ID".into(), array_job_id.to_string());
    }
    if let Some(array_task_id) = job.array_task_id {
        environment.insert("SLURM_ARRAY_TASK_ID".into(), array_task_id.to_string());
    }
    if let Some(step) = job.step_id {
        environment.insert("SLURM_STEP_ID".into(), step.to_string());
        environment.insert(
            "SLURM_STEP_NUM_TASKS".into(),
            job.requested_tasks.to_string(),
        );
    } else {
        environment.remove("SLURM_STEP_ID");
        environment.remove("SLURM_STEP_NUM_TASKS");
    }
    if let Some(count) = job.array_task_count {
        environment.insert("SLURM_ARRAY_TASK_COUNT".into(), count.to_string());
    }
    environment
}
