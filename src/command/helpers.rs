use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::model::display::{
    display_job_id, format_exit_status, format_job_alloc_tres, format_job_req_tres,
};
use crate::model::job::{JobRecord, JobState, PartitionInfo};
use crate::proto::ipc::{Request, Response, send_request};
use crate::util::time::format_timestamp;

pub(crate) fn parse_states(values: Vec<String>) -> Result<Vec<JobState>> {
    values
        .into_iter()
        .map(|value| parse_state(&value))
        .collect()
}

pub(crate) fn validate_constraint(config: &AppConfig, value: &str, partition: &str) -> Result<()> {
    if value.split('&').any(|term| {
        term.is_empty()
            || !term
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    }) {
        return Err("only simple feature names joined by '&' are supported in --constraint".into());
    }
    if config.matches_constraint(value, partition) {
        Ok(())
    } else {
        Err(MslotdError::from(format!(
            "constraint {value:?} does not match local features for partition {partition}"
        )))
    }
}

pub(crate) fn filter_partitions(
    partitions: Vec<PartitionInfo>,
    filters: Option<&[String]>,
) -> Vec<PartitionInfo> {
    partitions
        .into_iter()
        .filter(|partition| {
            filters
                .map(|filters| filters.iter().any(|filter| filter == &partition.name))
                .unwrap_or(true)
        })
        .collect()
}

pub(crate) fn sort_squeue_jobs(
    mut jobs: Vec<JobRecord>,
    sort: Option<&str>,
) -> Result<Vec<JobRecord>> {
    let sort = sort.unwrap_or("P,t,-p");
    let keys = sort
        .split(',')
        .map(|key| {
            let descending = key.starts_with('-');
            let code = key.trim_start_matches(['+', '-']);
            if !["i", "P", "u", "t", "M", "p"].contains(&code) {
                return Err(MslotdError::from(format!(
                    "unsupported squeue sort field: {key}"
                )));
            }
            Ok((code, descending))
        })
        .collect::<Result<Vec<_>>>()?;
    jobs.sort_by(|a, b| {
        for &(key, descending) in &keys {
            let order = match key {
                "i" => a.id.cmp(&b.id),
                "P" => a.partition.cmp(&b.partition),
                "p" => a.priority.cmp(&b.priority),
                "u" => a.user_name.cmp(&b.user_name),
                "t" => a.state.as_str().cmp(b.state.as_str()),
                "M" => crate::format::elapsed_seconds(a).cmp(&crate::format::elapsed_seconds(b)),
                _ => unreachable!(),
            };
            let order = if descending { order.reverse() } else { order };
            if !order.is_eq() {
                return order;
            }
        }
        a.id.cmp(&b.id)
    });
    Ok(jobs)
}

pub(crate) fn load_job(config: &AppConfig, job_id: i64) -> Result<JobRecord> {
    match send_request(config, &Request::GetJob { job_id })? {
        Response::Job { job } => (*job).ok_or_else(|| MslotdError::JobNotFound(job_id.to_string())),
        Response::Error { message } => Err(MslotdError::from(message)),
        other => Err(MslotdError::from(format!(
            "unexpected response while loading job {job_id}: {other:?}"
        ))),
    }
}

pub(crate) fn format_optional_timestamp(value: Option<i64>) -> String {
    value
        .map(format_timestamp)
        .unwrap_or_else(|| "Unknown".to_string())
}

pub(crate) fn print_scontrol_job(config: &AppConfig, job: &JobRecord, steps: &[JobRecord]) {
    let dependency = job.dependency.as_deref().unwrap_or("(null)");
    let reason = job
        .state_reason
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("None");
    let stdout = if job.stdout_path.is_empty() {
        "(null)"
    } else {
        &job.stdout_path
    };
    let stderr = if job.stderr_path.is_empty() {
        "(null)"
    } else {
        &job.stderr_path
    };
    let node_list = if matches!(job.state, JobState::Pending) {
        "(null)".to_string()
    } else {
        config.hostname.clone()
    };
    let time_limit = job
        .time_limit_secs
        .map(|value| crate::util::time::format_duration_secs(value as i64))
        .unwrap_or_else(|| "UNLIMITED".to_string());
    let array = match (job.array_job_id, job.array_task_id) {
        (Some(array_job_id), Some(array_task_id)) => format!("{array_job_id}_{array_task_id}"),
        _ => "(null)".to_string(),
    };
    let req_tres = format_job_req_tres(job);
    let alloc_tres = format_job_alloc_tres(config, job);
    let req_gres = if job.requested_gpus > 0 {
        format!("gpu:{}", job.requested_gpus)
    } else if job.requested_shards > 0 {
        format!("shard:{}", job.requested_shards)
    } else {
        "(null)".to_string()
    };
    println!(
        "JobId={} JobName={} UserId={}({}) Partition={} JobState={} Reason={} Priority={} Nice={}",
        display_job_id(job),
        job.name,
        job.user_name,
        unsafe { nix::libc::geteuid() },
        job.partition,
        job.state.as_str(),
        reason,
        job.priority,
        job.nice
    );
    println!(
        "   NumTasks={} CPUs/Task={} ReqMem={}MB ReqGRES={} TimeLimit={} BeginTime={} Dependency={} Exclusive={}",
        job.requested_tasks,
        job.requested_cpus,
        job.requested_memory_mb,
        req_gres,
        time_limit,
        format_optional_timestamp(job.begin_time),
        dependency,
        if job.exclusive { "Yes" } else { "No" }
    );
    println!(
        "   SubmitTime={} StartTime={} EndTime={} ExitCode={} ArrayTask={} BatchFlag={}",
        format_timestamp(job.submit_time),
        format_optional_timestamp(job.start_time),
        format_optional_timestamp(job.end_time),
        format_exit_status(job),
        array,
        if job.allocation_only { 0 } else { 1 }
    );
    println!(
        "   WorkDir={} Command={} StdOut={} StdErr={} NodeList={}",
        job.cwd, job.command, stdout, stderr, node_list
    );
    println!(
        "   ReqTRES={} AllocTRES={} MaxRSS={}",
        req_tres,
        alloc_tres,
        job.max_rss_kb
            .map(|value| format!("{value}K"))
            .unwrap_or_else(|| "(null)".to_string())
    );
    if !steps.is_empty() {
        let summary = steps
            .iter()
            .map(|step| {
                format!(
                    "{}:{}:{}",
                    step.step_id.unwrap_or(0),
                    step.state.as_str(),
                    step.command
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        println!("   Steps={summary}");
    }
}

fn parse_state(value: &str) -> Result<JobState> {
    let normalized = value.trim().to_ascii_uppercase();
    match normalized.as_str() {
        "PD" | "PENDING" => Ok(JobState::Pending),
        "R" | "RUNNING" => Ok(JobState::Running),
        "CF" | "CONFIGURING" => Ok(JobState::Configuring),
        "CG" | "COMPLETING" => Ok(JobState::Completing),
        "CD" | "COMPLETED" => Ok(JobState::Completed),
        "F" | "FAILED" => Ok(JobState::Failed),
        "CA" | "CANCELLED" => Ok(JobState::Cancelled),
        "NF" | "NODE_FAIL" => Ok(JobState::NodeFail),
        _ => Err(MslotdError::from(format!("unknown state: {value}"))),
    }
}

pub(crate) fn user_filter(user: Option<String>) -> Result<Option<String>> {
    user.map(|user| {
        if user.contains(',') || user.is_empty() {
            return Err("only one user name is supported".into());
        }
        if user.bytes().all(|c| c.is_ascii_digit()) {
            if user.parse::<u32>().ok() == Some(unsafe { nix::libc::geteuid() }) {
                return Ok(crate::util::env::current_user_name());
            }
            return Err("numeric user filters other than the current UID are unsupported".into());
        }
        Ok(user)
    })
    .transpose()
}
