use crate::app::config::AppConfig;
use crate::model::cpu::Cpu;
use crate::model::display::display_job_id;
use crate::model::job::{JobRecord, JobState};
use crate::util::time::now_ts;

use super::table::{TableColumn, print_table};

#[derive(Debug, Clone, Copy)]
pub enum SqueueField {
    JobId,
    Partition,
    Name,
    User,
    StateCompact,
    State,
    Time,
    TimeLimit,
    NumTasks,
    NumNodes,
    ReqCpus,
    ReqMem,
    StartTime,
    NodeListReason,
    NodeList,
    Reason,
}

impl SqueueField {
    pub fn header(self) -> &'static str {
        match self {
            Self::JobId => "JOBID",
            Self::Partition => "PARTITION",
            Self::Name => "NAME",
            Self::User => "USER",
            Self::StateCompact => "ST",
            Self::State => "STATE",
            Self::Time => "TIME",
            Self::TimeLimit => "TIME_LIMIT",
            Self::NumTasks => "NTASKS",
            Self::NumNodes => "NODES",
            Self::ReqCpus => "CPUS",
            Self::ReqMem => "REQ_MEM",
            Self::StartTime => "START_TIME",
            Self::NodeListReason => "NODELIST(REASON)",
            Self::NodeList => "NODELIST",
            Self::Reason => "REASON",
        }
    }

    pub fn width(self) -> usize {
        match self {
            Self::JobId => 18,
            Self::Partition => 9,
            Self::Name => 10,
            Self::User => 12,
            Self::StateCompact => 2,
            Self::State => 10,
            Self::Time => 11,
            Self::TimeLimit => 11,
            Self::NumTasks | Self::NumNodes => 6,
            Self::ReqCpus => 6,
            Self::ReqMem => 8,
            Self::StartTime => 19,
            Self::NodeListReason | Self::NodeList | Self::Reason => 16,
        }
    }

    pub fn right_align(self) -> bool {
        matches!(
            self,
            Self::JobId
                | Self::Time
                | Self::TimeLimit
                | Self::NumTasks
                | Self::ReqCpus
                | Self::ReqMem
                | Self::StartTime
        )
    }

    pub fn render(self, config: &AppConfig, job: &JobRecord) -> String {
        match self {
            Self::JobId => display_job_id(job),
            Self::Partition => job.partition.clone(),
            Self::Name => job.name.clone(),
            Self::User => job.user_name.clone(),
            Self::StateCompact => job.state.short_code().to_string(),
            Self::State => job.state.as_str().to_string(),
            Self::Time => format_elapsed(job),
            Self::TimeLimit => job
                .time_limit_secs
                .map(|value| format_duration(value as i64))
                .unwrap_or_else(|| "UNLIMITED".to_string()),
            Self::NumTasks => job.requested_tasks.to_string(),
            Self::NumNodes => "1".into(),
            Self::ReqCpus => if job.state == JobState::Pending {
                job.requested_cpus.for_tasks(job.requested_tasks)
            } else {
                Cpu(job.allocation(config)[0])
            }
            .to_string(),
            Self::ReqMem => format!("{}M", job.requested_memory_mb),
            Self::StartTime => (if job.state == JobState::Running {
                job.start_time
            } else {
                job.estimated_start_time
            })
            .map(crate::util::time::format_timestamp)
            .unwrap_or_else(|| "N/A".into()),
            Self::NodeList => {
                if job.start_time.is_some() {
                    config.hostname.clone()
                } else {
                    String::new()
                }
            }
            Self::Reason => job.state_reason.clone().unwrap_or_else(|| "None".into()),
            Self::NodeListReason => squeue_nodelist_reason(config, job),
        }
    }
}

pub fn print_squeue_jobs(
    config: &AppConfig,
    jobs: &[JobRecord],
    fields: &[SqueueField],
    noheader: bool,
    array_mode: bool,
    format: Option<&str>,
    named: bool,
) {
    let mut rows: Vec<Vec<String>> = Vec::new();
    let mut groups: Vec<(i64, String, Vec<i32>, usize)> = Vec::new();
    for job in jobs {
        let values = fields
            .iter()
            .map(|field| field.render(config, job))
            .collect::<Vec<_>>();
        if !array_mode
            && job.state == JobState::Pending
            && let (Some(array), Some(task)) = (job.array_job_id, job.array_task_id)
        {
            let key = format!(
                "{:?}|{:?}",
                job.state_reason,
                fields
                    .iter()
                    .zip(&values)
                    .filter(|(field, _)| !matches!(field, SqueueField::JobId))
                    .map(|(_, value)| value)
                    .collect::<Vec<_>>()
            );
            let group = if let Some(group) = groups.iter_mut().find(|g| g.0 == array && g.1 == key)
            {
                group
            } else {
                groups.push((array, key, Vec::new(), rows.len()));
                groups.last_mut().unwrap()
            };
            group.2.push(task);
            if group.2.len() > 1 {
                continue;
            }
        }
        rows.push(values);
    }
    for (array, _, mut tasks, index) in groups {
        if tasks.len() < 2 {
            continue;
        }
        tasks.sort_unstable();
        let ranges = tasks
            .chunk_by(|a, b| b - a == 1)
            .map(|run| match run {
                [first, .., last] => format!("{first}-{last}"),
                _ => run[0].to_string(),
            })
            .collect::<Vec<_>>()
            .join(",");
        let id = format!("{array}_[{ranges}]");
        for (column, field) in fields.iter().enumerate() {
            if matches!(field, SqueueField::JobId) {
                rows[index][column] = id.clone();
            }
        }
    }
    if let Some(format) = format {
        super::print_percent(
            format,
            fields.iter().map(|f| f.header().to_string()).collect(),
            rows,
            noheader,
        );
    } else if named {
        super::print_named(
            fields.iter().map(|field| field.header().into()).collect(),
            rows,
            noheader,
            false,
        );
    } else {
        if let Some(column) = fields.iter().position(|f| matches!(f, SqueueField::JobId)) {
            for row in &mut rows {
                row[column].truncate(SqueueField::JobId.width());
            }
        }
        print_table(
            fields.iter().map(|field| TableColumn {
                header: field.header().to_string(),
                width: field.width(),
                right_align: field.right_align(),
            }),
            rows,
            noheader,
        );
    }
}

pub fn parse_squeue_fields(
    value: Option<&str>,
    long: bool,
) -> std::result::Result<Vec<SqueueField>, String> {
    match value {
        None if long => Ok(vec![
            SqueueField::JobId,
            SqueueField::Partition,
            SqueueField::Name,
            SqueueField::User,
            SqueueField::State,
            SqueueField::Time,
            SqueueField::TimeLimit,
            SqueueField::NumNodes,
            SqueueField::NodeListReason,
        ]),
        None => Ok(vec![
            SqueueField::JobId,
            SqueueField::Partition,
            SqueueField::Name,
            SqueueField::User,
            SqueueField::StateCompact,
            SqueueField::Time,
            SqueueField::NumNodes,
            SqueueField::NodeListReason,
        ]),
        Some(spec) if spec.contains('%') => parse_percent_squeue_fields(spec),
        Some(spec) => spec
            .split(',')
            .map(|field| match field.trim().to_ascii_lowercase().as_str() {
                "jobid" => Ok(SqueueField::JobId),
                "partition" => Ok(SqueueField::Partition),
                "name" => Ok(SqueueField::Name),
                "username" => Ok(SqueueField::User),
                "statecompact" => Ok(SqueueField::StateCompact),
                "timeused" => Ok(SqueueField::Time),
                "timelimit" => Ok(SqueueField::TimeLimit),
                "numtasks" => Ok(SqueueField::NumTasks),
                "numcpus" => Ok(SqueueField::ReqCpus),
                "minmemory" => Ok(SqueueField::ReqMem),

                "starttime" => Ok(SqueueField::StartTime),
                "state" => Ok(SqueueField::State),
                "numnodes" => Ok(SqueueField::NumNodes),
                "reason" => Ok(SqueueField::Reason),
                "nodelist" => Ok(SqueueField::NodeList),
                other => Err(format!("unsupported squeue field: {other}")),
            })
            .collect(),
    }
}

fn parse_percent_squeue_fields(spec: &str) -> std::result::Result<Vec<SqueueField>, String> {
    super::parse_percent_tokens(spec)?
        .into_iter()
        .map(|code| match code {
            'i' => Ok(SqueueField::JobId),
            'P' => Ok(SqueueField::Partition),
            'j' => Ok(SqueueField::Name),
            'u' => Ok(SqueueField::User),
            't' => Ok(SqueueField::StateCompact),
            'T' => Ok(SqueueField::State),
            'C' => Ok(SqueueField::ReqCpus),
            'l' => Ok(SqueueField::TimeLimit),
            'D' => Ok(SqueueField::NumNodes),
            'm' => Ok(SqueueField::ReqMem),
            'r' => Ok(SqueueField::Reason),
            'M' => Ok(SqueueField::Time),
            'S' => Ok(SqueueField::StartTime),
            'R' => Ok(SqueueField::NodeListReason),
            'N' => Ok(SqueueField::NodeList),
            other => Err(format!("unsupported squeue format code: %{other}")),
        })
        .collect()
}

pub(crate) fn elapsed_seconds(job: &JobRecord) -> i64 {
    job.start_time
        .map(|start| job.end_time.unwrap_or_else(now_ts).saturating_sub(start))
        .unwrap_or(0)
        .max(0)
}

pub(crate) fn format_elapsed(job: &JobRecord) -> String {
    format_duration(elapsed_seconds(job))
}

fn format_duration(seconds: i64) -> String {
    let total = seconds.max(0) as u64;
    let days = total / 86_400;
    let rem = total % 86_400;
    let hours = rem / 3_600;
    let minutes = (rem % 3_600) / 60;
    let secs = rem % 60;

    if days > 0 {
        format!("{days}-{hours:02}:{minutes:02}:{secs:02}")
    } else if hours > 0 {
        format!("{hours}:{minutes:02}:{secs:02}")
    } else {
        format!("{minutes}:{secs:02}")
    }
}

fn squeue_nodelist_reason(config: &AppConfig, job: &JobRecord) -> String {
    match job.state {
        JobState::Pending => format_reason(job.state_reason.as_deref().unwrap_or("Resources")),
        JobState::Running => config.hostname.clone(),
        JobState::Configuring => format_reason(job.state_reason.as_deref().unwrap_or("Starting")),
        JobState::Completing => format_reason(job.state_reason.as_deref().unwrap_or("Completing")),
        JobState::Completed => config.hostname.clone(),
        JobState::Cancelled => format_reason(job.state_reason.as_deref().unwrap_or("Cancelled")),
        JobState::Failed | JobState::NodeFail => {
            format_reason(job.state_reason.as_deref().unwrap_or("Failed"))
        }
    }
}

fn format_reason(reason: &str) -> String {
    format!("({reason})")
}
