use crate::model::cpu::Cpu;
use serde::{Deserialize, Serialize};

pub(crate) fn validate_nice(nice: i32) -> Result<i32, &'static str> {
    if (0..=2_147_483_645).contains(&nice) {
        Ok(nice)
    } else {
        Err("Nice must be between 0 and 2147483645")
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum OpenMode {
    Append,
    Truncate,
}

impl OpenMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Truncate => "truncate",
        }
    }
}

impl std::str::FromStr for OpenMode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "append" => Ok(Self::Append),
            "truncate" => Ok(Self::Truncate),
            other => Err(format!("unsupported open mode: {other}")),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobState {
    Pending,
    Configuring,
    Running,
    Completing,
    Completed,
    Failed,
    Cancelled,
    NodeFail,
}

impl JobState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Configuring => "CONFIGURING",
            Self::Running => "RUNNING",
            Self::Completing => "COMPLETING",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
            Self::NodeFail => "NODE_FAIL",
        }
    }

    pub fn short_code(self) -> &'static str {
        match self {
            Self::Pending => "PD",
            Self::Configuring => "CF",
            Self::Running => "R",
            Self::Completing => "CG",
            Self::Completed => "CD",
            Self::Failed => "F",
            Self::Cancelled => "CA",
            Self::NodeFail => "NF",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::NodeFail
        )
    }
}

impl std::str::FromStr for JobState {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "PENDING" => Ok(Self::Pending),
            "CONFIGURING" => Ok(Self::Configuring),
            "RUNNING" => Ok(Self::Running),
            "COMPLETING" => Ok(Self::Completing),
            "COMPLETED" => Ok(Self::Completed),
            "FAILED" => Ok(Self::Failed),
            "CANCELLED" => Ok(Self::Cancelled),
            "NODE_FAIL" => Ok(Self::NodeFail),
            other => Err(format!("unknown job state: {other}")),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    #[serde(default)]
    pub(crate) process_context: Option<crate::model::process_context::ProcessContext>,
    pub id: i64,
    pub parent_job_id: Option<i64>,
    pub step_id: Option<u32>,
    pub held: bool,
    pub priority: u32,
    #[serde(default)]
    pub nice: i32,
    pub name: String,
    pub user_name: String,
    pub state: JobState,
    pub partition: String,
    pub command: String,
    pub cwd: String,
    pub requested_cpus: Cpu,
    pub requested_tasks: u32,
    pub requested_memory_mb: u64,
    pub requested_gpus: u32,
    #[serde(default)]
    pub requested_shards: u32,
    pub allocation_only: bool,
    pub dependency: Option<String>,
    pub array_job_id: Option<i64>,
    pub array_task_id: Option<i32>,
    pub array_task_count: Option<u32>,
    pub array_task_limit: Option<u32>,
    pub max_rss_kb: Option<u64>,
    pub submit_time: i64,
    pub start_time: Option<i64>,
    pub estimated_start_time: Option<i64>,
    pub end_time: Option<i64>,
    pub pid: Option<i32>,
    pub pgid: Option<i32>,
    pub exit_code: Option<i32>,
    pub state_reason: Option<String>,
    pub term_signal: Option<i32>,
    pub time_limit_secs: Option<u64>,
    pub begin_time: Option<i64>,
    pub exclusive: bool,
    pub assigned_gpu_ids: Vec<u32>,
    #[serde(default)]
    pub allocated_cpus: Option<Cpu>,
    #[serde(default)]
    pub allocated_gpus: Option<u32>,
    pub script_path: String,
    pub stdout_path: String,
    pub stderr_path: String,
    pub constraint: Option<String>,
    pub export_env: Vec<(String, String)>,
    pub open_mode: OpenMode,
    pub requeue: bool,
    pub requeue_count: u32,
    #[serde(default)]
    pub step_overlap: bool,
}

impl JobRecord {
    pub(crate) fn allocation(&self, config: &crate::app::config::AppConfig) -> [u64; 3] {
        [
            self.allocated_cpus.map(|c| c.0).unwrap_or_else(|| {
                if self.exclusive && self.start_time.is_none() {
                    Cpu::whole(config.total_cpus).0
                } else {
                    self.requested_cpus.for_tasks(self.requested_tasks).0
                }
            }),
            self.requested_memory_mb,
            self.allocated_gpus.map(u64::from).unwrap_or_else(|| {
                if self.exclusive
                    && self.start_time.is_none()
                    && config.is_gpu_partition(&self.partition)
                {
                    config.total_gpus.into()
                } else {
                    self.requested_gpus.into()
                }
            }),
        ]
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct StepOptions {
    pub exact: bool,
    pub overlap: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitRequest {
    #[serde(default)]
    pub(crate) process_context: Option<crate::model::process_context::ProcessContext>,
    #[serde(default)]
    pub step: StepOptions,
    #[serde(default)]
    pub nice: i32,
    pub name: Option<String>,
    pub user_name: String,
    pub partition: String,
    pub cwd: String,
    pub script_name: String,
    pub script_body: String,
    pub command_override: Option<String>,
    pub requested_cpus: Cpu,
    pub requested_tasks: u32,
    pub requested_memory_mb: u64,
    pub requested_gpus: u32,
    #[serde(default)]
    pub requested_shards: u32,
    pub allocation_only: bool,
    pub dependency: Option<String>,
    pub array_spec: Option<String>,
    pub time_limit_secs: Option<u64>,
    pub begin_time: Option<i64>,
    pub exclusive: bool,
    pub stdout_path: Option<String>,
    pub stderr_path: Option<String>,
    pub constraint: Option<String>,
    pub export_env: Vec<(String, String)>,
    pub open_mode: OpenMode,
    pub requeue: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub partitions: Vec<PartitionInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionInfo {
    pub name: String,
    pub hostname: String,
    pub state: String,
    pub gres_used: String,
    pub features: String,
    pub total_cpus: u32,
    pub total_memory_mb: u64,
    pub total_gpus: u32,
    pub allocated_cpus: Cpu,
    pub allocated_memory_mb: u64,
    pub allocated_gpus: u32,
    pub running_jobs: usize,
    pub pending_jobs: usize,
}
