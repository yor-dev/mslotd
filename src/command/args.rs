use crate::model::cpu::Cpu;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::helpers::validate_constraint;
use crate::submit::sbatch::{parse_mem_mb, parse_time_limit_secs};

#[cfg(test)]
pub(crate) const SUPPORTED_ROOT_COMMANDS: &[&str] = &[
    "daemon",
    "service",
    "update",
    "config",
    "uninstall",
    "sbatch",
    "srun",
    "salloc",
    "scontrol",
    "squeue",
    "sacct",
    "scancel",
    "sinfo",
];
#[cfg(test)]
pub(crate) const SUPPORTED_USER_COMMANDS: &[&str] = &[
    "update",
    "config",
    "uninstall",
    "sbatch",
    "srun",
    "salloc",
    "scontrol",
    "squeue",
    "sacct",
    "scancel",
    "sinfo",
];
#[cfg(test)]
pub(crate) const CORE_RESOURCE_LONG_FLAGS: &[&str] = &[
    "job-name",
    "partition",
    "cpus-per-task",
    "ntasks",
    "mem",
    "time",
    "gpus",
    "gres",
    "chdir",
    "constraint",
];

#[derive(Debug, Parser)]
#[command(name = "mslotd")]
#[command(about = "A single-node Slurm-like job scheduler")]
pub struct Cli {
    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Commands {
    #[command(about = "Run the scheduler in the foreground")]
    Daemon,
    #[command(about = "Manage the login service")]
    Service(ServiceArgs),
    #[command(about = "Update the binary from GitHub and restart the service")]
    Update,
    #[command(about = "Show active settings or edit ~/.config/mslotd/mslotd.env")]
    Config(ConfigArgs),
    #[command(about = "Cancel jobs, remove the service, and delete the binary")]
    Uninstall(UninstallArgs),
    #[command(about = "Submit a batch script or shell command")]
    Sbatch(SbatchArgs),
    #[command(about = "Run tasks in the foreground or inside an allocation")]
    Srun(SrunArgs),
    #[command(about = "Reserve resources for a command or interactive shell")]
    Salloc(SallocArgs),
    #[command(about = "Inspect, hold, release, or update a job")]
    Scontrol(ScontrolArgs),
    #[command(about = "List queued and running jobs")]
    Squeue(SqueueArgs),
    #[command(about = "Show job history, exit codes, and resource usage")]
    Sacct(SacctArgs),
    #[command(about = "Cancel jobs or send a signal")]
    Scancel(ScancelArgs),
    #[command(about = "Show partition status and available resources")]
    Sinfo(SinfoArgs),
}

#[derive(Debug, Args)]
pub struct ServiceArgs {
    #[command(subcommand)]
    pub(crate) action: ServiceAction,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ServiceAction {
    #[command(about = "Register and start the service")]
    Start,
    #[command(about = "Unregister and stop the service while keeping jobs running")]
    Stop,
}

#[derive(Debug, Args)]
pub struct ConfigArgs {
    #[command(subcommand)]
    pub(crate) action: Option<ConfigAction>,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ConfigAction {
    #[command(about = "Save NAME=VALUE and restart the registered service")]
    Set {
        /// e.g. MSLOTD_PRIORITY_TYPE=basic (default multifactor)
        entry: String,
    },
    #[command(about = "Remove NAME and restart the registered service")]
    Unset {
        /// Setting to remove (e.g. MSLOTD_PRIORITY_TYPE)
        name: String,
    },
}

#[derive(Debug, Args)]
pub struct UninstallArgs {
    #[arg(long, help = "Cancel unfinished jobs without asking")]
    pub(crate) yes: bool,
    #[arg(long, help = "Also delete job history and the configuration file")]
    pub(crate) purge: bool,
}

#[derive(Debug, Args)]
pub struct ResourceArgs {
    /// Name the job
    #[arg(long, short = 'J')]
    pub(crate) job_name: Option<String>,
    /// Select a partition (e.g. cpu or gpu)
    #[arg(long, short = 'p')]
    pub(crate) partition: Option<String>,
    #[arg(
        long,
        short = 'c',
        value_name = "CPUS",
        help = "CPUs per task (e.g. 0.5, 1, 1.5)"
    )]
    pub(crate) cpus_per_task: Option<Cpu>,
    /// Number of tasks to reserve or run
    #[arg(long, short = 'n')]
    pub(crate) ntasks: Option<u32>,
    /// Total memory for the job (e.g. 512M or 4G)
    #[arg(long)]
    pub(crate) mem: Option<String>,
    /// Planned duration, required for top-level jobs (e.g. 30 or 01:00:00)
    #[arg(long, short = 't')]
    pub(crate) time: Option<String>,
    /// Total GPUs to reserve in a GPU partition
    #[arg(long, short = 'G')]
    pub(crate) gpus: Option<u32>,
    /// Reserve whole GPUs (gpu:1) or part of one shared GPU (shard:4)
    #[arg(long, value_name = "gpu|shard[:MODEL][:N]", conflicts_with = "gpus")]
    pub(crate) gres: Option<Gres>,
    /// Run the job in this directory
    #[arg(long, short = 'D')]
    pub(crate) chdir: Option<PathBuf>,
    /// Require node features (e.g. 'cpu&avx2')
    #[arg(long, short = 'C')]
    pub(crate) constraint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedResourceArgs {
    pub(crate) job_name: Option<String>,
    pub(crate) partition: String,
    pub(crate) cwd: String,
    pub(crate) requested_cpus: Cpu,
    pub(crate) requested_tasks: u32,
    pub(crate) requested_memory_mb: u64,
    pub(crate) requested_gpus: u32,
    pub(crate) requested_shards: u32,
    pub(crate) time_limit_secs: Option<u64>,
    pub(crate) constraint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Gres {
    shard: bool,
    model: Option<String>,
    count: u32,
}

impl std::str::FromStr for Gres {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, String> {
        let mut parts = value.split(':').collect::<Vec<_>>();
        let shard = match parts.remove(0) {
            "gpu" => false,
            "shard" => true,
            _ => return Err("expected gpu[:MODEL][:N] or shard[:MODEL][:N]".into()),
        };
        let count = match parts.last().map(|part| part.parse()) {
            Some(Ok(count)) => {
                parts.pop();
                count
            }
            _ => 1,
        };
        match parts[..] {
            [] => Ok(Self {
                shard,
                model: None,
                count,
            }),
            [model] if !model.is_empty() && !value.contains(',') => Ok(Self {
                shard,
                model: Some(model.into()),
                count,
            }),
            _ => Err("expected one gpu[:MODEL][:N] or shard[:MODEL][:N]".into()),
        }
    }
}

impl ResourceArgs {
    pub(crate) fn validate_chdir(&self) -> Result<()> {
        if let Some(directory) = self.working_directory()
            && !directory.is_dir()
        {
            return Err(format!(
                "-D/--chdir: working directory does not exist: {}",
                directory.display()
            )
            .into());
        }
        Ok(())
    }

    fn working_directory(&self) -> Option<PathBuf> {
        self.chdir.as_ref().map(|path| {
            if path.is_absolute() {
                path.clone()
            } else {
                std::path::Path::new(&current_dir_string()).join(path)
            }
        })
    }

    pub(crate) fn resolve(&self, config: &AppConfig) -> Result<ResolvedResourceArgs> {
        if let Some(reason) = &config.unavailable_reason {
            return Err(format!("node unavailable: {reason}").into());
        }
        self.validate_chdir()?;
        let cwd = self
            .working_directory()
            .map(|path| path.to_string_lossy().to_string())
            .unwrap_or_else(current_dir_string);
        let partition = self
            .partition
            .clone()
            .unwrap_or_else(|| config.default_partition().to_string());
        if !config.has_partition(&partition) {
            return Err(MslotdError::from(format!("unknown partition: {partition}")));
        }
        if let Some(reason) = config.partition_error(&partition) {
            return Err(format!("partition {partition} unavailable: {reason}").into());
        }

        let requested_cpus = self.cpus_per_task.unwrap_or(Cpu::whole(1));
        let requested_tasks = self.ntasks.unwrap_or(1);
        let requested_memory_mb = match &self.mem {
            Some(value) => parse_mem_mb(value)?,
            None => 512,
        };
        if requested_tasks == 0 {
            return Err("task count (-n/--ntasks) must be positive".into());
        }
        if requested_cpus.0 == 0 {
            return Err("CPUs per task (-c/--cpus-per-task) must be positive".into());
        }
        if requested_memory_mb == 0 {
            return Err("memory (--mem) must be positive".into());
        }
        let (requested_gpus, requested_shards) = match &self.gres {
            Some(gres) => {
                if let Some(model) = &gres.model
                    && !model.eq_ignore_ascii_case(&config.gpu_model)
                {
                    return Err(format!(
                        "--gres: GPU model {model} does not match this node ({})",
                        config.gpu_model
                    )
                    .into());
                }
                if gres.shard {
                    (0, gres.count)
                } else {
                    (gres.count, 0)
                }
            }
            None => (self.gpus.unwrap_or(0), 0),
        };
        let constraint = self.constraint.clone();
        if let Some(value) = constraint.as_deref() {
            validate_constraint(config, value, &partition)?;
        }
        let time_limit_secs = match &self.time {
            Some(value) => Some(parse_time_limit_secs(value)?),
            None => None,
        };

        Ok(ResolvedResourceArgs {
            job_name: self.job_name.clone(),
            partition,
            cwd,
            requested_cpus,
            requested_tasks,
            requested_memory_mb,
            requested_gpus,
            requested_shards,
            time_limit_secs,
            constraint,
        })
    }
}

pub(crate) fn parse_nice(value: &str) -> std::result::Result<i32, String> {
    let nice = value
        .parse()
        .map_err(|_| format!("invalid Nice: {value}"))?;
    crate::model::job::validate_nice(nice).map_err(String::from)
}

#[derive(Debug, Args)]
pub struct SbatchArgs {
    #[arg(skip)]
    pub(crate) cli_args: Vec<std::ffi::OsString>,
    /// Batch script with a shebang, unless using --wrap
    #[arg(required_unless_present = "wrap", conflicts_with = "wrap")]
    pub(crate) script: Option<PathBuf>,
    /// Arguments passed to the script
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    pub(crate) script_args: Vec<String>,
    /// Submit a shell command instead of a script file
    #[arg(long)]
    pub(crate) wrap: Option<String>,
    #[command(flatten)]
    pub(crate) resources: ResourceArgs,
    /// Output file pattern (default slurm-%j.out)
    #[arg(long, short = 'o')]
    pub(crate) output: Option<PathBuf>,
    /// Write stderr separately (default uses the stdout file)
    #[arg(long, short = 'e')]
    pub(crate) error: Option<PathBuf>,
    /// Export ALL, NIL, or a list of names and assignments
    #[arg(long)]
    pub(crate) export: Option<String>,
    /// Read NUL-terminated NAME=VALUE entries from a file
    #[arg(long = "export-file")]
    pub(crate) export_file: Option<PathBuf>,
    /// Open output files in append or truncate mode (default truncate)
    #[arg(long = "open-mode")]
    pub(crate) open_mode: Option<String>,
    /// Lower queue priority by N (0 to 2147483645, bare --nice uses 100)
    #[arg(long, value_name = "N", num_args = 0..=1, require_equals = true,
          default_missing_value = "100", default_value_t = 0, hide_default_value = true,
          value_parser = crate::command::args::parse_nice)]
    pub(crate) nice: i32,
    /// Earliest start time (e.g. now+30minutes)
    #[arg(long)]
    pub(crate) begin: Option<String>,
    /// Reserve all CPUs and, in a GPU partition, all GPUs
    #[arg(long)]
    pub(crate) exclusive: bool,
    /// Retry if the job loses its supervising process
    #[arg(long, overrides_with = "no_requeue")]
    pub(crate) requeue: bool,
    /// Disable automatic retries (default)
    #[arg(long, overrides_with = "requeue")]
    pub(crate) no_requeue: bool,
    /// Wait for a job condition (e.g. afterok:42)
    #[arg(long, short = 'd')]
    pub(crate) dependency: Option<String>,
    /// Run an index range with an optional concurrency limit (e.g. 0-9%2)
    #[arg(long, short = 'a')]
    pub(crate) array: Option<String>,
    /// Print only the submission ID
    #[arg(long)]
    pub(crate) parsable: bool,
    /// Wait for the submission to finish
    #[arg(long, short = 'W')]
    pub(crate) wait: bool,
}

#[derive(Debug, Args)]
#[command(after_help = "Update fields: JobName, Partition, TimeLimit, Priority, Nice")]
pub struct ScontrolArgs {
    /// Operation to perform (show, hold, release, update)
    pub(crate) action: String,
    /// show job ID | hold ID | release ID | update JobId=ID FIELD=VALUE
    #[arg(required = true, num_args = 1.., allow_hyphen_values = true)]
    pub(crate) arguments: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ScancelArgs {
    /// With --signal, target only the batch shell
    #[arg(long, short = 'b')]
    pub(crate) batch: bool,
    /// With --signal, include the batch job and its steps
    #[arg(long, short = 'f')]
    pub(crate) full: bool,
    /// Send a signal instead of cancelling (e.g. USR1)
    #[arg(long, short = 's')]
    pub(crate) signal: Option<String>,
    /// Job, array element, or step IDs (e.g. 42, 42_3, 42.0)
    #[arg(required = true, num_args = 1..)]
    pub(crate) job_ids: Vec<String>,
}

#[derive(Debug, Args)]
#[command(disable_help_flag = true)]
pub struct SqueueArgs {
    /// Filter by comma-separated job names
    #[arg(long = "name", short = 'n', value_delimiter = ',')]
    pub(crate) names: Option<Vec<String>>,
    /// Print help
    #[arg(long, action = clap::ArgAction::Help)]
    help: Option<bool>,
    /// Include all partitions (already visible by default)
    #[arg(long, short = 'a')]
    pub(crate) all: bool,
    /// Filter by job states (e.g. PD,R or all)
    #[arg(short = 't', long, value_delimiter = ',')]
    pub(crate) states: Option<Vec<String>>,
    /// Filter by comma-separated job IDs
    #[arg(short = 'j', long = "jobs", value_delimiter = ',')]
    pub(crate) jobs: Option<Vec<String>>,
    /// Filter by user name or the current UID
    #[arg(short = 'u', long = "user")]
    pub(crate) user: Option<String>,
    /// Filter by comma-separated partition names
    #[arg(short = 'p', long = "partition", value_delimiter = ',')]
    pub(crate) partitions: Option<Vec<String>>,
    /// Choose columns with percent codes (e.g. "%i %t %C")
    #[arg(short = 'o', long = "format")]
    pub(crate) format: Option<String>,
    /// Select columns by name, separated by commas
    #[arg(short = 'O', long = "Format", conflicts_with = "format")]
    pub(crate) named_format: Option<String>,
    /// Sort by comma-separated keys (default P,t,-p)
    #[arg(short = 'S', long = "sort")]
    pub(crate) sort: Option<String>,
    /// Show additional columns
    #[arg(short = 'l', long = "long")]
    pub(crate) long: bool,
    /// Show estimated start times for pending jobs
    #[arg(long)]
    pub(crate) start: bool,
    /// Show each array element on its own line
    #[arg(long, short = 'r')]
    pub(crate) array: bool,
    /// Omit the column headings
    #[arg(long = "noheader", short = 'h')]
    pub(crate) noheader: bool,
}

#[derive(Debug, Args)]
pub struct SacctArgs {
    /// Show allocations without individual steps
    #[arg(short = 'X', long = "allocations")]
    pub(crate) allocations: bool,
    /// Filter by comma-separated job IDs
    #[arg(short = 'j', long = "jobs", value_delimiter = ',')]
    pub(crate) jobs: Option<Vec<String>>,
    /// Filter by comma-separated job states
    #[arg(short = 's', long = "state", value_delimiter = ',')]
    pub(crate) states: Option<Vec<String>>,
    /// Start of the accounting window
    #[arg(short = 'S', long = "starttime")]
    pub(crate) start_time: Option<String>,
    /// End of the accounting window
    #[arg(short = 'E', long = "endtime")]
    pub(crate) end_time: Option<String>,
    /// Filter by user name or the current UID
    #[arg(short = 'u', long = "user")]
    pub(crate) user: Option<String>,
    /// Filter by comma-separated partition names
    #[arg(short = 'r', long = "partition", value_delimiter = ',')]
    pub(crate) partitions: Option<Vec<String>>,
    /// Select fields (e.g. JobID,State,MaxRSS)
    #[arg(short = 'o', long = "format")]
    pub(crate) format: Option<String>,
    /// Separate fields with | and include a trailing |
    #[arg(short = 'p', long = "parsable")]
    pub(crate) parsable: bool,
    /// Separate fields with | and omit the trailing |
    #[arg(short = 'P', long = "parsable2")]
    pub(crate) parsable2: bool,
    /// Omit the column headings
    #[arg(short = 'n', long = "noheader")]
    pub(crate) noheader: bool,
}

#[derive(Debug, Args)]
pub struct SrunArgs {
    /// Reserve only the requested CPUs for this step
    #[arg(long)]
    pub(crate) exact: bool,
    /// Allow this step to share resources with other steps
    #[arg(long)]
    pub(crate) overlap: bool,
    /// Send stdin to all tasks (default), rank 0, or none
    #[arg(long, short = 'i')]
    pub(crate) input: Option<String>,
    #[command(flatten)]
    pub(crate) resources: ResourceArgs,
    /// Write stdout to a file
    #[arg(long, short = 'o')]
    pub(crate) output: Option<PathBuf>,
    /// Write stderr to a file
    #[arg(long, short = 'e')]
    pub(crate) error: Option<PathBuf>,
    /// Run a single task on the inherited terminal
    #[arg(long)]
    pub(crate) pty: bool,
    /// Prefix output lines with the task rank
    #[arg(long, short = 'l')]
    pub(crate) label: bool,
    /// Use the inherited terminal for unbuffered output (one task)
    #[arg(long, short = 'u')]
    pub(crate) unbuffered: bool,
    /// Program to run and its arguments
    #[arg(required = true, num_args = 1.., trailing_var_arg = true)]
    pub(crate) command: Vec<String>,
}

#[derive(Debug, Args)]
pub struct SallocArgs {
    #[command(flatten)]
    pub(crate) resources: ResourceArgs,
    /// Program and arguments (defaults to your shell)
    #[arg(num_args = 0.., trailing_var_arg = true)]
    pub(crate) command: Vec<String>,
}

#[derive(Debug, Args)]
#[command(disable_help_flag = true)]
pub struct SinfoArgs {
    /// Show why the node is unavailable
    #[arg(short = 'R', long = "list-reasons")]
    pub(crate) reasons: bool,
    /// Print help
    #[arg(long, action = clap::ArgAction::Help)]
    help: Option<bool>,
    /// Filter by comma-separated partition names
    #[arg(short = 'p', long = "partition", value_delimiter = ',')]
    pub(crate) partitions: Option<Vec<String>>,
    /// Show the node first in the default output
    #[arg(short = 'N', long = "Node")]
    pub(crate) node: bool,
    /// Show additional columns
    #[arg(short = 'l', long = "long")]
    pub(crate) long: bool,
    /// Choose columns with percent codes (e.g. "%P %c %m")
    #[arg(short = 'o', long = "format")]
    pub(crate) format: Option<String>,
    /// Select columns by name, separated by commas
    #[arg(short = 'O', long = "Format", conflicts_with = "format")]
    pub(crate) named_format: Option<String>,
    /// Omit the column headings
    #[arg(long = "noheader", short = 'h')]
    pub(crate) noheader: bool,
}

fn current_dir_string() -> String {
    std::env::current_dir()
        .map(|path| path.to_string_lossy().to_string())
        .unwrap_or_else(|_| ".".to_string())
}
