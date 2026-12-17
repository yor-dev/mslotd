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
    Daemon,
    #[command(about = "Manage the login service")]
    Service(ServiceArgs),
    #[command(about = "Update the binary from GitHub and restart the service")]
    Update,
    #[command(about = "Show or change settings in the configuration file")]
    Config(ConfigArgs),
    #[command(about = "Cancel jobs, remove the service, and delete the binary")]
    Uninstall(UninstallArgs),
    Sbatch(SbatchArgs),
    Srun(SrunArgs),
    Salloc(SallocArgs),
    Scontrol(ScontrolArgs),
    Squeue(SqueueArgs),
    Sacct(SacctArgs),
    Scancel(ScancelArgs),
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
    #[command(about = "Stop the service and remove its registration; running jobs are not stopped")]
    Stop,
}

#[derive(Debug, Args)]
pub struct ConfigArgs {
    #[command(subcommand)]
    pub(crate) action: Option<ConfigAction>,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ConfigAction {
    #[command(about = "Validate NAME=VALUE and write it to the configuration file")]
    Set { entry: String },
    #[command(about = "Remove the NAME=... line from the configuration file")]
    Unset { name: String },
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
    #[arg(long, short = 'J')]
    pub(crate) job_name: Option<String>,
    #[arg(long, short = 'p')]
    pub(crate) partition: Option<String>,
    #[arg(
        long,
        short = 'c',
        value_name = "CPUS",
        help = "CPUs per task (e.g. 0.5, 1, 1.5)"
    )]
    pub(crate) cpus_per_task: Option<Cpu>,
    #[arg(long, short = 'n')]
    pub(crate) ntasks: Option<u32>,
    #[arg(long)]
    pub(crate) mem: Option<String>,
    #[arg(long, short = 't')]
    pub(crate) time: Option<String>,
    #[arg(long, short = 'G')]
    pub(crate) gpus: Option<u32>,
    #[arg(long, short = 'D')]
    pub(crate) chdir: Option<PathBuf>,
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
    pub(crate) time_limit_secs: Option<u64>,
    pub(crate) constraint: Option<String>,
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
        let requested_gpus = self.gpus.unwrap_or(0);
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
            time_limit_secs,
            constraint,
        })
    }
}

#[derive(Debug, Args)]
pub struct SbatchArgs {
    #[arg(skip)]
    pub(crate) cli_args: Vec<std::ffi::OsString>,
    #[arg(required_unless_present = "wrap", conflicts_with = "wrap")]
    pub(crate) script: Option<PathBuf>,
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    pub(crate) script_args: Vec<String>,
    #[arg(long)]
    pub(crate) wrap: Option<String>,
    #[command(flatten)]
    pub(crate) resources: ResourceArgs,
    #[arg(long, short = 'o')]
    pub(crate) output: Option<PathBuf>,
    #[arg(long, short = 'e')]
    pub(crate) error: Option<PathBuf>,
    #[arg(long)]
    pub(crate) export: Option<String>,
    #[arg(long = "export-file")]
    pub(crate) export_file: Option<PathBuf>,
    #[arg(long = "open-mode")]
    pub(crate) open_mode: Option<String>,
    #[arg(long)]
    pub(crate) begin: Option<String>,
    #[arg(long)]
    pub(crate) exclusive: bool,
    #[arg(long, overrides_with = "no_requeue")]
    pub(crate) requeue: bool,
    #[arg(long, overrides_with = "requeue")]
    pub(crate) no_requeue: bool,
    #[arg(long, short = 'd')]
    pub(crate) dependency: Option<String>,
    #[arg(long, short = 'a')]
    pub(crate) array: Option<String>,
    #[arg(long)]
    pub(crate) parsable: bool,
    #[arg(long, short = 'W')]
    pub(crate) wait: bool,
}

#[derive(Debug, Args)]
pub struct ScontrolArgs {
    pub(crate) action: String,
    #[arg(required = true, num_args = 1.., allow_hyphen_values = true)]
    pub(crate) arguments: Vec<String>,
}

#[derive(Debug, Args)]
pub struct ScancelArgs {
    #[arg(long, short = 'b')]
    pub(crate) batch: bool,
    #[arg(long, short = 'f')]
    pub(crate) full: bool,
    #[arg(long, short = 's')]
    pub(crate) signal: Option<String>,
    #[arg(required = true, num_args = 1..)]
    pub(crate) job_ids: Vec<String>,
}

#[derive(Debug, Args)]
#[command(disable_help_flag = true)]
pub struct SqueueArgs {
    #[arg(long = "name", short = 'n', value_delimiter = ',')]
    pub(crate) names: Option<Vec<String>>,
    #[arg(long, action = clap::ArgAction::Help)]
    help: Option<bool>,
    #[arg(long, short = 'a')]
    pub(crate) all: bool,
    #[arg(short = 't', long, value_delimiter = ',')]
    pub(crate) states: Option<Vec<String>>,
    #[arg(short = 'j', long = "jobs", value_delimiter = ',')]
    pub(crate) jobs: Option<Vec<String>>,
    #[arg(short = 'u', long = "user")]
    pub(crate) user: Option<String>,
    #[arg(short = 'p', long = "partition", value_delimiter = ',')]
    pub(crate) partitions: Option<Vec<String>>,
    #[arg(short = 'o', long = "format")]
    pub(crate) format: Option<String>,
    #[arg(short = 'O', long = "Format", conflicts_with = "format")]
    pub(crate) named_format: Option<String>,
    #[arg(short = 'S', long = "sort")]
    pub(crate) sort: Option<String>,
    #[arg(short = 'l', long = "long")]
    pub(crate) long: bool,
    #[arg(long)]
    pub(crate) start: bool,
    #[arg(long, short = 'r')]
    pub(crate) array: bool,
    #[arg(long = "noheader", short = 'h')]
    pub(crate) noheader: bool,
}

#[derive(Debug, Args)]
pub struct SacctArgs {
    #[arg(short = 'X', long = "allocations")]
    pub(crate) allocations: bool,
    #[arg(short = 'j', long = "jobs", value_delimiter = ',')]
    pub(crate) jobs: Option<Vec<String>>,
    #[arg(short = 's', long = "state", value_delimiter = ',')]
    pub(crate) states: Option<Vec<String>>,
    #[arg(short = 'S', long = "starttime")]
    pub(crate) start_time: Option<String>,
    #[arg(short = 'E', long = "endtime")]
    pub(crate) end_time: Option<String>,
    #[arg(short = 'u', long = "user")]
    pub(crate) user: Option<String>,
    #[arg(short = 'r', long = "partition", value_delimiter = ',')]
    pub(crate) partitions: Option<Vec<String>>,
    #[arg(short = 'o', long = "format")]
    pub(crate) format: Option<String>,
    #[arg(short = 'p', long = "parsable")]
    pub(crate) parsable: bool,
    #[arg(short = 'P', long = "parsable2")]
    pub(crate) parsable2: bool,
    #[arg(short = 'n', long = "noheader")]
    pub(crate) noheader: bool,
}

#[derive(Debug, Args)]
pub struct SrunArgs {
    #[arg(long)]
    pub(crate) exact: bool,
    #[arg(long)]
    pub(crate) overlap: bool,
    #[arg(long, short = 'i')]
    pub(crate) input: Option<String>,
    #[command(flatten)]
    pub(crate) resources: ResourceArgs,
    #[arg(long, short = 'o')]
    pub(crate) output: Option<PathBuf>,
    #[arg(long, short = 'e')]
    pub(crate) error: Option<PathBuf>,
    #[arg(long)]
    pub(crate) pty: bool,
    #[arg(long, short = 'l')]
    pub(crate) label: bool,
    #[arg(long, short = 'u')]
    pub(crate) unbuffered: bool,
    #[arg(required = true, num_args = 1.., trailing_var_arg = true)]
    pub(crate) command: Vec<String>,
}

#[derive(Debug, Args)]
pub struct SallocArgs {
    #[command(flatten)]
    pub(crate) resources: ResourceArgs,
    #[arg(num_args = 0.., trailing_var_arg = true)]
    pub(crate) command: Vec<String>,
}

#[derive(Debug, Args)]
#[command(disable_help_flag = true)]
pub struct SinfoArgs {
    #[arg(short = 'R', long = "list-reasons")]
    pub(crate) reasons: bool,
    #[arg(long, action = clap::ArgAction::Help)]
    help: Option<bool>,
    #[arg(short = 'p', long = "partition", value_delimiter = ',')]
    pub(crate) partitions: Option<Vec<String>>,
    #[arg(short = 'N', long = "Node")]
    pub(crate) node: bool,
    #[arg(short = 'l', long = "long")]
    pub(crate) long: bool,
    #[arg(short = 'o', long = "format")]
    pub(crate) format: Option<String>,
    #[arg(short = 'O', long = "Format", conflicts_with = "format")]
    pub(crate) named_format: Option<String>,
    #[arg(long = "noheader", short = 'h')]
    pub(crate) noheader: bool,
}

fn current_dir_string() -> String {
    std::env::current_dir()
        .map(|path| path.to_string_lossy().to_string())
        .unwrap_or_else(|_| ".".to_string())
}
