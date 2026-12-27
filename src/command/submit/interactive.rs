use crate::model::cpu::Cpu;
use std::path::PathBuf;

use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::args::SrunArgs;
use crate::model::job::{JobRecord, JobState, OpenMode, SubmitRequest};
use crate::proto::ipc::{Request, Response, send_request};

use super::shell::shell_join;
use crate::runtime::attached::IoOptions;

use crate::util::env::current_user_name;

pub(crate) fn run_srun(config: AppConfig, args: SrunArgs) -> Result<()> {
    args.resources.validate_chdir()?;
    let output = output_path(args.output.as_deref())?;
    let error = if args.error.is_some() {
        output_path(args.error.as_deref())?
    } else {
        output.clone()
    };
    if (args.pty || args.unbuffered)
        && (unsafe { nix::libc::isatty(0) } != 1
            || unsafe { nix::libc::isatty(1) } != 1
            || args.resources.ntasks.is_some_and(|n| n != 1)
            || args.input.as_deref() == Some("none")
            || args.label
            || args.output.is_some()
            || args.error.is_some())
    {
        return Err("--pty/--unbuffered currently require an inherited terminal, one task, and no label or redirection".into());
    }
    if let Some(job) = current_allocation_job(&config)? {
        for (key, expected) in [
            ("SLURM_MEM_PER_NODE", job.requested_memory_mb),
            ("SLURM_GPUS", u64::from(job.requested_gpus)),
        ] {
            if std::env::var_os(key)
                .is_some_and(|value| value.to_string_lossy().parse::<u64>().ok() != Some(expected))
            {
                return Err(format!(
                    "resource override through {key} is unsupported inside an allocation"
                )
                .into());
            }
        }
        if args.resources.mem.is_some()
            || args.resources.gpus.is_some()
            || args.resources.gres.is_some()
            || args.resources.partition.is_some()
            || args.resources.constraint.is_some()
            || args.resources.time.is_some()
        {
            return Err(
                "--mem, -G, --gres, partition, constraint and time overrides are unsupported inside an allocation"
                    .into(),
            );
        }
        let tasks = args.resources.ntasks.unwrap_or(job.requested_tasks);
        if (args.pty || args.unbuffered) && tasks != 1 {
            return Err("--pty/--unbuffered currently support one task".into());
        }
        let broadcast_input = configure_input(args.input.as_deref(), tasks)?;
        let cpus = args.resources.cpus_per_task.unwrap_or(job.requested_cpus);
        if tasks == 0 || cpus.0 == 0 || cpus.for_tasks(tasks).0 > job.allocation(&config)[0] {
            return Err(format!(
                "step CPU request must be positive and within allocation: {tasks} tasks * {cpus} CPUs/task = {} CPUs requested, {} CPUs allocated",
                cpus.for_tasks(tasks),
                Cpu(job.allocation(&config)[0])
            )
            .into());
        }
        let cwd = std::env::current_dir()?
            .join(
                args.resources
                    .chdir
                    .as_deref()
                    .unwrap_or(std::path::Path::new("")),
            )
            .to_string_lossy()
            .into_owned();
        let request = SubmitRequest {
            nice: 0,
            process_context: Some(crate::model::process_context::ProcessContext::capture()?),
            step: crate::model::job::StepOptions {
                exact: args.exact || args.resources.cpus_per_task.is_some(),
                overlap: args.overlap,
            },
            name: args
                .resources
                .job_name
                .clone()
                .or_else(|| Some(command_basename(&args.command[0]))),
            user_name: current_user_name(),
            partition: job.partition,
            cwd,
            script_name: command_basename(&args.command[0]),
            script_body: String::new(),
            command_override: Some(shell_join(&args.command)),
            requested_cpus: cpus,
            requested_tasks: tasks,
            requested_memory_mb: job.requested_memory_mb,
            requested_gpus: job.requested_gpus,
            requested_shards: job.requested_shards,
            allocation_only: true,
            dependency: None,
            array_spec: None,
            time_limit_secs: None,
            begin_time: None,
            exclusive: false,
            stdout_path: output
                .as_ref()
                .map(|path| path.to_string_lossy().into_owned()),
            stderr_path: args
                .error
                .as_ref()
                .and(error.as_ref())
                .map(|path| path.to_string_lossy().into_owned()),
            constraint: None,
            export_env: std::env::vars()
                .chain(super::common::resource_environment(&args.resources))
                .collect(),
            open_mode: OpenMode::Truncate,
            requeue: false,
        };
        return crate::runtime::attached::run(
            &config,
            request,
            &args.command,
            IoOptions {
                stdout_path: output.as_deref(),
                stderr_path: error.as_deref(),
                label_output: args.label,
                broadcast_input,
            },
            false,
        );
    }

    let resolved = args.resources.resolve(&config)?;
    let broadcast_input = configure_input(args.input.as_deref(), resolved.requested_tasks)?;
    let command_name = command_basename(&args.command[0]);
    let request = SubmitRequest {
        nice: 0,
        process_context: Some(crate::model::process_context::ProcessContext::capture()?),
        step: Default::default(),
        name: resolved.job_name.or(Some(command_name.clone())),
        user_name: current_user_name(),
        partition: resolved.partition,
        cwd: resolved.cwd,
        script_name: command_name,
        script_body: String::new(),
        command_override: Some(shell_join(&args.command)),
        requested_cpus: resolved.requested_cpus,
        requested_tasks: resolved.requested_tasks,
        requested_memory_mb: resolved.requested_memory_mb,
        requested_gpus: resolved.requested_gpus,
        requested_shards: resolved.requested_shards,
        allocation_only: true,
        dependency: None,
        array_spec: None,
        time_limit_secs: resolved.time_limit_secs,
        begin_time: None,
        exclusive: false,
        stdout_path: output
            .as_ref()
            .map(|path| path.to_string_lossy().into_owned()),
        stderr_path: args
            .error
            .as_ref()
            .and(error.as_ref())
            .map(|path| path.to_string_lossy().into_owned()),
        constraint: resolved.constraint,
        export_env: super::common::resource_environment(&args.resources),
        open_mode: OpenMode::Truncate,
        requeue: false,
    };
    crate::runtime::attached::run(
        &config,
        request,
        &args.command,
        IoOptions {
            stdout_path: output.as_deref(),
            stderr_path: error.as_deref(),
            label_output: args.label,
            broadcast_input,
        },
        false,
    )
}

fn current_allocation_job(config: &AppConfig) -> Result<Option<JobRecord>> {
    let Ok(value) = std::env::var("SLURM_JOB_ID") else {
        return Ok(None);
    };
    let job_id = value.parse::<i64>().map_err(|_| "invalid SLURM_JOB_ID")?;

    match send_request(config, &Request::GetJob { job_id })? {
        Response::Job { job } => match *job {
            Some(job) if job.state == JobState::Running => Ok(Some(job)),
            _ => Err(format!("allocation {job_id} is not running").into()),
        },
        Response::Error { message } => Err(MslotdError::from(message)),
        other => Err(MslotdError::from(format!(
            "unexpected response while loading current allocation: {other:?}"
        ))),
    }
}

pub(super) fn command_basename(command: &str) -> String {
    PathBuf::from(command)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("srun")
        .to_string()
}

fn configure_input(mode: Option<&str>, tasks: u32) -> Result<bool> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    match mode {
        Some("none") => {
            let input = std::fs::File::open("/dev/null")?;
            if unsafe { nix::libc::dup2(input.as_raw_fd(), 0) } < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
        }
        Some("0") => return Ok(false),
        Some("all") | None => {}
        Some(value) => return Err(format!("unsupported --input mode: {value}").into()),
    }
    if mode == Some("none") || tasks == 1 {
        return Ok(false);
    }
    let mut input: nix::libc::stat = unsafe { std::mem::zeroed() };
    let is_null = unsafe { nix::libc::fstat(0, &mut input) } == 0
        && input.st_rdev == std::fs::metadata("/dev/null")?.rdev() as nix::libc::dev_t
        && input.st_mode & nix::libc::S_IFMT == nix::libc::S_IFCHR;
    Ok(!is_null)
}

fn output_path(path: Option<&std::path::Path>) -> Result<Option<PathBuf>> {
    let Some(path) = path else {
        return Ok(None);
    };
    match path.to_str() {
        Some("all") => Ok(None),
        Some("none") => Ok(Some("/dev/null".into())),
        Some(value) if value.bytes().all(|c| c.is_ascii_digit()) => {
            Err("task-specific output routing is unsupported".into())
        }
        _ => {
            crate::submit::sbatch::validate_output_pattern(&path.to_string_lossy())?;
            Ok(Some(path.to_path_buf()))
        }
    }
}
