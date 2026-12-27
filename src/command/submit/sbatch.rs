use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::args::SbatchArgs;
use crate::model::job::{OpenMode, SubmitRequest};
use crate::proto::ipc::{Request, Response, send_request};
use crate::util::env::resolve_export_env;
use crate::util::time::parse_begin_time;

use super::batch;
use super::wait;
use crate::util::env::current_user_name;

pub(crate) fn run_sbatch(config: AppConfig, args: SbatchArgs) -> Result<()> {
    let (args, script_name, script_body, command_override) = batch::resolve_batch_source(args)?;
    for path in [&args.output, &args.error].into_iter().flatten() {
        crate::submit::sbatch::validate_output_pattern(&path.to_string_lossy())?;
    }
    let resolved = args.resources.resolve(&config)?;
    let mut export_env = resolve_export_env(args.export.as_deref(), args.export_file.as_deref())?;
    export_env.retain(|(key, _)| {
        ![
            "SLURM_SUBMIT_DIR",
            "SLURM_NTASKS",
            "SLURM_CPUS_PER_TASK",
            "SLURM_GPUS",
        ]
        .contains(&key.as_str())
    });
    export_env.extend(super::common::resource_environment(&args.resources));
    export_env.push((
        "SLURM_SUBMIT_DIR".into(),
        std::env::current_dir()?.to_string_lossy().into_owned(),
    ));
    let open_mode = args
        .open_mode
        .as_deref()
        .unwrap_or("truncate")
        .parse::<OpenMode>()
        .map_err(MslotdError::from)?;
    let begin_time = args.begin.as_deref().map(parse_begin_time).transpose()?;

    let request = SubmitRequest {
        nice: args.nice,
        process_context: Some(crate::model::process_context::ProcessContext::capture()?),
        step: Default::default(),
        name: resolved.job_name,
        user_name: current_user_name(),
        partition: resolved.partition,
        cwd: resolved.cwd,
        script_name,
        script_body,
        command_override,
        requested_cpus: resolved.requested_cpus,
        requested_tasks: resolved.requested_tasks,
        requested_memory_mb: resolved.requested_memory_mb,
        requested_gpus: resolved.requested_gpus,
        requested_shards: resolved.requested_shards,
        allocation_only: false,
        dependency: args.dependency.clone(),
        array_spec: args.array.clone(),
        time_limit_secs: resolved.time_limit_secs,
        begin_time,
        exclusive: args.exclusive,
        stdout_path: args
            .output
            .as_ref()
            .map(|path| path.to_string_lossy().to_string()),
        stderr_path: args
            .error
            .as_ref()
            .map(|path| path.to_string_lossy().to_string()),
        constraint: resolved.constraint,
        export_env,
        open_mode,
        requeue: args.requeue && !args.no_requeue,
    };
    match send_request(&config, &Request::SubmitBatch(request))? {
        Response::Submitted { job_id } => {
            if args.parsable {
                println!("{job_id}");
            } else {
                println!("Submitted batch job {job_id}");
            }
            if args.wait {
                wait::wait_for_submission_completion(&config, job_id)
            } else {
                Ok(())
            }
        }
        Response::Error { message } => Err(MslotdError::from(message)),
        other => Err(MslotdError::from(format!(
            "unexpected response to sbatch: {other:?}"
        ))),
    }
}
