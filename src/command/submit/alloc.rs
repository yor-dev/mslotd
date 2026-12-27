use super::shell::shell_join;
use crate::app::config::AppConfig;
use crate::app::error::Result;
use crate::command::args::SallocArgs;
use crate::model::job::{OpenMode, SubmitRequest};

use super::interactive;
use crate::util::env::current_user_name;

pub(crate) fn run_salloc(config: AppConfig, args: SallocArgs) -> Result<()> {
    let resolved = args.resources.resolve(&config)?;
    let command = if args.command.is_empty() {
        vec![crate::util::env::current_user_shell()?]
    } else {
        args.command
    };
    let command_name =
        interactive::command_basename(command.first().map(String::as_str).unwrap_or("salloc"));

    let request = SubmitRequest {
        nice: 0,
        process_context: Some(crate::model::process_context::ProcessContext::capture()?),
        step: Default::default(),
        name: resolved.job_name.or_else(|| Some("interactive".into())),
        user_name: current_user_name(),
        partition: resolved.partition,
        cwd: resolved.cwd.clone(),
        script_name: command_name,
        script_body: String::new(),
        command_override: Some(shell_join(&command)),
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
        stdout_path: None,
        stderr_path: None,
        constraint: resolved.constraint,
        export_env: super::common::resource_environment(&args.resources),
        open_mode: OpenMode::Truncate,
        requeue: false,
    };

    crate::runtime::attached::run(&config, request, &command, Default::default(), true)
}
