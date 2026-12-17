use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::args::SqueueArgs;
use crate::command::helpers::{parse_states, sort_squeue_jobs};
use crate::format::{SqueueField, parse_squeue_fields, print_squeue_jobs};
use crate::model::job::JobState;
use crate::proto::ipc::{Request, Response, send_request};

pub(crate) fn run_squeue(config: AppConfig, args: SqueueArgs) -> Result<()> {
    if args
        .named_format
        .as_ref()
        .is_some_and(|value| value.contains('%'))
    {
        return Err("percent format codes require -o/--format, not -O/--Format".into());
    }
    let format = args.format.as_deref().or(args.named_format.as_deref());
    let fields = if args.format.as_ref().is_some_and(|s| !s.contains('%')) {
        Vec::new()
    } else if args.start && format.is_none() {
        vec![
            SqueueField::JobId,
            SqueueField::Partition,
            SqueueField::Name,
            SqueueField::User,
            SqueueField::StateCompact,
            SqueueField::StartTime,
            SqueueField::NodeListReason,
        ]
    } else {
        parse_squeue_fields(format, args.long).map_err(MslotdError::from)?
    };
    let state_filter = match args.states {
        Some(values) if values.len() == 1 && values[0].eq_ignore_ascii_case("all") => None,
        Some(values) => Some(parse_states(values)?),
        None if args.start => Some(vec![JobState::Pending]),
        None => Some(vec![
            JobState::Pending,
            JobState::Running,
            JobState::Configuring,
            JobState::Completing,
        ]),
    };
    let _ = args.all;
    if let Some(ids) = &args.jobs
        && ids.len() == 1
    {
        let selection = crate::command::job_reference::resolve(&config, &ids[0]).map_err(
            |error| match error {
                MslotdError::JobNotFound(_) => {
                    MslotdError::from("slurm_load_jobs error: Invalid job id specified")
                }
                error => error,
            },
        )?;
        if selection.ids.len() == 1
            && matches!(
                crate::command::helpers::load_job(&config, selection.ids[0]),
                Err(MslotdError::JobNotFound(_))
            )
        {
            return Err("slurm_load_jobs error: Invalid job id specified".into());
        }
    }

    match send_request(
        &config,
        &Request::ListJobs {
            estimate_start: args.start
                || fields
                    .iter()
                    .any(|field| matches!(field, SqueueField::StartTime)),
            states: state_filter,
            ids: crate::command::job_reference::filters(&config, args.jobs)?,
            user_name: crate::command::helpers::user_filter(args.user)?,
            partitions: args.partitions,
        },
    )? {
        Response::Jobs { jobs } => {
            let jobs = jobs
                .into_iter()
                .filter(|job| {
                    args.names
                        .as_ref()
                        .is_none_or(|names| names.contains(&job.name))
                })
                .collect();
            let jobs = sort_squeue_jobs(jobs, args.sort.as_deref())?;
            print_squeue_jobs(
                &config,
                &jobs,
                &fields,
                args.noheader,
                args.array,
                args.format.as_deref(),
                args.named_format.is_some(),
            );
            Ok(())
        }
        Response::Error { message } => Err(MslotdError::from(message)),
        other => Err(MslotdError::from(format!(
            "unexpected response to squeue: {other:?}"
        ))),
    }
}
