use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::args::SacctArgs;
use crate::command::helpers::parse_states;
use crate::format::{parse_sacct_fields, print_sacct_jobs, print_sacct_jobs_delimited};
use crate::proto::ipc::{Request, Response, send_request};
use crate::util::time::parse_time_filter;

pub(crate) fn run_sacct(config: AppConfig, args: SacctArgs) -> Result<()> {
    let state_filter = args.states.clone().map(parse_states).transpose()?;
    let fields = parse_sacct_fields(args.format.as_deref()).map_err(MslotdError::from)?;
    if args.states.is_some() && (args.start_time.is_some() || args.end_time.is_some()) {
        return Err("historical --state queries with a time window are unsupported".into());
    }
    let start_time = args
        .start_time
        .as_deref()
        .map(parse_time_filter)
        .transpose()?
        .or_else(|| {
            if args.jobs.is_some() {
                None
            } else if args.states.is_some() {
                Some(crate::util::time::now_ts())
            } else {
                Some(crate::util::time::local_midnight())
            }
        });
    let end_time = args
        .end_time
        .as_deref()
        .map(parse_time_filter)
        .transpose()?
        .or_else(|| Some(crate::util::time::now_ts()));

    match send_request(
        &config,
        &Request::ListAccountingJobs {
            states: state_filter,
            ids: crate::command::job_reference::filters(&config, args.jobs)?,
            user_name: crate::command::helpers::user_filter(args.user)?,
            partitions: args.partitions,
            start_time,
            end_time,
        },
    )? {
        Response::Jobs { mut jobs } => {
            if args.allocations {
                jobs.retain(|job| job.parent_job_id.is_none());
            }
            if args.parsable2 || args.parsable {
                print_sacct_jobs_delimited(&config, &jobs, &fields, args.noheader, !args.parsable2);
            } else {
                print_sacct_jobs(&config, &jobs, &fields, args.noheader);
            }
            Ok(())
        }
        Response::Error { message } => Err(MslotdError::from(message)),
        other => Err(MslotdError::from(format!(
            "unexpected response to sacct: {other:?}"
        ))),
    }
}
