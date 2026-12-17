use crate::app::config::AppConfig;
use crate::app::error::Result;
use crate::command::args::ScancelArgs;
use crate::util::signals::parse_signal_name;
use std::io::Write;

pub(crate) fn run_scancel(config: AppConfig, args: ScancelArgs) -> Result<()> {
    let signal = args.signal.as_deref().map(parse_signal_name).transpose()?;
    let scope = if args.full {
        crate::proto::ipc::SignalScope::Full
    } else if args.batch {
        crate::proto::ipc::SignalScope::Batch
    } else {
        crate::proto::ipc::SignalScope::Steps
    };
    let mut failure = None;
    for id in &args.job_ids {
        let action = match signal {
            Some(signal) => super::control::Action::Signal(signal, scope),
            None => super::control::Action::Cancel,
        };
        if let Err(error) = super::control::run(&config, id, action) {
            if matches!(error, crate::app::error::MslotdError::JobNotFound(_)) && !id.contains('.')
            {
                continue;
            }
            let _ = writeln!(std::io::stderr().lock(), "{id}: {error}");
            failure = Some(error);
        }
    }
    failure.map_or(Ok(()), Err)
}
