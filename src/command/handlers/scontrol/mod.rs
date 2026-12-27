mod show;
pub(super) mod update;

use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::args::ScontrolArgs;

pub(crate) fn run_scontrol(config: AppConfig, args: ScontrolArgs) -> Result<()> {
    let syntax = "supported syntax: mslotd scontrol show job ID | mslotd scontrol hold ID | mslotd scontrol release ID | mslotd scontrol update JobId=ID FIELD=VALUE";
    let (reference, action) = match args.action.to_ascii_lowercase().as_str() {
        "show" if args.arguments.len() == 2 && args.arguments[0].eq_ignore_ascii_case("job") => {
            let selection = crate::command::job_reference::resolve(&config, &args.arguments[1])?;
            for job in crate::command::job_reference::load(&config, &selection)? {
                show::run_show_job(&config, &job)?;
            }
            return Ok(());
        }
        "hold" | "release" if args.arguments.len() == 1 => (
            args.arguments[0].as_str(),
            if args.action.eq_ignore_ascii_case("hold") {
                super::control::Action::Hold
            } else {
                super::control::Action::Release
            },
        ),
        "update" => {
            let (position, reference) = args
                .arguments
                .iter()
                .enumerate()
                .find_map(|(i, value)| {
                    let (key, value) = value.split_once('=')?;
                    key.eq_ignore_ascii_case("JobId").then_some((i, value))
                })
                .ok_or(syntax)?;
            let updates = args
                .arguments
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != position)
                .map(|(_, value)| value.clone())
                .collect::<Vec<_>>();
            (
                reference,
                super::control::Action::Update(update::Update::parse(&updates)?),
            )
        }
        _ => return Err(MslotdError::from(syntax)),
    };
    super::control::run(&config, reference, action)
}
