use crate::app::config::AppConfig;
use crate::app::error::{MslotdError, Result};
use crate::command::args::SinfoArgs;
use crate::command::helpers::filter_partitions;
use crate::format::{SinfoField, parse_sinfo_fields, print_sinfo};
use crate::proto::ipc::{Request, Response, send_request};

pub(crate) fn run_sinfo(config: AppConfig, args: SinfoArgs) -> Result<()> {
    if args.reasons {
        if !args.noheader {
            println!("REASON NODELIST");
        }
        for reason in config.unavailable_reason.iter().chain(&config.gpu_error) {
            println!("{reason} {}", config.hostname);
        }
        return Ok(());
    }
    if args
        .named_format
        .as_ref()
        .is_some_and(|value| value.contains('%'))
    {
        return Err("percent format codes require -o/--format, not -O/--Format".into());
    }
    let format = args.format.as_deref().or(args.named_format.as_deref());
    let fields = if args.node && format.is_none() {
        if args.long {
            return Err("sinfo --Node --long requires topology reporting, which is unsupported; select fields with --format".into());
        }
        vec![
            SinfoField::Hostnames,
            SinfoField::Nodes,
            SinfoField::Partition,
            SinfoField::State,
        ]
    } else if args.format.as_ref().is_some_and(|s| !s.contains('%')) {
        Vec::new()
    } else {
        parse_sinfo_fields(format, args.long).map_err(MslotdError::from)?
    };
    match send_request(&config, &Request::NodeInfo)? {
        Response::NodeInfo { info } => {
            let partitions = filter_partitions(info.partitions, args.partitions.as_deref());
            if let Some(spec) = &args.format {
                crate::format::print_percent(
                    spec,
                    fields.iter().map(|f| f.header().to_string()).collect(),
                    partitions
                        .iter()
                        .map(|row| fields.iter().map(|f| f.render(&config, row)).collect()),
                    args.noheader,
                );
            } else if args.named_format.is_some() {
                crate::format::print_named(
                    fields.iter().map(|f| f.header().into()).collect(),
                    partitions.iter().map(|row| {
                        fields
                            .iter()
                            .map(|field| field.render(&config, row))
                            .collect()
                    }),
                    args.noheader,
                    // Slurm cuts columns at 20 characters, which would hide the shard counts.
                    !fields
                        .iter()
                        .any(|field| matches!(field, SinfoField::Gres | SinfoField::GresUsed)),
                );
            } else {
                print_sinfo(&config, &partitions, &fields, args.noheader);
            }
            Ok(())
        }
        Response::Error { message } => Err(MslotdError::from(message)),
        other => Err(MslotdError::from(format!(
            "unexpected response to sinfo: {other:?}"
        ))),
    }
}
