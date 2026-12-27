use std::ffi::OsString;

use crate::app::config::AppConfig;
use crate::app::error::Result;
use crate::command::args::Commands;
use crate::command::handlers;
use crate::command::submit::{run_salloc, run_sbatch, run_srun};
use crate::runtime::daemon;
#[cfg(test)]
use crate::util::time::{format_duration_secs, format_timestamp};

pub use crate::command::args::Cli;

impl Cli {
    pub fn run(self) -> Result<()> {
        if matches!(
            &self.command,
            Commands::Sacct(_) | Commands::Squeue(_) | Commands::Sinfo(_)
        ) || matches!(&self.command, Commands::Scontrol(args) if args.action.eq_ignore_ascii_case("show"))
            || matches!(&self.command, Commands::Config(args) if args.action.is_none())
        {
            unsafe {
                nix::libc::signal(nix::libc::SIGPIPE, nix::libc::SIG_DFL);
            }
        }
        if matches!(self.command, Commands::Daemon) {
            return daemon::run(AppConfig::load()?);
        }
        match self.command {
            Commands::Daemon => unreachable!(),
            Commands::Service(args) => return crate::service::run(args.action),
            Commands::Update => return crate::admin::update(),
            Commands::Config(args) => return crate::admin::config(args.action),
            Commands::Uninstall(args) => return crate::admin::uninstall(args),
            _ => {}
        }
        let paths = crate::app::config::RuntimePaths::load()?;
        let mut config =
            match crate::proto::ipc::send_request(&paths, &crate::proto::ipc::Request::Config)? {
                crate::proto::ipc::Response::Config { config } => *config,
                crate::proto::ipc::Response::Error { message } => return Err(message.into()),
                _ => return Err("unexpected configuration response".into()),
            };
        config.paths.message_timeout_secs = paths.message_timeout_secs;
        match self.command {
            Commands::Daemon
            | Commands::Service(_)
            | Commands::Update
            | Commands::Config(_)
            | Commands::Uninstall(_) => unreachable!(),
            Commands::Sbatch(args) => run_sbatch(config, args),
            Commands::Srun(args) => run_srun(config, args),
            Commands::Salloc(args) => run_salloc(config, args),
            Commands::Scontrol(args) => handlers::run_scontrol(config, args),
            Commands::Squeue(args) => handlers::run_squeue(config, args),
            Commands::Sacct(args) => handlers::run_sacct(config, args),
            Commands::Scancel(args) => handlers::run_scancel(config, args),
            Commands::Sinfo(args) => handlers::run_sinfo(config, args),
        }
    }
}

pub fn parse(argv: Vec<OsString>) -> Cli {
    use clap::{CommandFactory, FromArgMatches};
    let command = Cli::command().mut_subcommands(|command| {
        let name = command.get_name().to_string();
        command.mut_args(|arg| {
            let env = match (name.as_str(), arg.get_long()) {
                ("srun", Some("exact")) => Some("SLURM_EXACT".into()),
                ("srun", Some("overlap")) => Some("SLURM_OVERLAP".into()),
                ("srun", Some("ntasks")) => Some("SLURM_NTASKS".into()),
                ("srun", Some("cpus-per-task")) => Some("SLURM_CPUS_PER_TASK".into()),
                ("srun", Some("mem")) if std::env::var_os("SLURM_JOB_ID").is_none() => {
                    Some("SLURM_MEM_PER_NODE".into())
                }
                ("srun", Some("time")) => Some("SLURM_TIMELIMIT".into()),
                ("srun", Some("label")) => Some("SLURM_LABELIO".into()),
                ("srun", Some("unbuffered")) => Some("SLURM_UNBUFFEREDIO".into()),
                ("srun", Some("chdir")) => Some("SLURM_WORKING_DIR".into()),
                ("srun", Some("output" | "error" | "input")) => Some(format!(
                    "SRUN_{}",
                    arg.get_long().unwrap().to_ascii_uppercase()
                )),
                ("srun", Some("partition" | "gpus" | "gres" | "constraint" | "job-name"))
                    if std::env::var_os("SLURM_JOB_ID").is_none() =>
                {
                    Some(format!(
                        "SLURM_{}",
                        arg.get_long()
                            .unwrap()
                            .replace('-', "_")
                            .to_ascii_uppercase()
                    ))
                }
                ("salloc", Some("mem")) => Some("SALLOC_MEM_PER_NODE".into()),
                ("salloc", Some("time")) => Some("SALLOC_TIMELIMIT".into()),
                ("salloc", Some("partition" | "gpus" | "gres" | "constraint")) => Some(format!(
                    "SALLOC_{}",
                    arg.get_long().unwrap().to_ascii_uppercase()
                )),
                ("squeue", Some("name")) => Some("SQUEUE_NAMES".into()),
                ("squeue", Some("user")) => Some("SQUEUE_USERS".into()),
                ("squeue", Some("all" | "array" | "partition" | "states" | "sort" | "format")) => {
                    Some(format!(
                        "SQUEUE_{}",
                        arg.get_long().unwrap().to_ascii_uppercase()
                    ))
                }
                ("sinfo", Some("partition" | "format")) => Some(format!(
                    "SINFO_{}",
                    arg.get_long().unwrap().to_ascii_uppercase()
                )),
                ("sacct", Some("format")) => Some("SACCT_FORMAT".into()),
                _ => None,
            };
            if let Some(env) = env {
                if matches!(arg.get_action(), clap::ArgAction::SetTrue) {
                    arg.value_parser(super::slurm_environment::FlagParser)
                        .env(env)
                } else {
                    arg.env(env)
                }
            } else {
                arg
            }
        })
    });
    if let Some(name) = argv.get(1).and_then(|s| s.to_str())
        && let Some(subcommand) = command.find_subcommand(name)
        && let Err(error) = super::slurm_environment::validate(name, subcommand)
    {
        exit_parse(
            command
                .clone()
                .error(clap::error::ErrorKind::InvalidValue, error.to_string()),
        );
    }

    let matches = command
        .try_get_matches_from(&argv)
        .unwrap_or_else(|e| exit_parse(e));
    let mut cli = Cli::from_arg_matches(&matches).unwrap_or_else(|error| exit_parse(error));
    if let Commands::Sbatch(args) = &mut cli.command {
        args.cli_args = argv.into_iter().skip(2).collect();
    }
    cli
}

fn exit_parse(error: clap::Error) -> ! {
    let code = if error.exit_code() == 0 { 0 } else { 1 };
    let _ = error.print();
    std::process::exit(code)
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::{format_duration_secs, format_timestamp};
    use crate::app::config::AppConfig;
    use crate::command::args::{
        CORE_RESOURCE_LONG_FLAGS, Cli, ResourceArgs, SUPPORTED_ROOT_COMMANDS,
        SUPPORTED_USER_COMMANDS,
    };
    use crate::util::env::resolve_export_spec;
    use crate::util::signals::parse_signal_name;
    use crate::util::time::now_ts;
    use crate::util::time::parse_begin_time;
    use crate::util::time::parse_time_filter;

    #[test]
    fn commands_and_arguments_have_help() {
        fn check(command: &clap::Command) {
            let name = command.get_name();
            assert!(command.get_about().is_some(), "{name} has no description");
            for arg in command.get_arguments() {
                assert!(
                    arg.get_help().is_some(),
                    "{name} {} has no help",
                    arg.get_id()
                );
            }
            for subcommand in command.get_subcommands() {
                check(subcommand);
            }
        }
        check(&Cli::command());
    }

    #[test]
    fn phase0_supported_commands_are_explicitly_fixed() {
        let command = Cli::command();
        let names = command
            .get_subcommands()
            .map(|subcommand| subcommand.get_name())
            .collect::<Vec<_>>();
        assert_eq!(names, SUPPORTED_ROOT_COMMANDS);

        let user_commands = names
            .iter()
            .copied()
            .filter(|name| !matches!(*name, "daemon" | "service"))
            .collect::<Vec<_>>();
        assert_eq!(user_commands, SUPPORTED_USER_COMMANDS);
    }

    #[test]
    fn phase0_core_resource_flags_are_shared_across_submission_commands() {
        let command = Cli::command();
        for subcommand_name in ["sbatch", "srun", "salloc"] {
            let subcommand = command
                .get_subcommands()
                .find(|subcommand| subcommand.get_name() == subcommand_name)
                .expect("subcommand exists");
            let option_names = subcommand
                .get_arguments()
                .filter_map(|argument| argument.get_long())
                .collect::<Vec<_>>();
            for flag in CORE_RESOURCE_LONG_FLAGS {
                assert!(
                    option_names.contains(flag),
                    "{subcommand_name} is missing shared resource flag --{flag}"
                );
            }
        }
    }

    #[test]
    fn phase0_resource_model_uses_one_shared_defaulting_path() {
        let config = AppConfig::load().unwrap();
        let args = ResourceArgs {
            job_name: Some("demo".to_string()),
            partition: Some(config.default_partition().to_string()),
            cpus_per_task: Some(crate::model::cpu::Cpu::whole(4)),
            ntasks: Some(2),
            mem: Some("2G".to_string()),
            time: Some("00:30:00".to_string()),
            gpus: Some(0),
            gres: None,
            chdir: Some("/tmp".into()),
            constraint: None,
        };

        let resolved = args.resolve(&config).expect("resource args resolve");
        assert_eq!(resolved.job_name.as_deref(), Some("demo"));
        assert_eq!(resolved.partition, config.default_partition());
        assert_eq!(resolved.cwd, "/tmp");
        assert_eq!(resolved.requested_cpus, crate::model::cpu::Cpu::whole(4));
        assert_eq!(resolved.requested_tasks, 2);
        assert_eq!(resolved.requested_memory_mb, 2048);
        assert_eq!(resolved.requested_gpus, 0);
        assert_eq!(resolved.time_limit_secs, Some(1800));
    }

    #[test]
    fn phase3_constraint_is_shared_and_validated() {
        let config = AppConfig::load().unwrap();
        let args = ResourceArgs {
            job_name: None,
            partition: Some(config.default_partition().to_string()),
            cpus_per_task: None,
            ntasks: None,
            mem: None,
            time: None,
            gpus: None,
            gres: None,
            chdir: None,
            constraint: Some("cpu".to_string()),
        };
        let resolved = args.resolve(&config).expect("resource args resolve");
        assert_eq!(resolved.constraint.as_deref(), Some("cpu"));
    }

    #[test]
    fn phase4_begin_time_supports_now_offset() {
        let before = now_ts();
        let begin = parse_begin_time("now+10minutes").expect("begin time");
        let after = now_ts();
        assert!(begin >= before + 600);
        assert!(begin <= after + 600);
    }

    #[test]
    fn parses_date_only_time_filter() {
        assert_eq!(
            format_timestamp(parse_time_filter("1970-01-02").expect("parse date")),
            "1970-01-02T00:00:00"
        );
    }

    #[test]
    fn parses_full_timestamp_time_filter() {
        assert_eq!(
            format_timestamp(parse_time_filter("1970-01-02T03:04:05").expect("parse datetime")),
            "1970-01-02T03:04:05"
        );
    }

    #[test]
    fn formats_timestamp_and_duration() {
        assert_eq!(
            format_timestamp(parse_time_filter("1970-01-02T03:04:05").unwrap()),
            "1970-01-02T03:04:05"
        );
        assert_eq!(format_duration_secs(3_661), "01:01:01");
    }

    #[test]
    fn phase2_export_spec_none_clears_seed_values() {
        let resolved = resolve_export_spec("NIL", &[("KEEP".to_string(), "value".to_string())])
            .expect("resolve export");
        assert!(resolved.is_empty());
    }

    #[test]
    fn phase2_signal_parser_accepts_signal_names_and_numbers() {
        assert_eq!(
            parse_signal_name("SIGTERM").expect("named signal"),
            parse_signal_name("TERM").expect("canonical signal")
        );
        assert_eq!(parse_signal_name("15").expect("numeric signal"), 15);
    }
}
