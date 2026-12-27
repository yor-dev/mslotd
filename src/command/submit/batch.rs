use std::ffi::OsString;
use std::fs;

use clap::{Args, FromArgMatches};

use crate::app::error::{MslotdError, Result};
use crate::command::args::SbatchArgs;
use crate::util::env::parse_env_flag;

pub(super) fn resolve_batch_source(
    args: SbatchArgs,
) -> Result<(SbatchArgs, String, String, Option<String>)> {
    args.resources.validate_chdir()?;
    let source_script = args
        .script
        .as_deref()
        .map(|script| resolve_script(script, args.resources.chdir.as_deref()))
        .transpose()?;
    let (name, body, command) = if let Some(wrap) = &args.wrap {
        (
            "wrap".into(),
            format!("#!/bin/sh\n{wrap}\n"),
            Some("(null)".into()),
        )
    } else {
        let script = args.script.as_ref().ok_or("script is required")?;
        let body = fs::read_to_string(source_script.as_ref().ok_or("missing source script")?)?;
        if body.contains('\0') || body.contains("\r\n") {
            return Err(format!(
                "{}: batch script must be text with Unix line endings",
                script.display()
            )
            .into());
        }
        if !body.starts_with("#!") {
            return Err(format!(
                "{}: batch script must start with a shebang (#!)",
                script.display()
            )
            .into());
        }
        (
            script
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("script.sh")
                .to_string(),
            body,
            None,
        )
    };
    let parser = SbatchArgs::augment_args(clap::Command::new("sbatch")).args_override_self(true);
    let mut tokens = vec![OsString::from("sbatch")];
    if let Some(script) = &args.script {
        for (index, line) in body.lines().enumerate() {
            let line = line.trim();
            let Some(directive) = line.strip_prefix("#SBATCH") else {
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                break;
            };
            let directive = directive.trim();
            let context = || format!("{}:{}", script.display(), index + 1);
            let words = shlex::split(directive).ok_or_else(|| {
                MslotdError::from(format!(
                    "{}: invalid #SBATCH quoting {directive}",
                    context()
                ))
            })?;
            let matches = parser
                .clone()
                .try_get_matches_from(
                    std::iter::once(OsString::from("sbatch"))
                        .chain(words.iter().map(OsString::from))
                        .chain(std::iter::once(script.as_os_str().to_owned())),
                )
                .map_err(|error| {
                    if matches!(
                        error.kind(),
                        clap::error::ErrorKind::UnknownArgument
                            | clap::error::ErrorKind::DisplayHelp
                            | clap::error::ErrorKind::DisplayVersion
                    ) {
                        format!("{}: unsupported #SBATCH option {directive}", context())
                    } else {
                        let message = error.to_string();
                        let reason = message
                            .lines()
                            .next()
                            .unwrap_or_default()
                            .trim_start_matches("error: ");
                        format!(
                            "{}: invalid #SBATCH option {directive}: {reason}",
                            context()
                        )
                    }
                })?;
            if matches.get_one::<std::path::PathBuf>("script") != Some(script)
                || matches.get_many::<String>("script_args").is_some()
            {
                return Err(format!(
                    "{}: invalid #SBATCH option {directive}: unexpected positional argument",
                    context()
                )
                .into());
            }
            tokens.extend(words.into_iter().map(OsString::from));
        }
    }
    let mut accepted_environment = Vec::new();
    for arg in parser.get_arguments() {
        let Some(long) = arg.get_long() else {
            continue;
        };
        let env = match long {
            "array" => "SBATCH_ARRAY_INX".into(),
            "mem" => "SBATCH_MEM_PER_NODE".into(),
            "time" => "SBATCH_TIMELIMIT".into(),
            "ntasks" | "cpus-per-task" => continue,
            "job-name" | "partition" | "gpus" | "gres" | "constraint" | "output" | "error"
            | "open-mode" | "export" | "exclusive" | "requeue" | "no-requeue" | "wait" => {
                format!("SBATCH_{}", long.replace('-', "_").to_ascii_uppercase())
            }
            _ => continue,
        };
        accepted_environment.push(env.clone());
        let Some(value) = std::env::var_os(env) else {
            continue;
        };
        if long == "exclusive" && !value.is_empty() {
            return Err(
                "SBATCH_EXCLUSIVE requires an empty value; user/mcs/topo policies are unsupported"
                    .into(),
            );
        }
        if arg.get_action().takes_values() {
            tokens.extend([OsString::from(format!("--{long}")), value]);
        } else {
            tokens.push(format!("--{long}={}", parse_env_flag(&value.to_string_lossy())).into());
        }
    }
    if let Some((key, _)) = std::env::vars().find(|(key, _)| {
        key.starts_with("SBATCH_")
            && !accepted_environment.contains(key)
            && crate::command::slurm_environment::documented("sbatch", key)
    }) {
        return Err(format!("unsupported environment option: {key}").into());
    }
    tokens.extend(args.cli_args);
    let parser = parser.mut_args(|arg| {
        if matches!(arg.get_action(), clap::ArgAction::SetTrue) {
            arg.num_args(0..=1)
                .require_equals(true)
                .default_missing_value("true")
        } else {
            arg
        }
    });
    let matches = parser
        .try_get_matches_from(tokens)
        .map_err(|error| error.to_string())?;
    let args = SbatchArgs::from_arg_matches(&matches).map_err(|error| error.to_string())?;
    let command = if args.script.is_some() {
        Some(super::shell::shell_join(
            &std::iter::once(
                source_script
                    .as_ref()
                    .ok_or("missing source script")?
                    .to_string_lossy()
                    .into_owned(),
            )
            .chain(args.script_args.iter().cloned())
            .collect::<Vec<_>>(),
        ))
    } else {
        command
    };
    Ok((args, name, body, command))
}

fn resolve_script(
    script: &std::path::Path,
    chdir: Option<&std::path::Path>,
) -> Result<std::path::PathBuf> {
    let cwd = std::env::current_dir()?.join(chdir.unwrap_or(std::path::Path::new("")));
    let candidate = cwd.join(script);
    if candidate.is_file() || script.is_absolute() || script.starts_with(".") {
        return Ok(candidate);
    }
    if let Some(path) = std::env::var_os("PATH") {
        for directory in std::env::split_paths(&path) {
            let candidate = cwd.join(directory).join(script);
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    Ok(candidate)
}
