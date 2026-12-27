use std::fs;
use std::io;

use crate::app::config::{
    AppConfig, RuntimePaths, config_file_path, edited_setting, validate_setting,
    validate_setting_name,
};
use crate::app::error::Result;
use crate::command::args::ConfigAction;
use crate::proto::ipc::{Request, Response, send_request, send_request_until};
use crate::service;

pub(crate) fn config(action: Option<ConfigAction>) -> Result<()> {
    match action {
        None => show(),
        Some(ConfigAction::Set { entry }) => set(&entry),
        Some(ConfigAction::Unset { name }) => unset(&name),
    }
}

fn show() -> Result<()> {
    let path = config_file_path()?;
    println!("configuration file: {}", path.display());
    match fs::read_to_string(&path) {
        Ok(contents) => {
            let mut printed = false;
            for line in contents.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                println!("  {line}");
                printed = true;
            }
            if !printed {
                println!("  (no settings)");
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => println!("  (file not found)"),
        Err(error) => println!("  (cannot read: {error})"),
    }
    match RuntimePaths::load() {
        Ok(paths) => match send_request(&paths, &Request::Config) {
            Ok(Response::Config { config }) => print_daemon(&config),
            Ok(Response::Error { message }) => println!("{message}"),
            Ok(other) => println!("unexpected configuration response: {other:?}"),
            Err(error) => println!("{error}"),
        },
        Err(error) => println!("{error}"),
    }
    Ok(())
}

fn print_daemon(config: &AppConfig) {
    println!("daemon values:");
    println!("  MSLOTD_MESSAGE_TIMEOUT={}", config.message_timeout_secs);
    println!("  MSLOTD_PRIORITY_TYPE={}", config.priority.kind);
    println!("  MSLOTD_PRIORITY_MAX_AGE={}", config.priority.max_age);
    println!("  MSLOTD_PRIORITY_WEIGHT_AGE={}", config.priority.age);
    println!(
        "  MSLOTD_PRIORITY_WEIGHT_FAIRSHARE={}",
        config.priority.fairshare
    );
    println!(
        "  MSLOTD_PRIORITY_WEIGHT_JOB_SIZE={}",
        config.priority.job_size
    );
    println!(
        "  MSLOTD_PRIORITY_WEIGHT_PARTITION={}",
        config.priority.partition
    );
    println!("  MSLOTD_PRIORITY_WEIGHT_QOS={}", config.priority.qos);
    println!("  MSLOTD_ROOT={}", config.root().display());
    println!("  MSLOTD_CPU_COUNT={}", config.total_cpus);
    println!("  MSLOTD_MEMORY_MB={}", config.total_memory_mb);
    println!("  MSLOTD_GPU_COUNT={}", config.total_gpus);
    println!("  MSLOTD_GPU_MODEL={}", config.gpu_model);
    println!("  MSLOTD_SHARDS_PER_GPU={}", config.shards_per_gpu);
    println!("  MSLOTD_NODE_NAME={}", config.hostname);
    println!(
        "  MSLOTD_CPU_PARTITIONS={}",
        config.cpu_partitions().join(",")
    );
    println!(
        "  MSLOTD_GPU_PARTITIONS={}",
        config.gpu_partitions().join(",")
    );
    println!(
        "  MSLOTD_FEATURES={}",
        config.format_features(config.default_partition())
    );
    println!(
        "  MSLOTD_NOTIFY_CMD={}",
        config.notify_command.as_deref().unwrap_or("")
    );
    if let Some(reason) = &config.unavailable_reason {
        println!("node unavailable: {reason}");
    }
    if let Some(reason) = &config.gpu_error {
        println!("GPU partitions unavailable: {reason}");
    }
}

fn set(entry: &str) -> Result<()> {
    let (name, value) = entry
        .split_once('=')
        .ok_or("expected NAME=VALUE, for example MSLOTD_CPU_COUNT=8")?;
    let (name, value) = (name.trim(), value.trim());
    validate_setting(name, value)?;
    apply(name, Some(value))
}

fn unset(name: &str) -> Result<()> {
    validate_setting_name(name)?;
    apply(name, None)
}

fn apply(name: &str, value: Option<&str>) -> Result<()> {
    service::reject_environment("mslotd config")?;
    let path = config_file_path()?;
    let previous = match fs::read_to_string(&path) {
        Ok(contents) => Some(contents),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let Some(updated) = edited_setting(previous.as_deref().unwrap_or_default(), name, value) else {
        match value {
            Some(value) => println!("{name}={value} is already set in {}.", path.display()),
            None => println!("{name} is not set in {}.", path.display()),
        }
        return Ok(());
    };
    let registered = service::is_registered()?;
    if registered {
        service::ensure_owned()?;
    }
    crate::util::write_atomic(&path, &updated)?;
    if registered && let Err(error) = restart() {
        let restored = match previous {
            Some(contents) => crate::util::write_atomic(&path, &contents),
            None => fs::remove_file(&path).map_err(Into::into),
        };
        if let Err(restore) = restored {
            return Err(format!("{error}. Failed to restore {}: {restore}", path.display()).into());
        }
        if let Err(recovery) = restart() {
            return Err(format!(
                "{error}. Restored {} but service recovery failed: {recovery}",
                path.display()
            )
            .into());
        }
        return Err(format!("{error}. Restored the previous configuration and service.").into());
    }
    match value {
        Some(value) => println!("{name}={value} is set in {}.", path.display()),
        None => println!("{name} is removed from {}.", path.display()),
    }
    if !registered {
        println!("mslotd service is not registered; restart `mslotd daemon` to apply the change.");
    }
    Ok(())
}

fn restart() -> Result<()> {
    use std::time::{Duration, Instant};
    service::start()?;
    let deadline = Instant::now() + Duration::from_secs(5);
    match send_request_until(&RuntimePaths::load()?, &Request::Config, deadline)? {
        Response::Config { .. } => Ok(()),
        Response::Error { message } => Err(message.into()),
        _ => Err("unexpected response from restarted daemon".into()),
    }
}
