use std::fs;
use std::io;

use crate::app::config::{
    AppConfig, RuntimePaths, config_file_path, validate_setting, validate_setting_name,
    write_setting,
};
use crate::app::error::Result;
use crate::command::args::ConfigAction;
use crate::proto::ipc::{Request, Response, send_request};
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
    println!("  MSLOTD_ROOT={}", config.root().display());
    println!("  MSLOTD_CPU_COUNT={}", config.total_cpus);
    println!("  MSLOTD_MEMORY_MB={}", config.total_memory_mb);
    println!("  MSLOTD_GPU_COUNT={}", config.total_gpus);
    println!("  MSLOTD_GPU_MODEL={}", config.gpu_model);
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
    let changed = write_setting(&path, name, value)?;
    match value {
        Some(value) if changed => println!("{name}={value} is set in {}.", path.display()),
        Some(value) => println!("{name}={value} is already set in {}.", path.display()),
        None if changed => println!("{name} is removed from {}.", path.display()),
        None => println!("{name} is not set in {}.", path.display()),
    }
    if !changed {
        return Ok(());
    }
    if service::is_registered()? {
        service::start()?;
    } else {
        println!("mslotd service is not registered; restart `mslotd daemon` to apply the change.");
    }
    Ok(())
}
