use std::process::Command;

use crate::admin::{daemon_running, install_root};
use crate::app::config::RuntimePaths;
use crate::app::error::Result;
use crate::service;

const REPOSITORY: &str = env!("CARGO_PKG_REPOSITORY");

pub(crate) fn update() -> Result<()> {
    service::reject_environment("mslotd update")?;
    let binary = std::env::current_exe()?.canonicalize()?;
    let root = install_root(&binary, "mslotd update")?;
    let loaded = service::loaded_binary()?;
    let registered = service::is_registered()?;
    if registered {
        service::ensure_owned()?;
    }
    if loaded.is_none() && daemon_running(&RuntimePaths::load()?) {
        return Err(
            "a daemon is running without a service registration; stop it first, then run `mslotd update` again"
                .into(),
        );
    }
    println!("Building mslotd from {REPOSITORY}.");
    let status = Command::new("cargo")
        .args([
            "install", "--git", REPOSITORY, "--locked", "--force", "--root",
        ])
        .arg(&root)
        .status()
        .map_err(|error| {
            format!("could not run cargo: {error}; the current binary and service are unchanged")
        })?;
    if !status.success() {
        return Err(format!(
            "cargo install failed ({status}); the current binary and service are unchanged"
        )
        .into());
    }
    if registered {
        service::start_with_binary(&binary)?;
    }
    println!("mslotd updated at {}.", binary.display());
    if !registered {
        println!("Start it with `mslotd service start` or `mslotd daemon`.");
    }
    Ok(())
}
