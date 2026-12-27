use std::fs;
use std::os::unix::fs::PermissionsExt;

use crate::app::config::{RuntimePaths, home_dir};
use crate::app::error::Result;
use crate::command::args::ServiceAction;

mod definition;
mod drain;
#[cfg(target_os = "macos")]
mod launchd;
#[cfg(not(target_os = "macos"))]
mod supervisor;
#[cfg(not(target_os = "macos"))]
mod systemd;

#[cfg(target_os = "macos")]
use launchd as platform;
#[cfg(not(target_os = "macos"))]
use systemd as platform;

pub(crate) use drain::cancel_unfinished;
#[cfg(not(target_os = "macos"))]
pub(crate) use supervisor::supervise;

pub(crate) fn run(action: ServiceAction) -> Result<()> {
    reject_environment("mslotd service")?;
    match action {
        ServiceAction::Start => start(),
        ServiceAction::Stop => stop(),
    }
}

pub(crate) fn reject_environment(command: &str) -> Result<()> {
    let configured = ["MSLOTD_ROOT", "MSLOTD_CONFIG"]
        .into_iter()
        .filter(|name| std::env::var_os(name).is_some())
        .collect::<Vec<_>>();
    if configured.is_empty() {
        return Ok(());
    }
    Err(format!(
        "{command} does not accept {}; run `unset MSLOTD_ROOT MSLOTD_CONFIG` and retry",
        configured.join(", ")
    )
    .into())
}

pub(crate) fn loaded_binary() -> Result<Option<std::path::PathBuf>> {
    platform::loaded_binary()
}

pub(crate) fn is_registered() -> Result<bool> {
    let definition = platform::definition_path(&home_dir()?);
    if platform::starts_at_login() && definition.exists() {
        return Ok(true);
    }
    Ok(platform::loaded_binary()?.is_some())
}

pub(crate) fn ensure_owned() -> Result<()> {
    let binary = std::env::current_exe()?.canonicalize()?;
    ensure_owned_binary(&binary)
}

fn ensure_owned_binary(binary: &std::path::Path) -> Result<()> {
    let definition = platform::definition_path(&home_dir()?);
    let Some(registered) = platform::registered_binary(&definition)? else {
        return Ok(());
    };
    if same_binary(&registered, binary) {
        return Ok(());
    }
    Err(format!(
        "mslotd service is registered with {}; this binary is {}; nothing was stopped. Run `{} service stop` before using this binary's service commands",
        registered.display(),
        binary.display(),
        registered.display()
    )
    .into())
}

fn same_binary(registered: &std::path::Path, binary: &std::path::Path) -> bool {
    registered == binary
        || std::fs::canonicalize(registered).is_ok_and(|registered| registered == binary)
}

pub(crate) fn start() -> Result<()> {
    let binary = std::env::current_exe()?.canonicalize()?;
    start_with_binary(&binary)
}

pub(crate) fn start_with_binary(binary: &std::path::Path) -> Result<()> {
    ensure_owned_binary(binary)?;
    let definition = platform::definition_path(&home_dir()?);
    let paths = RuntimePaths::load()?;
    let root = paths.root();
    fs::create_dir_all(root)?;
    fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
    platform::stop(&definition)?;
    definition::remove(&definition)?;
    definition::write(&definition, &platform::render(binary, root))?;
    platform::start(&definition)?;
    println!("mslotd service started.");
    Ok(())
}

pub(crate) fn stop() -> Result<()> {
    ensure_owned()?;
    let definition = platform::definition_path(&home_dir()?);
    let registered = definition.exists();
    let stopped = platform::stop(&definition)?;
    definition::remove(&definition)?;
    platform::reload();
    if stopped || registered {
        println!("mslotd service stopped.");
    } else {
        println!("mslotd service is not registered.");
    }
    Ok(())
}
