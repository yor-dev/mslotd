use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::Path;
use std::process::Command;

use crate::admin::{daemon_running, install_root};
use crate::app::config::{RuntimePaths, config_file_path, home_dir};
use crate::app::error::Result;
use crate::command::args::UninstallArgs;
use crate::model::job::JobRecord;
use crate::service;

pub(crate) fn uninstall(args: UninstallArgs) -> Result<()> {
    service::reject_environment("mslotd uninstall")?;
    let binary = std::env::current_exe()?.canonicalize()?;
    let root = install_root(&binary, "mslotd uninstall")?;
    let paths = RuntimePaths::load()?;
    let loaded = service::loaded_binary()?;
    let registered = service::is_registered()?;
    if registered {
        service::ensure_owned()?;
    }
    if loaded.is_none() && daemon_running(&paths) {
        return Err(
            "a daemon is running without a service registration; stop it first, then run `mslotd uninstall` again; nothing was removed"
                .into(),
        );
    }
    service::cancel_unfinished(&paths, |jobs| confirm(jobs, args.yes))?;
    service::stop()?;
    remove_binary(&root, &binary)?;
    if args.purge {
        purge(&paths)?;
    }
    println!("mslotd uninstalled.");
    Ok(())
}

fn confirm(jobs: &[JobRecord], yes: bool) -> Result<()> {
    println!("unfinished jobs:");
    for job in jobs {
        println!("  {:>6}  {:<10}  {}", job.id, job.state.as_str(), job.name);
    }
    if yes {
        return Ok(());
    }
    if !io::stdin().is_terminal() {
        return Err(
            "unfinished jobs remain and stdin is not a terminal; run `mslotd uninstall --yes` to cancel them (nothing was removed)"
                .into(),
        );
    }
    print!("Cancel these jobs and uninstall mslotd? [y/N] ");
    io::stdout().flush()?;
    let mut answer = String::new();
    io::stdin().read_line(&mut answer)?;
    if !matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
        return Err("uninstall aborted; no jobs were cancelled".into());
    }
    Ok(())
}

fn remove_binary(root: &Path, binary: &Path) -> Result<()> {
    match Command::new("cargo")
        .args(["uninstall", "--root"])
        .arg(root)
        .arg("mslotd")
        .status()
    {
        Ok(status) if status.success() => {}
        Ok(status) => eprintln!(
            "warning: cargo uninstall failed ({status}); removing {} directly",
            binary.display()
        ),
        Err(error) => eprintln!(
            "warning: could not run cargo ({error}); removing {} directly",
            binary.display()
        ),
    }
    match fs::remove_file(binary) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("could not remove {}: {error}", binary.display()).into()),
    }
}

fn purge(paths: &RuntimePaths) -> Result<()> {
    let root = paths.root();
    let home = home_dir()?;
    if root == Path::new("/") || home.starts_with(root) {
        return Err(format!("refusing to remove {}", root.display()).into());
    }
    match fs::remove_dir_all(root) {
        Ok(()) => println!("Removed the runtime directory {}.", root.display()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("could not remove {}: {error}", root.display()).into()),
    }
    let config = config_file_path()?;
    match fs::remove_file(&config) {
        Ok(()) => println!("Removed {}.", config.display()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("could not remove {}: {error}", config.display()).into()),
    }
    Ok(())
}
