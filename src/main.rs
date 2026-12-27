mod admin;
mod app;
mod command;
mod format;
mod model;
mod proto;
mod runtime;
mod service;
mod store;
mod submit;
mod util;

use std::ffi::OsString;

use crate::app::error::Result;

fn main() {
    if let Err(error) = run() {
        match error {
            crate::app::error::MslotdError::Exit(code) => std::process::exit(code),
            other => {
                eprintln!("error: {other}");
                std::process::exit(1);
            }
        }
    }
}

fn run() -> Result<()> {
    let argv: Vec<OsString> = std::env::args_os().collect();
    runtime::keeper::ownership::prepare(&argv)?;
    if argv.get(1).is_some_and(|a| a == "__task") {
        return runtime::keeper::run_task(&argv);
    }
    if argv.get(1).is_some_and(|a| a == "__job_worker") {
        return runtime::keeper::ownership::worker(&argv);
    }
    if argv.get(1).is_some_and(|arg| arg == "__wait-lock") {
        use std::os::fd::AsRawFd;
        let directory = std::path::Path::new(argv.get(2).ok_or("missing lock directory")?);
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(directory.join("keeper.lock"))?;
        if unsafe { nix::libc::flock(file.as_raw_fd(), nix::libc::LOCK_EX) } < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        return Ok(());
    }
    if argv.get(1).is_some_and(|arg| arg == "__attached") {
        return runtime::attached::internal(&argv);
    }
    if argv.get(1).is_some_and(|arg| arg == "__keeper") {
        return runtime::keeper::internal(&argv);
    }
    #[cfg(not(target_os = "macos"))]
    if argv.get(1).is_some_and(|arg| arg == "__supervise") {
        return service::supervise();
    }
    let cli = crate::command::cli::parse(argv);
    cli.run()
}
