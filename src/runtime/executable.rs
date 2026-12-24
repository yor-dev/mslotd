use crate::app::error::Result;
use std::os::unix::process::CommandExt;
use std::process::Command;

pub(crate) fn command() -> Result<Command> {
    #[cfg(test)]
    let path = std::env::current_exe()?
        .ancestors()
        .skip(1)
        .map(|directory| directory.join("mslotd"))
        .find(|path| path.is_file())
        .ok_or("mslotd binary not found; run `cargo build` first")?;
    #[cfg(all(not(test), target_os = "linux"))]
    let path = std::path::PathBuf::from("/proc/self/exe");
    #[cfg(all(not(test), target_os = "macos"))]
    let path = std::env::current_exe()?;
    let mut command = Command::new(path);
    command.arg0("mslotd");
    Ok(command)
}
