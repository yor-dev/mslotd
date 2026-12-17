use crate::app::error::Result;
use std::os::unix::process::CommandExt;
use std::process::Command;

pub(crate) fn command() -> Result<Command> {
    #[cfg(test)]
    let path = std::env::current_exe()?
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("mslotd");
    #[cfg(all(not(test), target_os = "linux"))]
    let path = std::path::PathBuf::from("/proc/self/exe");
    #[cfg(all(not(test), target_os = "macos"))]
    let path = std::env::current_exe()?;
    let mut command = Command::new(path);
    command.arg0("mslotd");
    Ok(command)
}
