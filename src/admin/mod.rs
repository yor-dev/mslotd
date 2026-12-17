use std::path::{Path, PathBuf};

use crate::app::config::RuntimePaths;
use crate::app::error::Result;
use crate::proto::ipc::{Request, send_request};

mod settings;
mod uninstall;
mod update;

pub(crate) use settings::config;
pub(crate) use uninstall::uninstall;
pub(crate) use update::update;

fn install_root(binary: &Path, command: &str) -> Result<PathBuf> {
    let bin = binary
        .parent()
        .ok_or("cannot determine the directory containing the running binary")?;
    let root = bin
        .parent()
        .ok_or("cannot determine the install root of the running binary")?;
    if bin.file_name().and_then(|name| name.to_str()) != Some("bin") {
        return Err(format!(
            "{command} requires an installed binary at <root>/bin/mslotd; this binary is at {}",
            binary.display()
        )
        .into());
    }
    Ok(root.to_path_buf())
}

fn daemon_running(paths: &RuntimePaths) -> bool {
    send_request(paths, &Request::Config).is_ok()
}
