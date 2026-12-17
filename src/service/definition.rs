use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use crate::app::error::Result;

pub(super) fn write(path: &Path, content: &str) -> Result<()> {
    let parent = path
        .parent()
        .ok_or("service definition has no parent directory")?;
    fs::create_dir_all(parent)?;
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("service definition has an invalid file name")?;
    let temporary = path.with_file_name(format!(".{name}.tmp.{}", std::process::id()));
    let result = fs::write(&temporary, content).and_then(|()| fs::rename(&temporary, path));
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result.map_err(Into::into)
}

pub(super) fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}
