use std::fs;
use std::io;
use std::path::Path;

use crate::app::error::Result;

pub(crate) fn write_atomic(path: &Path, content: &str) -> Result<()> {
    let parent = path
        .parent()
        .ok_or("destination file has no parent directory")?;
    fs::create_dir_all(parent)?;
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("destination file name is not valid UTF-8")?;
    let temporary = path.with_file_name(format!(".{name}.tmp.{}", std::process::id()));
    let result = fs::write(&temporary, content).and_then(|()| fs::rename(&temporary, path));
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result.map_err(|error: io::Error| format!("could not write {}: {error}", path.display()).into())
}
