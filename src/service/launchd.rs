use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread::sleep;
use std::time::{Duration, Instant};

use crate::app::error::Result;

const UNLOAD_LIMIT: Duration = Duration::from_secs(10);
const UNLOAD_POLL_INTERVAL: Duration = Duration::from_millis(100);
const BOOTSTRAP_ATTEMPTS: u32 = 5;
const BOOTSTRAP_RETRY_INTERVAL: Duration = Duration::from_millis(200);

pub(super) fn starts_at_login() -> bool {
    true
}

pub(super) fn definition_path(home: &Path) -> PathBuf {
    home.join("Library/LaunchAgents/local.mslotd.plist")
}

pub(super) fn render(binary: &Path, runtime_root: &Path) -> String {
    let binary = xml_escape(&binary.to_string_lossy());
    let error_log = xml_escape(&runtime_root.join("daemon.stderr.log").to_string_lossy());
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n\
<plist version=\"1.0\"><dict>\n\
<key>Label</key><string>local.mslotd</string>\n\
<key>ProgramArguments</key><array><string>{binary}</string><string>daemon</string></array>\n\
<key>RunAtLoad</key><true/>\n\
<key>KeepAlive</key><true/>\n\
<key>ProcessType</key><string>Interactive</string>\n\
<key>StandardErrorPath</key><string>{error_log}</string>\n\
</dict></plist>\n"
    )
}

pub(super) fn start(definition: &Path) -> Result<()> {
    let domain = format!("gui/{}", unsafe { nix::libc::getuid() });
    let mut last_error = String::new();
    for attempt in 1..=BOOTSTRAP_ATTEMPTS {
        let output = Command::new("launchctl")
            .arg("bootstrap")
            .arg(&domain)
            .arg(definition)
            .output()
            .map_err(|error| format!("could not run launchctl bootstrap: {error}"))?;
        if output.status.success() {
            return Ok(());
        }
        last_error = String::from_utf8_lossy(&output.stderr).trim().to_string();
        if attempt < BOOTSTRAP_ATTEMPTS {
            sleep(BOOTSTRAP_RETRY_INTERVAL);
        }
    }
    Err(format!(
        "launchctl bootstrap failed after {BOOTSTRAP_ATTEMPTS} attempts: {last_error}. The service is stopped; run `mslotd service start` to start it again"
    )
    .into())
}

pub(super) fn stop(_definition: &Path) -> Result<bool> {
    let target = target();
    let output = Command::new("launchctl")
        .arg("bootout")
        .arg(&target)
        .output()
        .map_err(|error| format!("could not run launchctl bootout: {error}"))?;
    if output.status.success() {
        wait_until_unloaded(&target)?;
        return Ok(true);
    }
    let loaded = Command::new("launchctl")
        .arg("print")
        .arg(&target)
        .output()
        .map_err(|error| format!("could not run launchctl print: {error}"))?;
    if loaded.status.success() {
        return Err(format!(
            "launchctl bootout failed and the service is still loaded: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    Ok(false)
}

fn wait_until_unloaded(target: &str) -> Result<()> {
    let deadline = Instant::now() + UNLOAD_LIMIT;
    loop {
        let output = Command::new("launchctl")
            .arg("print")
            .arg(target)
            .output()
            .map_err(|error| format!("could not run launchctl print: {error}"))?;
        if !output.status.success() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "launchd still reports {target} after {} seconds; the service is stopped, run `mslotd service start` to start it again",
                UNLOAD_LIMIT.as_secs()
            )
            .into());
        }
        sleep(UNLOAD_POLL_INTERVAL);
    }
}

fn target() -> String {
    format!("gui/{}/local.mslotd", unsafe { nix::libc::getuid() })
}

pub(super) fn reload() {}

pub(super) fn loaded_binary() -> Result<Option<PathBuf>> {
    let target = target();
    let output = Command::new("launchctl")
        .arg("print")
        .arg(&target)
        .output()
        .map_err(|error| format!("could not run launchctl print: {error}"))?;
    if !output.status.success() {
        return Ok(None);
    }
    parse_loaded_program(&String::from_utf8_lossy(&output.stdout)).map(Some)
}

pub(super) fn definition_binary(definition: &Path) -> Result<Option<PathBuf>> {
    if !definition.exists() {
        return Ok(None);
    }
    let text = std::fs::read_to_string(definition)?;
    parse_definition_program(&text).map(Some)
}

pub(super) fn registered_binary(definition: &Path) -> Result<Option<PathBuf>> {
    match loaded_binary()? {
        Some(program) => Ok(Some(program)),
        None => definition_binary(definition),
    }
}

fn parse_loaded_program(text: &str) -> Result<PathBuf> {
    for line in text.lines() {
        if let Some((key, value)) = line.trim().split_once('=')
            && key.trim() == "program"
        {
            let value = value.trim();
            if !value.is_empty() {
                return Ok(PathBuf::from(value));
            }
        }
    }
    Err("launchctl print did not report the service program path".into())
}

fn parse_definition_program(text: &str) -> Result<PathBuf> {
    let rest = text
        .split("<key>ProgramArguments</key>")
        .nth(1)
        .ok_or("launchd definition has no ProgramArguments")?;
    let start = rest
        .find("<string>")
        .ok_or("launchd definition has no program argument")?
        + "<string>".len();
    let rest = &rest[start..];
    let end = rest
        .find("</string>")
        .ok_or("launchd definition has an unterminated program argument")?;
    Ok(PathBuf::from(xml_unescape(&rest[..end])))
}

fn xml_unescape(value: &str) -> String {
    value
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&amp;", "&")
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
