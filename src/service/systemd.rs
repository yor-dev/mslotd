use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::supervisor;
use crate::app::config::home_dir;
use crate::app::error::Result;
use crate::util::env::current_user_name;

/// False without systemd as PID 1, as in most containers; mslotd then supervises
/// the daemon itself. Other systemctl failures stay errors.
pub(super) fn starts_at_login() -> bool {
    match Command::new("systemctl").arg("is-system-running").output() {
        Ok(output) => output.stdout.trim_ascii() != b"offline",
        // A missing systemctl under a running systemd is a PATH mistake.
        Err(_) => Path::new("/run/systemd/system").exists(),
    }
}

pub(super) fn definition_path(home: &Path) -> PathBuf {
    home.join(".config/systemd/user/mslotd.service")
}

pub(super) fn render(binary: &Path, _runtime_root: &Path) -> String {
    let binary = systemd_quote(&binary.to_string_lossy());
    format!(
        "[Unit]\n\
Description=mslotd daemon\n\
After=default.target\n\
# Disable the default start rate limit: with Restart=always a kill loop must\n\
# not leave the daemon down with its jobs stranded.\n\
StartLimitIntervalSec=0\n\
\n\
[Service]\n\
ExecStart=:/usr/bin/env {binary} daemon\n\
KillMode=process\n\
Delegate=yes\n\
Restart=always\n\
RestartSec=1\n\
\n\
[Install]\n\
WantedBy=default.target\n"
    )
}

pub(super) fn start(definition: &Path) -> Result<()> {
    if !starts_at_login() {
        let binary = definition_binary(definition)?.ok_or("service definition is missing")?;
        return supervisor::start(&binary);
    }
    if !Command::new("loginctl")
        .arg("enable-linger")
        .arg(current_user_name())
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!(
            "warning: could not enable linger; logout may stop mslotd and its jobs\n\
             To keep them running after logout, run: sudo loginctl enable-linger {}",
            current_user_name()
        );
    }
    run(&["systemctl", "--user", "daemon-reload"])?;
    run(&["systemctl", "--user", "enable", "--now", "mslotd.service"])
}

pub(super) fn stop(definition: &Path) -> Result<bool> {
    if !starts_at_login() {
        return supervisor::stop();
    }
    let output = Command::new("systemctl")
        .args(["--user", "stop", "mslotd.service"])
        .output()
        .map_err(|error| format!("could not run systemctl --user stop: {error}"))?;
    let stopped = if output.status.success() {
        true
    } else {
        let active = Command::new("systemctl")
            .args(["--user", "is-active", "--quiet", "mslotd.service"])
            .output()
            .map_err(|error| format!("could not run systemctl --user is-active: {error}"))?;
        if active.status.success() {
            return Err(format!(
                "systemctl --user stop failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )
            .into());
        }
        false
    };
    let _ = Command::new("systemctl")
        .args(["--user", "disable", "mslotd.service"])
        .output();
    let wants = definition
        .parent()
        .map(|parent| parent.join("default.target.wants/mslotd.service"));
    if let Some(wants) = wants {
        match fs::remove_file(wants) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(stopped)
}

pub(super) fn reload() {
    let _ = Command::new("systemctl")
        .args(["--user", "daemon-reload"])
        .output();
}

fn run(args: &[&str]) -> Result<()> {
    let output = Command::new(args[0])
        .args(&args[1..])
        .output()
        .map_err(|error| format!("could not run {}: {error}", args.join(" ")))?;
    if !output.status.success() {
        return Err(format!(
            "{} failed: {}",
            args[0],
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    Ok(())
}

pub(super) fn loaded_binary() -> Result<Option<PathBuf>> {
    loaded_program()
}

pub(super) fn definition_binary(definition: &Path) -> Result<Option<PathBuf>> {
    if !definition.exists() {
        return Ok(None);
    }
    let text = fs::read_to_string(definition)?;
    parse_unit_program(&text).map(Some)
}

pub(super) fn registered_binary(definition: &Path) -> Result<Option<PathBuf>> {
    match loaded_binary()? {
        Some(program) => Ok(Some(program)),
        None => definition_binary(definition),
    }
}

fn loaded_program() -> Result<Option<PathBuf>> {
    if !starts_at_login() {
        return if supervisor::running()? {
            definition_binary(&definition_path(&home_dir()?))
        } else {
            Ok(None)
        };
    }
    let output = Command::new("systemctl")
        .args([
            "--user",
            "show",
            "mslotd.service",
            "--property=ExecStart",
            "--value",
        ])
        .output()
        .map_err(|error| format!("could not run systemctl --user show: {error}"))?;
    if !output.status.success() {
        return Ok(None);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    // "systemctl show" succeeds with empty output for a unit that is not
    // registered or not loaded (systemd 252), so no argv[] means "no
    // registration"; only a loaded unit with an unexpected ExecStart is an
    // ownership error.
    if !stdout.contains("argv[]=") {
        return Ok(None);
    }
    parse_loaded_program(&stdout).map(Some)
}

fn parse_loaded_program(text: &str) -> Result<PathBuf> {
    let start = text
        .find("argv[]=")
        .ok_or("systemctl did not report the ExecStart arguments")?
        + "argv[]=".len();
    let rest = &text[start..];
    let end = rest.find(" ;").unwrap_or(rest.len());
    let argv = rest[..end].trim();
    let program = argv
        .strip_prefix("/usr/bin/env ")
        .and_then(|value| value.strip_suffix(" daemon"))
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("unexpected ExecStart for mslotd.service: {argv}"))?;
    Ok(PathBuf::from(program))
}

fn parse_unit_program(text: &str) -> Result<PathBuf> {
    let line = text
        .lines()
        .find(|line| line.starts_with("ExecStart="))
        .ok_or("mslotd.service has no ExecStart")?;
    let value = line
        .strip_prefix("ExecStart=")
        .and_then(|value| value.strip_prefix(':'))
        .and_then(|value| value.strip_prefix("/usr/bin/env "))
        .and_then(|value| value.strip_prefix('"'))
        .ok_or("unexpected ExecStart in mslotd.service")?;
    let mut path = String::new();
    let mut chars = value.char_indices();
    while let Some((index, ch)) = chars.next() {
        match ch {
            '"' => {
                if &value[index + 1..] != " daemon" {
                    return Err("unexpected ExecStart in mslotd.service".into());
                }
                return Ok(PathBuf::from(path));
            }
            '\\' => {
                let (_, escaped) = chars
                    .next()
                    .ok_or("unexpected escape in mslotd.service ExecStart")?;
                match escaped {
                    '\\' => path.push('\\'),
                    '"' => path.push('"'),
                    'n' => path.push('\n'),
                    'r' => path.push('\r'),
                    't' => path.push('\t'),
                    other => {
                        path.push('\\');
                        path.push(other);
                    }
                }
            }
            '%' => {
                let mut lookahead = chars.clone();
                if let Some((_, '%')) = lookahead.next() {
                    chars = lookahead;
                    path.push('%');
                } else {
                    path.push('%');
                }
            }
            other => path.push(other),
        }
    }
    Err("unterminated ExecStart in mslotd.service".into())
}

fn systemd_quote(value: &str) -> String {
    let value = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
        .replace('%', "%%");
    format!("\"{value}\"")
}
