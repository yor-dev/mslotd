use std::fs;
use std::path::Path;

use crate::app::error::{MslotdError, Result};

pub(crate) fn resolve_export_env(
    export: Option<&str>,
    export_file: Option<&Path>,
) -> Result<Vec<(String, String)>> {
    let mut env = if export.is_none() && export_file.is_none() {
        std::env::vars().collect()
    } else {
        Vec::<(String, String)>::new()
    };
    if let Some(path) = export_file {
        let path = if path.to_str().is_some_and(|s| s.parse::<u32>().is_ok()) {
            return Err(
                "numeric --export-file file descriptors are unsupported; use a filename".into(),
            );
        } else {
            path
        };
        let contents = fs::read_to_string(path)?;
        if !contents.ends_with('\0') {
            return Err("--export-file entries must be NUL terminated".into());
        }
        env.extend(parse_export_file_contents(&contents)?);
    }
    if let Some(spec) = export {
        env = resolve_export_spec(spec, &env)?;
    }
    for (key, value) in std::env::vars().filter(|(key, _)| key.starts_with("SLURM_")) {
        upsert_env_pair(&mut env, &key, &value);
    }
    env.sort_by(|a, b| a.0.cmp(&b.0));
    env.dedup_by(|a, b| a.0 == b.0);
    Ok(env)
}

pub(crate) fn parse_env_flag(value: &str) -> bool {
    value.is_empty()
        || value.eq_ignore_ascii_case("yes")
        || value.parse::<i64>().is_ok_and(|n| n != 0)
}

pub(crate) fn resolve_export_spec(
    spec: &str,
    seed: &[(String, String)],
) -> Result<Vec<(String, String)>> {
    let trimmed = spec.trim();
    if trimmed.eq_ignore_ascii_case("none") || trimmed.starts_with("NONE,") {
        return Err("--export=NONE requires login-environment loading, which is unsupported; use --export=NIL".into());
    }
    if trimmed.starts_with("NIL,") {
        return Err("--export=NIL cannot be combined with variables".into());
    }
    if trimmed == "NIL" {
        return Ok(std::env::vars()
            .filter(|(k, _)| k.starts_with("SLURM_"))
            .collect());
    }

    let mut env = if trimmed.eq_ignore_ascii_case("all") || trimmed.starts_with("ALL,") {
        std::env::vars().collect::<Vec<_>>()
    } else {
        seed.to_vec()
    };
    for key in ["HOME", "PATH", "USER", "LOGNAME"] {
        if !env.iter().any(|(name, _)| name == key)
            && let Some(value) = export_value(key)?
        {
            env.push((key.into(), value));
        }
    }
    let entries = trimmed
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .collect::<Vec<_>>();

    for entry in entries {
        if entry.eq_ignore_ascii_case("all") {
            continue;
        }
        if entry.eq_ignore_ascii_case("none") {
            env.clear();
            continue;
        }
        if let Some((key, value)) = entry.split_once('=') {
            validate_env_name(key)?;
            if !(trimmed.starts_with("ALL,") && std::env::var_os(key).is_some()) {
                upsert_env_pair(&mut env, key, value);
            }
            continue;
        }
        validate_env_name(entry)?;
        let value = export_value(entry)?.unwrap_or_default();
        upsert_env_pair(&mut env, entry, &value);
    }

    Ok(env)
}

fn export_value(key: &str) -> Result<Option<String>> {
    if let Ok(value) = std::env::var(key) {
        return Ok(Some(value));
    }
    if !matches!(key, "USER" | "LOGNAME") {
        return Ok(None);
    }
    let entry = unsafe { nix::libc::getpwuid(nix::libc::geteuid()) };
    if entry.is_null() {
        return Err("cannot read the user's passwd entry for environment export".into());
    }
    Ok(Some(
        unsafe { std::ffi::CStr::from_ptr((*entry).pw_name) }
            .to_string_lossy()
            .into_owned(),
    ))
}

fn parse_export_file_contents(contents: &str) -> Result<Vec<(String, String)>> {
    let mut env = Vec::new();
    for line in contents.split('\0') {
        if line.is_empty() {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            return Err(MslotdError::from(format!(
                "invalid export-file entry: {line}"
            )));
        };
        validate_env_name(key)?;
        env.push((key.to_string(), value.to_string()));
    }
    Ok(env)
}

fn upsert_env_pair(env: &mut Vec<(String, String)>, key: &str, value: &str) {
    if let Some(existing) = env.iter_mut().find(|(name, _)| name == key) {
        existing.1 = value.to_string();
    } else {
        env.push((key.to_string(), value.to_string()));
    }
}

fn validate_env_name(value: &str) -> Result<()> {
    if value.is_empty()
        || !value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        || value.chars().next().is_some_and(|ch| ch.is_ascii_digit())
    {
        return Err(MslotdError::from(format!(
            "invalid environment variable name: {value}"
        )));
    }
    Ok(())
}

pub(crate) fn current_user_name() -> String {
    let uid = unsafe { nix::libc::geteuid() };
    let entry = unsafe { nix::libc::getpwuid(uid) };
    if entry.is_null() {
        uid.to_string()
    } else {
        unsafe { std::ffi::CStr::from_ptr((*entry).pw_name) }
            .to_string_lossy()
            .into_owned()
    }
}

pub(crate) fn current_user_shell() -> Result<String> {
    let entry = unsafe { nix::libc::getpwuid(nix::libc::geteuid()) };
    if entry.is_null() {
        return Err("cannot read the user's default shell".into());
    }
    Ok(unsafe { std::ffi::CStr::from_ptr((*entry).pw_shell) }
        .to_string_lossy()
        .into_owned())
}
