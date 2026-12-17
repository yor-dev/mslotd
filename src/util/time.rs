use crate::app::error::{MslotdError, Result};

pub(crate) fn now_ts() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

pub(crate) fn local_midnight() -> i64 {
    let now = now_ts() as nix::libc::time_t;
    let mut local: nix::libc::tm = unsafe { std::mem::zeroed() };
    unsafe {
        nix::libc::localtime_r(&now, &mut local);
    }
    local.tm_hour = 0;
    local.tm_min = 0;
    local.tm_sec = 0;
    local.tm_isdst = -1;
    unsafe { nix::libc::mktime(&mut local) as i64 }
}

pub(crate) fn parse_begin_time(value: &str) -> Result<i64> {
    let trimmed = value.trim();
    if let Some(offset) = trimmed.strip_prefix("now+") {
        let split = offset
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(offset.len());
        let count = offset[..split]
            .parse::<i64>()
            .map_err(|_| MslotdError::from(format!("invalid begin offset: {offset}")))?;
        let unit = offset[split..].trim().to_ascii_lowercase();
        let scale = match unit.trim_end_matches('s') {
            "" | "second" => 1,
            "minute" => 60,
            "hour" => 3600,
            "day" => 86400,
            "week" => 604800,
            _ => return Err(format!("unsupported begin offset unit: {offset}").into()),
        };
        return now_ts()
            .checked_add(
                count
                    .checked_mul(scale)
                    .ok_or("begin offset is too large")?,
            )
            .ok_or_else(|| "begin offset is too large".into());
    }
    parse_time_filter(trimmed)
}

pub(crate) fn parse_time_filter(value: &str) -> Result<i64> {
    if value.eq_ignore_ascii_case("now") {
        return Ok(now_ts());
    }
    if let Some((year, month, day, hour, minute, second)) = parse_datetime_parts(value) {
        return datetime_to_epoch(year, month, day, hour, minute, second);
    }
    Err(MslotdError::from(format!(
        "unsupported time format: {value}"
    )))
}

pub(crate) fn format_timestamp(value: i64) -> String {
    let mut local: nix::libc::tm = unsafe { std::mem::zeroed() };
    let timestamp = value as nix::libc::time_t;
    if unsafe { nix::libc::localtime_r(&timestamp, &mut local) }.is_null() {
        return "N/A".into();
    }
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        local.tm_year + 1900,
        local.tm_mon + 1,
        local.tm_mday,
        local.tm_hour,
        local.tm_min,
        local.tm_sec
    )
}

pub(crate) fn format_duration_secs(seconds: i64) -> String {
    let seconds = seconds.max(0) as u64;
    let days = seconds / 86_400;
    let rem = seconds % 86_400;
    let hours = rem / 3_600;
    let minutes = (rem % 3_600) / 60;
    let secs = rem % 60;
    if days > 0 {
        format!("{days}-{hours:02}:{minutes:02}:{secs:02}")
    } else {
        format!("{hours:02}:{minutes:02}:{secs:02}")
    }
}

fn parse_datetime_parts(value: &str) -> Option<(i32, u32, u32, u32, u32, u32)> {
    if let Some((date, time)) = value.split_once('T').or_else(|| value.split_once(' ')) {
        let (year, month, day) = parse_date(date)?;
        let (hour, minute, second) = parse_time(time)?;
        return Some((year, month, day, hour, minute, second));
    }

    let (year, month, day) = parse_date(value)?;
    Some((year, month, day, 0, 0, 0))
}

fn parse_date(value: &str) -> Option<(i32, u32, u32)> {
    let mut parts = value.split('-');
    let year = parts.next()?.parse().ok()?;
    let month = parts.next()?.parse().ok()?;
    let day = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((year, month, day))
}

fn parse_time(value: &str) -> Option<(u32, u32, u32)> {
    let mut parts = value.split(':');
    let hour = parts.next()?.parse().ok()?;
    let minute = parts.next()?.parse().ok()?;
    let second = parts.next().map(str::parse).transpose().ok()?.unwrap_or(0);
    if parts.next().is_some() {
        return None;
    }
    Some((hour, minute, second))
}

fn datetime_to_epoch(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> Result<i64> {
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return Err(MslotdError::from("invalid date or time"));
    }

    let mut local: nix::libc::tm = unsafe { std::mem::zeroed() };
    local.tm_year = year.checked_sub(1900).ok_or("invalid year")?;
    local.tm_mon = month as i32 - 1;
    local.tm_mday = day as i32;
    local.tm_hour = hour as i32;
    local.tm_min = minute as i32;
    local.tm_sec = second as i32;
    local.tm_isdst = -1;
    let timestamp = unsafe { nix::libc::mktime(&mut local) };
    if local.tm_year != year - 1900
        || local.tm_mon != month as i32 - 1
        || local.tm_mday != day as i32
    {
        return Err("invalid date".into());
    }
    Ok(timestamp as i64)
}
