use std::path::{Path, PathBuf};

use crate::app::error::{MslotdError, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArraySpec {
    pub task_ids: Vec<i32>,
    pub limit: Option<u32>,
}

pub fn resolve_log_path(cwd: &str, path: &str) -> String {
    let path = PathBuf::from(path);
    if path.is_absolute() {
        return path.to_string_lossy().to_string();
    }

    Path::new(cwd).join(path).to_string_lossy().to_string()
}

pub(crate) fn validate_output_pattern(pattern: &str) -> Result<()> {
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if ch == '%' && !matches!(chars.next(), Some('%' | 'j' | 'A' | 'a' | 'x' | 'u' | 'N')) {
            return Err(format!("unsupported output filename pattern: {pattern}").into());
        }
    }
    Ok(())
}

pub fn expand_output_pattern(
    pattern: &str,
    job_id: i64,
    job_name: &str,
    user_name: &str,
    hostname: &str,
    array_job_id: Option<i64>,
    array_task_id: Option<i32>,
) -> String {
    let mut output = String::new();
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            output.push(ch);
            continue;
        }

        match chars.next() {
            Some('%') => output.push('%'),
            Some('j') => output.push_str(&job_id.to_string()),
            Some('A') => output.push_str(&array_job_id.unwrap_or(job_id).to_string()),
            Some('a') => output.push_str(
                &array_task_id
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| "4294967294".to_string()),
            ),
            Some('x') => output.push_str(job_name),
            Some('u') => output.push_str(user_name),
            Some('N') => output.push_str(hostname),
            Some(other) => {
                output.push('%');
                output.push(other);
            }
            None => output.push('%'),
        }
    }
    output
}

pub fn default_batch_output_pattern() -> &'static str {
    "slurm-%j.out"
}

pub fn parse_array_spec(value: &str) -> Result<ArraySpec> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(MslotdError::from("array specification cannot be empty"));
    }

    let (range_expr, limit) = match trimmed.split_once('%') {
        Some((expr, limit)) => (
            expr.trim(),
            Some(
                limit
                    .trim()
                    .parse::<u32>()
                    .map_err(|_| MslotdError::from(format!("invalid array limit: {trimmed}")))?,
            ),
        ),
        None => (trimmed, None),
    };
    if limit == Some(0) {
        return Err("array limit must be positive".into());
    }

    let mut task_ids = Vec::new();
    for segment in range_expr.split(',') {
        parse_array_segment(segment.trim(), &mut task_ids, trimmed)?;
    }
    task_ids.sort_unstable();
    task_ids.dedup();

    if task_ids.is_empty() {
        return Err(MslotdError::from(format!(
            "array specification produced no tasks: {trimmed}"
        )));
    }

    Ok(ArraySpec { task_ids, limit })
}

pub fn parse_mem_mb(value: &str) -> Result<u64> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(MslotdError::from("memory value cannot be empty"));
    }

    let split_at = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (number_part, unit_part) = trimmed.split_at(split_at);
    let base: u64 = number_part
        .parse()
        .map_err(|_| MslotdError::from(format!("invalid memory value: {trimmed}")))?;

    let normalized = unit_part.trim().to_ascii_uppercase();
    let mem_mb = match normalized.as_str() {
        "" | "M" => base,
        "K" => base.div_ceil(1024),
        "G" => base.saturating_mul(1024),
        "T" => base.saturating_mul(1024 * 1024),
        _ => {
            return Err(MslotdError::from(format!(
                "unsupported memory unit in value: {trimmed}"
            )));
        }
    };

    Ok(mem_mb)
}

pub fn parse_time_limit_secs(value: &str) -> Result<u64> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(MslotdError::from("time limit cannot be empty"));
    }

    let has_days = trimmed.contains('-');
    let (days, rest) = if let Some((days, rest)) = trimmed.split_once('-') {
        let days: u64 = days
            .parse()
            .map_err(|_| MslotdError::from(format!("invalid time limit: {trimmed}")))?;
        (days, rest)
    } else {
        (0, trimmed)
    };

    let parts = rest.split(':').collect::<Vec<_>>();
    let (hours, minutes, seconds) = match parts.as_slice() {
        [h] if has_days => (parse_time_component(h, trimmed)?, 0, 0),
        [h, m] if has_days => (
            parse_time_component(h, trimmed)?,
            parse_time_component(m, trimmed)?,
            0,
        ),
        [m] => (0, parse_time_component(m, trimmed)?, 0),
        [m, s] => (
            0,
            parse_time_component(m, trimmed)?,
            parse_time_component(s, trimmed)?,
        ),
        [h, m, s] => (
            parse_time_component(h, trimmed)?,
            parse_time_component(m, trimmed)?,
            parse_time_component(s, trimmed)?,
        ),
        _ => return Err(MslotdError::from(format!("invalid time limit: {trimmed}"))),
    };

    if seconds >= 60 || (parts.len() == 3 && minutes >= 60) || (has_days && hours >= 24) {
        return Err(format!("unsupported out-of-range time component: {trimmed}").into());
    }
    [(days, 86_400), (hours, 3_600), (minutes, 60), (seconds, 1)]
        .into_iter()
        .try_fold(0u64, |total, (value, scale)| {
            total.checked_add(value.checked_mul(scale)?)
        })
        .and_then(|seconds| seconds.div_ceil(60).checked_mul(60))
        .filter(|seconds| *seconds <= i64::MAX as u64)
        .ok_or_else(|| MslotdError::from(format!("time limit is too large: {trimmed}")))
}

fn parse_time_component(value: &str, original: &str) -> Result<u64> {
    value
        .parse()
        .map_err(|_| MslotdError::from(format!("invalid time limit: {original}")))
}

fn parse_array_segment(segment: &str, task_ids: &mut Vec<i32>, original: &str) -> Result<()> {
    if segment.is_empty() {
        return Err(MslotdError::from(format!(
            "invalid array specification: {original}"
        )));
    }

    let (range_part, step) = match segment.split_once(':') {
        Some((range, step)) => (
            range.trim(),
            step.trim()
                .parse::<i32>()
                .map_err(|_| MslotdError::from(format!("invalid array step: {original}")))?,
        ),
        None => (segment, 1),
    };

    if step <= 0 {
        return Err(MslotdError::from(format!("invalid array step: {original}")));
    }

    if let Some((start, end)) = range_part.split_once('-') {
        let start = parse_array_task_id(start.trim(), original)?;
        let end = parse_array_task_id(end.trim(), original)?;
        if start > end {
            return Err(MslotdError::from(format!(
                "invalid array range: {original}"
            )));
        }
        let mut current = start;
        while current <= end {
            task_ids.push(current);
            current += step;
        }
    } else {
        task_ids.push(parse_array_task_id(range_part.trim(), original)?);
    }

    Ok(())
}

fn parse_array_task_id(value: &str, original: &str) -> Result<i32> {
    value
        .parse::<i32>()
        .map_err(|_| MslotdError::from(format!("invalid array task id in: {original}")))
}

#[cfg(test)]
mod tests {
    use super::{
        ArraySpec, default_batch_output_pattern, expand_output_pattern, parse_array_spec,
        parse_time_limit_secs,
    };

    #[test]
    fn expands_common_output_pattern_tokens() {
        let value = expand_output_pattern(
            "logs/%x-%j-%A-%a-%%-%u-%N.out",
            42,
            "demo",
            "alice",
            "node1",
            Some(12),
            Some(3),
        );
        assert_eq!(value, "logs/demo-42-12-3-%-alice-node1.out");
        assert_eq!(default_batch_output_pattern(), "slurm-%j.out");
    }

    #[test]
    fn parses_time_limit_variants() {
        assert_eq!(parse_time_limit_secs("90").expect("minutes"), 5_400);
        assert_eq!(parse_time_limit_secs("01:30:00").expect("hms"), 5_400);
        assert_eq!(parse_time_limit_secs("1-00:00:00").expect("days"), 86_400);
    }

    #[test]
    fn parses_array_ranges_steps_and_limit() {
        let spec = parse_array_spec("0-6:2,9%3").expect("array spec");
        assert_eq!(
            spec,
            ArraySpec {
                task_ids: vec![0, 2, 4, 6, 9],
                limit: Some(3)
            }
        );
    }
}
