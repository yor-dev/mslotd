use super::error::Result;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

const ROOT: &str = "/sys/fs/cgroup";

pub(crate) fn current() -> Result<Option<PathBuf>> {
    let groups = fs::read_to_string("/proc/self/cgroup")?;
    Ok(groups.lines().find_map(|line| {
        let path = Path::new(line.strip_prefix("0::/")?);
        path.components()
            .all(|c| matches!(c, Component::Normal(_)))
            .then(|| Path::new(ROOT).join(path))
    }))
}

fn limit(file: &str) -> Result<Option<u64>> {
    let Some(dir) = current()? else {
        return Ok(None);
    };
    minimum(&dir, Path::new(ROOT), file)
}

fn minimum(dir: &Path, root: &Path, file: &str) -> Result<Option<u64>> {
    let mut limit = None;
    for group in dir.ancestors().take_while(|p| p.starts_with(root)) {
        let value = match fs::read_to_string(group.join(file)) {
            Ok(value) => value,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        let mut fields = value.split_whitespace();
        let first = fields.next();
        if first == Some("max") {
            continue;
        }
        let invalid = || format!("invalid {file}: {}", value.trim());
        let mut n = first
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(invalid)?;
        if file == "cpu.max" {
            let period = fields
                .next()
                .and_then(|v| v.parse().ok())
                .filter(|v| *v > 0)
                .ok_or_else(invalid)?;
            n = n.div_ceil(period);
        }
        limit = Some(n.min(limit.unwrap_or(n)));
    }
    Ok(limit)
}

pub(super) fn cpus() -> Result<Option<u32>> {
    use nix::sched::{CpuSet, sched_getaffinity};
    use nix::unistd::Pid;

    let Some(quota) = limit("cpu.max")? else {
        return Ok(None);
    };
    let mask = sched_getaffinity(Pid::from_raw(0))?;
    let mut allowed = 0;
    for cpu in 0..CpuSet::count() {
        allowed += u64::from(mask.is_set(cpu)?);
    }
    Ok(Some(quota.min(allowed) as u32))
}

pub(super) fn memory_mb(total: u64) -> Result<u64> {
    Ok(limit("memory.max")?.map_or(total, |bytes| total.min(bytes / 1024 / 1024)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_limits_include_parents_and_round_up_cpu_slots() {
        let root = std::env::temp_dir().join(format!("mslotd-limits-{}", std::process::id()));
        let child = root.join("job");
        fs::create_dir_all(&child).unwrap();
        let cpus = || minimum(&child, &root, "cpu.max");
        let memory = || minimum(&child, &root, "memory.max");
        assert_eq!(cpus().unwrap(), None);
        fs::write(child.join("cpu.max"), "max 100000\n").unwrap();
        assert_eq!(cpus().unwrap(), None);
        fs::write(root.join("cpu.max"), "180000 100000\n").unwrap();
        assert_eq!(cpus().unwrap(), Some(2));
        fs::write(child.join("cpu.max"), "50000 100000").unwrap();
        assert_eq!(cpus().unwrap(), Some(1));
        fs::write(child.join("cpu.max"), "100000 0").unwrap();
        assert!(cpus().is_err());
        fs::write(root.join("memory.max"), "6979321856").unwrap();
        fs::write(child.join("memory.max"), "max").unwrap();
        assert_eq!(memory().unwrap(), Some(6979321856));
        fs::write(child.join("memory.max"), "8589934592").unwrap();
        assert_eq!(memory().unwrap(), Some(6979321856));
        fs::remove_dir_all(root).unwrap();
    }
}
