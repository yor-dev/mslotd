use crate::app::error::Result;
use nix::libc;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct GroupIdentity {
    pub pgid: i32,
    #[serde(default)]
    pub epoch: String,
    pub started: u64,
    #[serde(default)]
    pub roots: Vec<ProcessIdentity>,
    #[serde(default)]
    pub anchor: Option<ProcessIdentity>,
    #[serde(default)]
    pub worker: Option<ProcessIdentity>,
    #[serde(default)]
    pub cgroup: Option<String>,
    #[cfg(target_os = "macos")]
    #[serde(default)]
    pub signing_id: Option<String>,
    #[cfg(target_os = "macos")]
    #[serde(default)]
    pub binary_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ProcessIdentity {
    pub pid: i32,
    pub started: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Process {
    pub pid: i32,
    pub group: i32,
    pub started: u64,
}

#[cfg(test)]
pub(super) fn snapshot(group: i32) -> Result<Vec<Process>> {
    snapshot_since(group, 0)
}

pub(super) fn snapshot_since(group: i32, started: u64) -> Result<Vec<Process>> {
    processes(group, started)
}

fn owned(owner: i32, worker: i32) -> Result<(Vec<i32>, usize)> {
    #[cfg(target_os = "linux")]
    {
        let mut children = std::collections::BTreeSet::new();
        for parent in [owner, worker].into_iter().filter(|pid| *pid > 0) {
            let tasks = match std::fs::read_dir(format!("/proc/{parent}/task")) {
                Ok(tasks) => tasks,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            for task in tasks {
                let task = task?;
                let list = match std::fs::read_to_string(task.path().join("children")) {
                    Ok(list) => list,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                };
                for pid in list.split_whitespace() {
                    let pid = pid.parse::<i32>().map_err(|_| "invalid native child pid")?;
                    if pid != worker {
                        children.insert(pid);
                    }
                }
            }
        }
        let count = children.len();
        let living = super::watch::ExitWatch::living(&children.into_iter().collect::<Vec<_>>())?;
        Ok((living, count))
    }

    #[cfg(target_os = "macos")]
    {
        unsafe extern "C" {
            fn responsibility_get_pid_responsible_for_pid(pid: i32) -> i32;
        }
        let pids = process_ids(None)?;
        let count = pids.len();
        Ok((
            pids.into_iter()
                .filter(|&pid| {
                    pid != owner
                        && pid != worker
                        && unsafe { responsibility_get_pid_responsible_for_pid(pid) } == owner
                })
                .collect(),
            count,
        ))
    }
}

pub(super) fn signal_owned(owner: i32, worker: i32, signal: i32, exclude: &[i32]) -> Result<()> {
    let (pids, _) = owned(owner, worker)?;
    let targets = pids
        .into_iter()
        .filter(|pid| !exclude.contains(pid))
        .collect::<std::collections::BTreeSet<_>>();
    #[cfg(target_os = "linux")]
    let targets = {
        let mut targets = targets;
        let mut pending = targets.iter().copied().collect::<Vec<_>>();
        while let Some(parent) = pending.pop() {
            for child in owned(parent, -1)?.0 {
                if !exclude.contains(&child) && targets.insert(child) {
                    pending.push(child);
                }
            }
        }
        targets
    };
    for pid in targets {
        if let Some(identity) = identity(pid)? {
            signal_identity(pid, identity.started, signal)?;
        }
    }
    Ok(())
}

pub(super) fn finish_owned(owner: i32, worker: i32, _preserve: &[i32]) -> Result<()> {
    loop {
        let (pids, _) = owned(owner, worker)?;
        if pids.is_empty() {
            #[cfg(target_os = "linux")]
            if owner == unsafe { libc::getpid() } {
                let mut preserved = _preserve.to_vec();
                preserved.push(worker);
                reap_adopted(&preserved);
            }
            return Ok(());
        }
        let watch = super::watch::ExitWatch::new(&pids)?;
        for &pid in &pids {
            match identity(pid) {
                Ok(Some(identity)) => {
                    if let Err(error) = signal_identity(pid, identity.started, libc::SIGKILL) {
                        eprintln!("owned process {pid}: {error}");
                    }
                }
                Ok(None) => {}
                Err(error) => eprintln!("owned process {pid}: {error}"),
            }
        }
        watch.wait()?;
        #[cfg(target_os = "linux")]
        for pid in pids.into_iter().filter(|pid| !_preserve.contains(pid)) {
            unsafe {
                libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG);
            }
        }
    }
}

// Peak-memory sampling reuses the ownership scan that cleanup relies on:
// responsibility-attached processes on macOS, the cgroup population on Linux,
// and subreaper descendants when no cgroup holds the task. The keeper itself
// (owner and worker) is never counted.
pub(super) fn resident_bytes(
    owner: i32,
    worker: i32,
    cgroup: Option<&std::path::Path>,
) -> Result<u64> {
    #[cfg(target_os = "linux")]
    {
        if let Some(path) = cgroup {
            return cgroup_resident_bytes(path, &[owner, worker]);
        }
    }
    #[cfg(target_os = "macos")]
    let _ = cgroup;
    let pids = descendants(owner, worker)?;
    Ok(pids
        .iter()
        .fold(0u64, |total, &pid| total + task_resident_bytes(pid)))
}

pub(super) fn descendants(owner: i32, worker: i32) -> Result<Vec<i32>> {
    #[cfg(target_os = "linux")]
    {
        let (roots, _) = owned(owner, worker)?;
        let mut found = std::collections::BTreeSet::new();
        let mut pending = Vec::new();
        for pid in roots {
            if !keeper_anchor(pid) && found.insert(pid) {
                pending.push(pid);
            }
        }
        while let Some(parent) = pending.pop() {
            for child in owned(parent, -1)?.0 {
                if !keeper_anchor(child) && found.insert(child) {
                    pending.push(child);
                }
            }
        }
        Ok(found.into_iter().collect())
    }
    #[cfg(target_os = "macos")]
    owned(owner, worker).map(|(pids, _)| pids)
}

// An inner `mslotd srun` (or `salloc`) inside the drained job starts its own
// keeper anchor, which owns the step's processes exactly like cgroup
// membership or macOS responsibility reassign them. Without this cut the
// flat descendant walk would count a nested step's memory in both jobs.
#[cfg(target_os = "linux")]
fn keeper_anchor(pid: i32) -> bool {
    let Ok(cmdline) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
        return false;
    };
    let mut arguments = cmdline
        .split(|byte| *byte == 0)
        .filter(|argument| !argument.is_empty());
    let Some(binary) = arguments.next() else {
        return false;
    };
    arguments
        .next()
        .is_some_and(|argument| argument == b"__attached" || argument == b"__keeper")
        && binary.rsplit(|byte| *byte == b'/').next() == Some("mslotd".as_bytes())
}

#[cfg(target_os = "linux")]
fn cgroup_resident_bytes(path: &std::path::Path, exclude: &[i32]) -> Result<u64> {
    let mut total = 0u64;
    let mut pending = vec![path.to_path_buf()];
    while let Some(directory) = pending.pop() {
        match std::fs::read_dir(&directory) {
            Ok(children) => {
                for entry in children {
                    let entry = entry?;
                    if entry.file_type()?.is_dir() {
                        pending.push(entry.path());
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let procs = match std::fs::read_to_string(directory.join("cgroup.procs")) {
            Ok(procs) => procs,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        for pid in procs
            .split_whitespace()
            .filter_map(|pid| pid.parse::<i32>().ok())
            .filter(|pid| !exclude.contains(pid))
        {
            total += task_resident_bytes(pid);
        }
    }
    Ok(total)
}

// A process that cannot be read counts as zero, exactly like one that
// vanished between the scan and the read: a single setuid root process in the
// job (`top -l 0`, `sudo`) is otherwise unreadable on macOS and would sink the
// whole sample, discarding every other process's memory in that round.
#[cfg(target_os = "macos")]
fn task_resident_bytes(pid: i32) -> u64 {
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&info) as i32;
    let read = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTASKINFO,
            0,
            (&mut info as *mut libc::proc_taskinfo).cast(),
            size,
        )
    };
    if read < size {
        return 0;
    }
    info.pti_resident_size
}

#[cfg(target_os = "linux")]
fn task_resident_bytes(pid: i32) -> u64 {
    let Ok(statm) = std::fs::read(format!("/proc/{pid}/statm")) else {
        return 0;
    };
    std::str::from_utf8(&statm)
        .ok()
        .and_then(|text| text.split_whitespace().nth(1))
        .and_then(|field| field.parse::<u64>().ok())
        .map(|pages| pages.saturating_mul(page_bytes()))
        .unwrap_or(0)
}

#[cfg(target_os = "linux")]
fn page_bytes() -> u64 {
    static PAGE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *PAGE.get_or_init(|| unsafe { libc::sysconf(libc::_SC_PAGESIZE).max(0) as u64 })
}

#[cfg(test)]
pub(super) fn live_group(group: i32) -> Result<Vec<i32>> {
    Ok(snapshot(group)?
        .into_iter()
        .map(|process| process.pid)
        .collect())
}

pub(super) fn own_start() -> Result<u64> {
    Ok(identity(unsafe { libc::getpid() })?
        .ok_or("keeper missing from process table")?
        .started)
}

pub(super) fn identity(pid: i32) -> Result<Option<ProcessIdentity>> {
    #[cfg(target_os = "linux")]
    {
        let stat = match std::fs::read(format!("/proc/{pid}/stat")) {
            Ok(stat) => stat,
            Err(error) if matches!(error.raw_os_error(), Some(libc::ENOENT | libc::ESRCH)) => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        Ok(parse_stat(pid, &stat)?.map(|p| ProcessIdentity {
            pid,
            started: p.started,
        }))
    }
    #[cfg(target_os = "macos")]
    {
        Ok(process_info(pid)?.map(|info| ProcessIdentity {
            pid,
            started: info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec,
        }))
    }
}

pub(super) fn signal_identity(pid: i32, started: u64, signal: i32) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        let fd =
            unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::c_long, 0 as libc::c_long) };
        if fd < 0 {
            let error = std::io::Error::last_os_error();
            return if error.raw_os_error() == Some(libc::ESRCH) {
                Ok(())
            } else {
                Err(error.into())
            };
        }
        let fd = fd as i32;
        let result = (|| -> Result<()> {
            let Some(current) = identity(pid)? else {
                return Ok(());
            };
            if current.started != started {
                return Ok(());
            }
            if unsafe {
                libc::syscall(
                    libc::SYS_pidfd_send_signal,
                    fd as libc::c_long,
                    signal as libc::c_long,
                    std::ptr::null::<libc::siginfo_t>(),
                    0 as libc::c_long,
                )
            } < 0
            {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::ESRCH) {
                    return Err(error.into());
                }
            }
            Ok(())
        })();
        unsafe { libc::close(fd) };
        result
    }
    #[cfg(target_os = "macos")]
    {
        let Some(current) = identity(pid)? else {
            return Ok(());
        };
        if current.started != started {
            return Ok(());
        }
        if unsafe { libc::kill(pid, signal) } < 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ESRCH) {
                return Err(error.into());
            }
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn parse_stat(pid: i32, stat: &[u8]) -> Result<Option<Process>> {
    let end = stat
        .iter()
        .rposition(|&c| c == b')')
        .ok_or("invalid process stat")?;
    let fields: Vec<_> = std::str::from_utf8(&stat[end + 1..])
        .map_err(|_| "invalid process stat encoding")?
        .split_whitespace()
        .collect();
    if fields.len() < 4 {
        return Err("incomplete process stat".into());
    }
    if matches!(fields[0], "Z" | "X" | "x") {
        return Ok(None);
    }
    if fields.len() < 20 {
        return Err("incomplete process start time".into());
    }
    Ok(Some(Process {
        pid,
        group: fields[2].parse().map_err(|_| "invalid process group")?,
        started: fields[19]
            .parse()
            .map_err(|_| "invalid process start time")?,
    }))
}

#[cfg(target_os = "linux")]
fn processes(group: i32, started: u64) -> Result<Vec<Process>> {
    let mut processes = Vec::new();
    for entry in std::fs::read_dir("/proc")? {
        let entry = entry?;
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        if unsafe { libc::getpgid(pid) } != group {
            continue;
        }
        let stat = match std::fs::read(entry.path().join("stat")) {
            Ok(stat) => stat,
            Err(error) if matches!(error.raw_os_error(), Some(libc::ENOENT | libc::ESRCH)) => {
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        if let Some(process) = parse_stat(pid, &stat)?
            && process.group == group
            && process.started >= started
        {
            processes.push(process);
        }
    }
    Ok(processes)
}

#[cfg(target_os = "macos")]
fn process_ids(group: Option<i32>) -> Result<Vec<i32>> {
    let mut pids = vec![0i32; 256];
    loop {
        let count = unsafe {
            *libc::__error() = 0;
            match group {
                Some(group) => libc::proc_listpgrppids(
                    group,
                    pids.as_mut_ptr().cast(),
                    std::mem::size_of_val(pids.as_slice()) as _,
                ),
                None => {
                    const PROC_UID_ONLY: u32 = 4;
                    let bytes = libc::proc_listpids(
                        PROC_UID_ONLY,
                        libc::getuid(),
                        pids.as_mut_ptr().cast(),
                        std::mem::size_of_val(pids.as_slice()) as _,
                    );
                    if bytes < 0 {
                        bytes
                    } else {
                        bytes / std::mem::size_of::<i32>() as i32
                    }
                }
            }
        };
        if count < 0 || (count == 0 && unsafe { *libc::__error() } != 0) {
            return Err(std::io::Error::last_os_error().into());
        }
        if (count as usize) < pids.len() {
            pids.truncate(count as usize);
            break;
        }
        pids.resize(pids.len() * 2, 0);
    }
    Ok(pids.into_iter().filter(|&pid| pid > 0).collect())
}

#[cfg(target_os = "macos")]
fn started(info: &libc::proc_bsdinfo) -> u64 {
    info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec
}

#[cfg(target_os = "macos")]
fn processes(group: i32, started_at: u64) -> Result<Vec<Process>> {
    let mut processes = Vec::new();
    for pid in process_ids(Some(group))? {
        let Some(info) = process_info(pid)? else {
            continue;
        };
        let born = started(&info);
        if born >= started_at {
            processes.push(Process {
                pid,
                group: info.pbi_pgid as i32,
                started: born,
            });
        }
    }
    Ok(processes)
}

#[cfg(target_os = "macos")]
fn process_info(pid: i32) -> Result<Option<libc::proc_bsdinfo>> {
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of_val(&info) as i32;
    let read = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if read <= 0 {
        let error = std::io::Error::last_os_error();
        return if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(None)
        } else {
            Err(error.into())
        };
    }
    if read != size {
        return Err("incomplete process info".into());
    }
    Ok((info.pbi_status != libc::SZOMB).then_some(info))
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
    fn responsibility_get_pid_responsible_for_pid(pid: i32) -> i32;
    fn responsibility_get_attribution_for_audittoken(
        token: *const u32,
        flags: i32,
    ) -> *mut libc::c_void;
    fn responsibility_identity_get_binary_signing_id(
        identity: *mut libc::c_void,
    ) -> *const libc::c_char;
    fn responsibility_identity_get_binary_path(identity: *mut libc::c_void) -> *const libc::c_char;
    fn responsibility_identity_release(identity: *mut libc::c_void);
}

#[cfg(target_os = "macos")]
fn audit_token(pid: i32) -> Option<[u32; 8]> {
    const PROC_PIDUNIQIDENTIFIERINFO: i32 = 17;
    const PROC_PIDUNIQIDENTIFIERINFO_SIZE: i32 = 56;
    const PROC_IDVERSION_INDEX: usize = 8;
    const AUDIT_TOKEN_PID_INDEX: usize = 5;
    const AUDIT_TOKEN_PIDVERSION_INDEX: usize = 7;

    let mut info = [0u32; 14];
    if unsafe {
        libc::proc_pidinfo(
            pid,
            PROC_PIDUNIQIDENTIFIERINFO,
            0,
            info.as_mut_ptr().cast(),
            PROC_PIDUNIQIDENTIFIERINFO_SIZE,
        )
    } != PROC_PIDUNIQIDENTIFIERINFO_SIZE
    {
        return None;
    }
    let mut token = [0; 8];
    token[AUDIT_TOKEN_PID_INDEX] = pid as u32;
    token[AUDIT_TOKEN_PIDVERSION_INDEX] = info[PROC_IDVERSION_INDEX];
    Some(token)
}

#[cfg(target_os = "macos")]
fn attributed_identity(token: &[u32; 8]) -> Option<(String, String)> {
    let identity = unsafe { responsibility_get_attribution_for_audittoken(token.as_ptr(), 0) };
    if identity.is_null() {
        return None;
    }
    let read = |pointer: *const libc::c_char| {
        if pointer.is_null() {
            None
        } else {
            unsafe { std::ffi::CStr::from_ptr(pointer) }
                .to_str()
                .ok()
                .map(str::to_owned)
        }
    };
    let signing_id = read(unsafe { responsibility_identity_get_binary_signing_id(identity) });
    let binary_path = read(unsafe { responsibility_identity_get_binary_path(identity) });
    unsafe {
        responsibility_identity_release(identity);
    }
    signing_id.zip(binary_path)
}

#[cfg(target_os = "macos")]
pub(super) fn attribution(pid: i32) -> Option<(String, String)> {
    attributed_identity(&audit_token(pid)?)
}

#[cfg(target_os = "macos")]
fn orphans(identity: &GroupIdentity, live: &[ProcessIdentity]) -> Result<Vec<i32>> {
    let (Some(signing_id), Some(binary_path)) = (
        identity.signing_id.as_deref(),
        identity.binary_path.as_deref(),
    ) else {
        return Ok(Vec::new());
    };
    Ok(process_ids(None)?
        .into_iter()
        .filter(|&pid| {
            if unsafe { responsibility_get_pid_responsible_for_pid(pid) } != pid {
                return false;
            }
            let Some(token) = audit_token(pid) else {
                return false;
            };
            if attributed_identity(&token)
                .is_none_or(|(id, path)| id != signing_id || path != binary_path)
            {
                return false;
            }
            !live.iter().any(|known| {
                known.pid == pid
                    && process_info(pid)
                        .ok()
                        .flatten()
                        .is_some_and(|info| started(&info) == known.started)
            })
        })
        .collect())
}

pub(crate) fn finish_orphans(identity: &GroupIdentity, live: &[ProcessIdentity]) -> Result<bool> {
    #[cfg(target_os = "linux")]
    {
        let _ = (identity, live);
        Ok(false)
    }
    #[cfg(target_os = "macos")]
    {
        if identity.signing_id.is_none() || identity.binary_path.is_none() {
            return Ok(false);
        }
        Ok(orphans(identity, live)?.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_snapshot_contains_caller_and_excludes_other_groups() {
        let group = unsafe { libc::getpgrp() };
        let processes = snapshot(group).unwrap();
        assert!(
            processes
                .iter()
                .any(|process| process.pid == std::process::id() as i32)
        );
        assert!(processes.iter().all(|process| process.group == group));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_zombie_has_no_responsibility() {
        unsafe extern "C" {
            fn responsibility_get_pid_responsible_for_pid(pid: i32) -> i32;
        }
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid == 0 {
            unsafe {
                libc::_exit(0);
            }
        }
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid as _,
                    &mut info,
                    libc::WEXITED | libc::WNOWAIT,
                )
            },
            0
        );
        assert_eq!(
            unsafe { responsibility_get_pid_responsible_for_pid(pid) },
            -1
        );
        assert_eq!(unsafe { libc::waitpid(pid, std::ptr::null_mut(), 0) }, pid);
    }

    #[test]
    fn a_pid_with_a_different_start_time_is_never_signalled() {
        let mut child = std::process::Command::new("/bin/sleep")
            .arg("100")
            .spawn()
            .unwrap();
        let pid = child.id() as i32;
        let identity = identity(pid).unwrap().unwrap();
        signal_identity(pid, identity.started.wrapping_add(1), libc::SIGKILL).unwrap();
        assert!(
            child.try_wait().unwrap().is_none(),
            "a mismatch must not signal"
        );
        signal_identity(pid, identity.started, libc::SIGKILL).unwrap();
        let status = child.wait().unwrap();
        assert!(!status.success());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn unproven_orphans_are_reported_and_never_signalled() {
        use std::time::{Duration, Instant};
        unsafe extern "C" {
            fn responsibility_spawnattrs_setdisclaim(
                attr: *mut libc::posix_spawnattr_t,
                value: i32,
            ) -> i32;
        }
        fn disclaimed(command: &[&str], argument: Option<&std::path::Path>) -> i32 {
            use std::ffi::CString;
            let mut attr: libc::posix_spawnattr_t = unsafe { std::mem::zeroed() };
            assert_eq!(unsafe { libc::posix_spawnattr_init(&mut attr) }, 0);
            assert_eq!(
                unsafe { responsibility_spawnattrs_setdisclaim(&mut attr, 1) },
                0
            );
            let mut args = command
                .iter()
                .map(|value| CString::new(*value).unwrap())
                .collect::<Vec<_>>();
            if let Some(argument) = argument {
                args.push(CString::new(argument.to_str().unwrap()).unwrap());
            }
            let path = CString::new(command[0]).unwrap();
            let mut pointers = args
                .iter()
                .map(|value| value.as_ptr().cast_mut())
                .collect::<Vec<_>>();
            pointers.push(std::ptr::null_mut());
            let mut pid = 0;
            let code = unsafe {
                libc::posix_spawn(
                    &mut pid,
                    path.as_ptr(),
                    std::ptr::null(),
                    &attr,
                    pointers.as_ptr(),
                    std::ptr::null_mut(),
                )
            };
            unsafe { libc::posix_spawnattr_destroy(&mut attr) };
            assert_eq!(code, 0);
            pid
        }
        fn wait_for<T: std::str::FromStr>(file: &std::path::Path, until: Instant) -> T {
            loop {
                if let Ok(text) = std::fs::read_to_string(file)
                    && let Ok(value) = text.trim().parse()
                {
                    return value;
                }
                assert!(Instant::now() < until, "{} was not written", file.display());
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        fn reap(pid: i32) {
            let mut status = 0;
            loop {
                let result = unsafe { libc::waitpid(pid, &mut status, 0) };
                if result >= 0
                    || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
                {
                    return;
                }
            }
        }

        let root = std::env::temp_dir().join(format!("os-orphans-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let child_path = root.join("child");
        let shell = disclaimed(
            &[
                "/bin/sh",
                "-c",
                "/bin/sleep 100 & echo $! > \"$1\"; sleep 1",
                "sh",
            ],
            Some(&child_path),
        );
        let child: i32 = wait_for(&child_path, Instant::now() + Duration::from_secs(10));
        let saved = loop {
            if let Some(saved) = attribution(shell) {
                break saved;
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        reap(shell);
        assert!(unsafe { libc::kill(child, 0) } == 0);
        let saved_group = GroupIdentity {
            pgid: 0,
            epoch: String::new(),
            started: 0,
            roots: Vec::new(),
            anchor: None,
            worker: None,
            cgroup: None,
            signing_id: Some(saved.0),
            binary_path: Some(saved.1),
        };
        let candidates = orphans(&saved_group, &[]).unwrap();
        assert!(
            candidates.contains(&child),
            "an orphan of the disclaimed program is a candidate: {candidates:?}"
        );
        assert!(!finish_orphans(&saved_group, &[]).unwrap());
        assert!(
            unsafe { libc::kill(child, 0) } == 0,
            "reporting must not signal the orphan"
        );
        let known = vec![identity(child).unwrap().unwrap()];
        assert!(!orphans(&saved_group, &known).unwrap().contains(&child));
        unsafe { libc::kill(child, libc::SIGKILL) };

        let same = disclaimed(&["/bin/sleep", "100"], None);
        let same_identity = loop {
            if let Some((signing_id, binary_path)) = attribution(same) {
                break GroupIdentity {
                    pgid: 0,
                    epoch: String::new(),
                    started: 0,
                    roots: Vec::new(),
                    anchor: None,
                    worker: None,
                    cgroup: None,
                    signing_id: Some(signing_id),
                    binary_path: Some(binary_path),
                };
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        unsafe { libc::kill(same, libc::SIGKILL) };
        reap(same);
        let another = disclaimed(&["/bin/sleep", "100"], None);
        assert!(
            orphans(&same_identity, &[]).unwrap().contains(&another),
            "a same signing id orphan must be reported instead of silently ignored"
        );
        assert!(unsafe { libc::kill(another, 0) } == 0);
        unsafe { libc::kill(another, libc::SIGKILL) };
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn stat_handles_command_delimiters_and_dead_processes() {
        let stat = format!("42 (a ) b) S 1 7 8 {} 1234", ["0"; 15].join(" "));
        assert_eq!(
            parse_stat(42, stat.as_bytes()).unwrap(),
            Some(Process {
                pid: 42,
                group: 7,
                started: 1234
            })
        );
        assert_eq!(parse_stat(42, b"42 (a) Z 1 7 8").unwrap(), None);
        assert_eq!(parse_stat(42, b"42 (a) X 1 -1 8").unwrap(), None);
        assert!(parse_stat(42, b"42 (a) S 1 invalid 8").is_err());
        assert!(parse_stat(42, b"42 (a) S").is_err());
    }
}

#[cfg(test)]
mod measurement {
    use super::*;
    #[test]
    #[ignore]
    fn measure_ownership_scan() {
        use std::io::{BufRead, Write};
        use std::process::{Command, Stdio};
        let mut worker=Command::new("python3").args(["-c","import os,sys\np=os.fork()\nif p==0:os._exit(0)\nos.waitid(os.P_PID,p,os.WEXITED|os.WNOWAIT)\nprint('ready',flush=True)\nsys.stdin.read(1)\nos.waitpid(p,0)"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let mut ready = String::new();
        std::io::BufReader::new(worker.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        assert_eq!(ready, "ready\n");
        for _ in 0..3 {
            #[cfg(target_os = "linux")]
            let total = std::fs::read_dir("/proc")
                .unwrap()
                .filter_map(|p| p.ok())
                .filter(|p| p.file_name().to_string_lossy().parse::<i32>().is_ok())
                .count();
            let start = std::time::Instant::now();
            let (living, count) = owned(unsafe { libc::getpid() }, worker.id() as i32).unwrap();
            let elapsed = start.elapsed();
            assert!(living.is_empty());
            #[cfg(target_os = "linux")]
            eprintln!("process_table_size={total}");
            eprintln!(
                "ownership_scan candidates={count} environment_reads=0 elapsed_us={}",
                elapsed.as_micros()
            );
        }
        worker.stdin.take().unwrap().write_all(b"G").unwrap();
        assert!(worker.wait().unwrap().success());
    }
}

pub(super) fn epoch() -> Result<String> {
    #[cfg(target_os = "linux")]
    {
        Ok(format!(
            "{}:{:?}",
            std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?.trim(),
            std::fs::read_link("/proc/self/ns/pid")?
        ))
    }
    #[cfg(target_os = "macos")]
    {
        let mut bytes = [0u8; 128];
        let mut len = bytes.len();
        if unsafe {
            libc::sysctlbyname(
                c"kern.bootsessionuuid".as_ptr(),
                bytes.as_mut_ptr().cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        } < 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(String::from_utf8_lossy(&bytes[..len])
            .trim_end_matches('\0')
            .to_string())
    }
}

#[cfg(target_os = "linux")]
pub(super) fn subreaper() -> Result<()> {
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn reap_adopted(managed: &[i32]) {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return;
    };
    for task in tasks.flatten() {
        let Ok(children) = std::fs::read_to_string(task.path().join("children")) else {
            continue;
        };
        for pid in children
            .split_whitespace()
            .filter_map(|pid| pid.parse::<i32>().ok())
            .filter(|pid| !managed.contains(pid))
        {
            unsafe {
                libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG);
            }
        }
    }
}
