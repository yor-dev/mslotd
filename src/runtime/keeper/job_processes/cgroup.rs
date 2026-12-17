use crate::app::error::Result;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use super::super::AttemptId;

// Job cgroups are namespaced by a key derived from the daemon's runtime root:
// job numbers start at 1 for every daemon, so two daemons sharing one writable
// cgroup parent (two manual `mslotd daemon` from one desktop terminal scope,
// or the per-test daemons of a parallel test run) would otherwise create,
// keep, and kill each other's `job-<id>-<gen>` directories. The namespace is
// stable across daemon restarts and `mslotd update`, which keep the same root,
// so the restarted daemon still owns and cleans up its previous jobs.
pub(crate) struct Owner {
    root: PathBuf,
    namespace: String,
}

impl Owner {
    pub(crate) fn detect(key: &str) -> Result<Option<Self>> {
        #[cfg(target_os = "linux")]
        {
            let Ok(text) = fs::read_to_string("/proc/self/cgroup") else {
                return Ok(None);
            };
            let Some(path) = text.lines().find_map(|line| line.strip_prefix("0::")) else {
                return Ok(None);
            };
            let root = Path::new("/sys/fs/cgroup").join(path.trim_start_matches('/'));
            let probe = root.join(format!(".mslotd-probe-{}", std::process::id()));
            if fs::create_dir(&probe).is_err() {
                let _ = fs::remove_dir(&probe);
                if fs::create_dir(&probe).is_err() {
                    return Ok(None);
                }
            }
            let usable = probe.join("cgroup.kill").exists();
            let _ = fs::remove_dir(&probe);
            Ok(usable.then_some(Self {
                root,
                namespace: namespace(key),
            }))
        }
        #[cfg(target_os = "macos")]
        {
            let _ = key;
            Ok(None)
        }
    }

    pub(crate) fn create(&self, id: AttemptId) -> Result<PathBuf> {
        let path = self.path(id);
        if path.exists() {
            let _ = kill(&path);
        }
        fs::create_dir(&path)?;
        Ok(path)
    }

    // The cgroup name this daemon gives an attempt, before anything about the
    // attempt has been saved. Restore keeps these paths alive so a daemon
    // restart cannot kill an anchor that joined its cgroup moments before.
    pub(crate) fn path(&self, id: AttemptId) -> PathBuf {
        self.root.join(format!(
            "job-{}-{}-{}",
            self.namespace, id.job, id.generation
        ))
    }

    // Only entries in this daemon's namespace are collected. Pre-namespace
    // `job-<id>-<gen>` directories from an updated daemon are left alone:
    // its tracked jobs are kept through the attempt's own saved path, and an
    // untracked leftover cannot be told apart from another daemon's live
    // legacy job.
    pub(crate) fn cleanup(&self, keep: &BTreeSet<PathBuf>) -> Result<()> {
        let prefix = format!("job-{}-", self.namespace);
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let path = entry.path();
            if !path.is_dir() || !entry.file_name().to_string_lossy().starts_with(&prefix) {
                continue;
            }
            if !keep.contains(&path) {
                let _ = kill(&path);
            }
        }
        Ok(())
    }
}

// Four bytes of FNV-1a: filesystem-safe, dependency-free, and stable for a
// given runtime root. Collisions across different roots are not a concern at
// this width for a personal scheduler.
#[cfg(target_os = "linux")]
fn namespace(key: &str) -> String {
    let mut hash = 2166136261u32;
    for byte in key.bytes() {
        hash = (hash ^ u32::from(byte)).wrapping_mul(16777619);
    }
    format!("{hash:08x}")
}

// Some(warning) when this process could not be placed in the job cgroup; the
// caller must then run untracked so a lost keeper leaves unconfirmed orphans.
pub(crate) fn join(path: Option<&Path>) -> Option<String> {
    let path = path?;
    #[cfg(target_os = "linux")]
    {
        if fs::write(path.join("cgroup.procs"), std::process::id().to_string()).is_ok() {
            return None;
        }
        let write = std::io::Error::last_os_error();
        match attach_through_systemd(path) {
            Ok(()) => None,
            Err(attached) => Some(format!(
                "cannot join cgroup {}: {}; {}; detached descendants of a lost keeper stay unconfirmed",
                path.display(),
                write,
                attached
            )),
        }
    }
    #[cfg(target_os = "macos")]
    {
        let _ = path;
        None
    }
}

// Moving into the job cgroup needs write access to the common ancestor of the
// source and destination cgroups, which a login session does not own. The user
// manager can ask the system manager to move us instead, so try that next.
#[cfg(target_os = "linux")]
fn attach_through_systemd(path: &Path) -> std::result::Result<(), String> {
    use std::process::Command;
    let unit = path
        .parent()
        .and_then(|parent| parent.file_name())
        .map(|name| name.to_string_lossy().into_owned())
        .ok_or_else(|| "job cgroup has no unit parent".to_string())?;
    let subcgroup = path
        .file_name()
        .map(|name| format!("/{}", name.to_string_lossy()))
        .ok_or_else(|| "job cgroup has no name".to_string())?;
    let call = Command::new("busctl")
        .args([
            "--user",
            "call",
            "org.freedesktop.systemd1",
            "/org/freedesktop/systemd1",
            "org.freedesktop.systemd1.Manager",
            "AttachProcessesToUnit",
            "ssau",
            &unit,
            &subcgroup,
            "1",
            &std::process::id().to_string(),
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .output()
        .map_err(|error| format!("systemd attach unavailable: {error}"))?;
    if call.status.success() {
        return Ok(());
    }
    Err(format!(
        "systemd attach failed: {}",
        String::from_utf8_lossy(&call.stderr).trim()
    ))
}

pub(crate) fn kill(path: &Path) -> Result<bool> {
    match fs::write(path.join("cgroup.kill"), "1") {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error.into()),
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match fs::read_to_string(path.join("cgroup.procs")) {
            Ok(procs) if procs.trim().is_empty() => break,
            Ok(_) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(_) => return Ok(false),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            Err(error) => return Err(error.into()),
        }
    }
    for _ in 0..20 {
        match prune(path) {
            Ok(true) => return Ok(true),
            Ok(false) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(false)
}

// Ok(true) when the cgroup is gone, Ok(false) when something still blocks its
// removal. A task may leave sub-cgroups behind, so empty the tree bottom-up
// before removing the job cgroup itself.
fn prune(path: &Path) -> std::io::Result<bool> {
    let children = match fs::read_dir(path) {
        Ok(children) => children,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error),
    };
    for child in children {
        let child = child?;
        if child.file_type()?.is_dir() && !prune(&child.path())? {
            return Ok(false);
        }
    }
    match fs::remove_dir(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) if is_busy(&error) => Ok(false),
        Err(error) => Err(error),
    }
}

fn is_busy(error: &std::io::Error) -> bool {
    matches!(error.kind(), std::io::ErrorKind::DirectoryNotEmpty)
        || error.raw_os_error() == Some(nix::libc::EBUSY)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::process::Command;

    #[test]
    fn a_delegated_job_cgroup_collects_a_detached_child() {
        let Some(owner) = Owner::detect("owner-probe-a").unwrap() else {
            return;
        };
        let id = AttemptId {
            job: 999_999,
            generation: 0,
        };
        let path = owner.create(id).unwrap();
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg(format!(
                "echo $$ > {}/cgroup.procs; /bin/sleep 100 & wait",
                path.display()
            ))
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while fs::read_to_string(path.join("cgroup.procs"))
            .is_ok_and(|procs| procs.trim().is_empty())
        {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(kill(&path).unwrap());
        assert!(!path.exists());
        let _ = child.wait();
    }

    #[test]
    fn a_collected_job_cgroup_with_sub_cgroups_is_fully_removed() {
        let Some(owner) = Owner::detect("owner-probe-b").unwrap() else {
            return;
        };
        let id = AttemptId {
            job: 999_998,
            generation: 3,
        };
        let path = owner.create(id).unwrap();
        fs::create_dir_all(path.join("leaf/inner")).unwrap();
        assert!(
            kill(&path).unwrap(),
            "sub-cgroups must not keep the job cgroup"
        );
        assert!(!path.exists());
    }

    #[test]
    fn an_unjoinable_cgroup_reports_a_warning_instead_of_failing() {
        let root = std::env::temp_dir().join(format!("cgroup-join-{}", std::process::id()));
        let path = root.join("job-1-2");
        fs::create_dir_all(path.join("cgroup.procs")).unwrap();
        let warning = join(Some(&path)).expect("a cgroup that cannot be joined must warn");
        assert!(warning.contains("unconfirmed"), "{warning}");
        assert!(
            !fs::read_to_string("/proc/self/cgroup")
                .unwrap()
                .contains("job-1-2"),
            "the test process must not have moved into the fake cgroup"
        );
        fs::remove_dir_all(root).unwrap();
    }

    // Two daemons share this cgroup root whenever they run under the same
    // writable scope, and every daemon's job ids start at 1, so the namespaces
    // are what keeps them from killing each other's jobs. The second owner
    // reuses the most collision-prone number on purpose.
    #[test]
    fn owners_sharing_one_root_never_kill_each_others_jobs() {
        let (Some(first), Some(second)) = (
            Owner::detect("daemon-probe-first").unwrap(),
            Owner::detect("daemon-probe-second").unwrap(),
        ) else {
            return;
        };
        let id = AttemptId {
            job: 4,
            generation: 0,
        };
        let first_job = first.create(id).unwrap();
        let second_job = second.create(id).unwrap();
        assert_ne!(first_job, second_job, "namespaces must separate the ids");

        let mut shell = Command::new("/bin/sh")
            .arg("-c")
            .arg(format!(
                "echo $$ > {}/cgroup.procs; /bin/sleep 300 & wait",
                second_job.display()
            ))
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while fs::read_to_string(second_job.join("cgroup.procs"))
            .is_ok_and(|procs| procs.trim().is_empty())
        {
            assert!(Instant::now() < deadline, "job never moved into its cgroup");
            std::thread::sleep(Duration::from_millis(10));
        }

        first.cleanup(&BTreeSet::new()).unwrap();
        assert!(
            !first_job.exists(),
            "the sweeping daemon collected its own empty job"
        );
        let _ = shell.kill();
        let _ = shell.wait();
        assert!(
            second_job.join("cgroup.procs").exists(),
            "the neighbor daemon's cleanup must not touch another daemon's job"
        );
        assert!(
            kill(&second_job).unwrap(),
            "the surviving owner can still clean its own job"
        );
    }
}
