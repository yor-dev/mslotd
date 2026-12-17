#![allow(dead_code)]

pub mod admin;

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub const HANG_TIMEOUT: Duration = Duration::from_secs(180);

pub struct TestRuntime {
    tempdir: PathBuf,
    root: PathBuf,
    daemon: Option<Child>,
    bin_path: PathBuf,
    daemon_stderr_path: PathBuf,
    env_vars: Vec<(String, String)>,
}

impl TestRuntime {
    pub fn new() -> Self {
        Self::with_env(&[("MSLOTD_GPU_COUNT", "1"), ("MSLOTD_GPU_MODEL", "Test-GPU")])
    }

    pub fn with_env(env_vars: &[(&str, &str)]) -> Self {
        Self::with_binary(Path::new(env!("CARGO_BIN_EXE_mslotd")), env_vars)
    }

    pub fn with_binary(binary: &Path, env_vars: &[(&str, &str)]) -> Self {
        let tempdir = unique_tempdir();
        let root = tempdir.join("mslotd-root");
        std::fs::create_dir_all(&root).expect("create mslotd root");
        std::fs::write(tempdir.join("no-config"), "").unwrap();
        let bin_path = binary.to_path_buf();
        let daemon_stderr_path = tempdir.join("daemon.stderr.log");
        let mut runtime = Self {
            tempdir,
            root,
            daemon: None,
            bin_path,
            daemon_stderr_path,
            env_vars: env_vars
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect(),
        };
        runtime.spawn_daemon();
        runtime.wait_for_daemon_ready();
        runtime
    }

    pub fn command(&self) -> Command {
        let mut command = Command::new(&self.bin_path);
        command.env("MSLOTD_ROOT", &self.root);
        command.env("MSLOTD_CONFIG", self.tempdir.join("no-config"));
        command.env("USER", "mslotd-test");
        command.envs(self.env_vars.iter().map(|(key, value)| (key, value)));
        command.current_dir(self.root_dir());
        command
    }

    pub fn run_checked(&self, args: &[&str]) -> String {
        let output = self.run(args);
        assert!(
            output.status.success(),
            "command failed: {:?}\nstatus: {:?}\nstdout:\n{}\nstderr:\n{}",
            args,
            output.status.code(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        String::from_utf8(output.stdout)
            .expect("stdout utf8")
            .trim()
            .to_string()
    }

    pub fn run_output(&self, args: &[&str]) -> Output {
        self.run(args)
    }

    pub fn submit_batch(&self, args: &[&str]) -> i64 {
        self.run_checked(args).parse::<i64>().expect("parse job id")
    }

    pub fn submit_pending_afterok(&self, blocker_partition: &str, args: &[&str]) -> (i64, i64) {
        let blocker_job_id = self.submit_batch(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            blocker_partition,
            "--wrap",
            "while [ ! -e release-blocker ]; do sleep 0.05; done",
        ]);
        let dependency = format!("afterok:{blocker_job_id}");
        let mut command = vec![
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--dependency",
            &dependency,
        ];
        command.extend_from_slice(args);
        let job_id = self.submit_batch(&command);

        self.wait_for_job_state(job_id, "PENDING");

        (blocker_job_id, job_id)
    }

    pub fn release(&self, name: &str) {
        std::fs::write(self.root.join(format!("release-{name}")), "").unwrap();
    }

    pub fn wait_for_exit_status(&self) {
        self.wait_for_condition(|| {
            fn contains_status(path: &Path) -> bool {
                std::fs::read_dir(path).unwrap().flatten().any(|entry| {
                    let path = entry.path();
                    if path.is_dir() {
                        contains_status(&path)
                    } else {
                        entry.file_name() == "result.json"
                            && std::fs::read(path).is_ok_and(|value| {
                                serde_json::from_slice::<serde_json::Value>(&value).is_ok_and(
                                    |result| {
                                        result["tasks"]
                                            .as_array()
                                            .is_some_and(|tasks| !tasks.is_empty())
                                    },
                                )
                            })
                    }
                })
            }
            contains_status(&self.root)
        });
    }

    pub fn wait_for_job_state(&self, job_id: i64, expected_state: &str) -> String {
        let deadline = Instant::now() + HANG_TIMEOUT;
        loop {
            let state = self.job_state(job_id);
            if state == expected_state {
                return state;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for job {job_id} to reach {expected_state}; last state: {state}"
            );
            thread::sleep(Duration::from_millis(100));
        }
    }

    pub fn wait_for_job_state_in(&self, job_id: i64, expected_states: &[&str]) -> String {
        let deadline = Instant::now() + HANG_TIMEOUT;
        loop {
            let state = self.job_state(job_id);
            if expected_states.iter().any(|expected| *expected == state) {
                return state;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for job {job_id} to reach one of {:?}; last state: {state}",
                expected_states
            );
            thread::sleep(Duration::from_millis(100));
        }
    }

    pub fn assert_job_state_stable(&self, job_id: i64, expected_state: &str) {
        assert_eq!(self.job_state(job_id), expected_state);
        let barrier = self.submit_batch(&[
            "sbatch",
            "-t",
            "1",
            "--begin",
            "now+3600seconds",
            "--job-name",
            "stability-barrier",
            "--parsable",
            "--wrap",
            "true",
        ]);
        assert_eq!(self.job_state(job_id), expected_state);
        self.run_checked(&["scancel", &barrier.to_string()]);
        assert_eq!(self.job_state(barrier), "CANCELLED");
        assert_eq!(self.job_state(job_id), expected_state);
    }

    pub fn scontrol_show_job(&self, job_id: i64) -> String {
        self.run_checked(&["scontrol", "show", "job", &job_id.to_string()])
    }

    pub fn assert_job_details_contains(&self, job_id: i64, expected: &[&str]) {
        let details = self.scontrol_show_job(job_id);
        for needle in expected {
            assert!(details.contains(needle), "details:\n{details}");
        }
    }

    pub fn sacct_lines(&self, fields: &str) -> Vec<String> {
        self.run_checked(&["sacct", "--parsable2", "--noheader", "--format", fields])
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(ToString::to_string)
            .collect()
    }

    #[track_caller]
    pub fn wait_for_condition<F>(&self, mut check: F)
    where
        F: FnMut() -> bool,
    {
        let deadline = Instant::now() + HANG_TIMEOUT;
        loop {
            if check() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for test condition"
            );
            thread::sleep(Duration::from_millis(100));
        }
    }

    pub fn wait_for_file<T: std::str::FromStr>(&self, name: impl AsRef<Path>) -> T {
        let path = self.root.join(name);
        let mut value = None;
        self.wait_for_condition(|| {
            value = std::fs::read_to_string(&path)
                .ok()
                .filter(|text| !text.trim().is_empty())
                .and_then(|text| text.trim().parse().ok());
            value.is_some()
        });
        value.unwrap()
    }

    pub fn root_dir(&self) -> &Path {
        &self.root
    }

    pub fn daemon_pid(&self) -> u32 {
        self.daemon.as_ref().unwrap().id()
    }

    pub fn stop_daemon(&mut self) {
        if let Some(mut daemon) = self.daemon.take() {
            if let Ok(None) = daemon.try_wait() {
                let _ = daemon.kill();
            }
            let _ = daemon.wait();
        }
    }

    pub fn restart_daemon(&mut self) {
        self.stop_daemon();
        self.spawn_daemon();
        self.wait_for_daemon_ready();
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command()
            .args(args)
            .output()
            .unwrap_or_else(|error| panic!("failed to run {:?}: {error}", args))
    }

    fn job_state(&self, job_id: i64) -> String {
        let db = rusqlite::Connection::open(self.root.join("lib/state.db")).unwrap();
        let array: (Option<i64>, Option<i32>) = db
            .query_row(
                "SELECT array_job_id, array_task_id FROM jobs WHERE id=?1",
                [job_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let reference = match array {
            (Some(array), Some(index)) => format!("{array}_{index}"),
            _ => job_id.to_string(),
        };
        self.run_checked(&["scontrol", "show", "job", &reference])
            .split_whitespace()
            .find_map(|word| word.strip_prefix("JobState="))
            .unwrap_or("")
            .to_string()
    }

    fn wait_for_daemon_ready(&mut self) {
        let socket_path = self.root.join("run/mslotd.sock");
        let deadline = Instant::now() + HANG_TIMEOUT;
        loop {
            if socket_path.exists() {
                let output = self.run(&["sinfo", "--noheader"]);
                if output.status.success() {
                    return;
                }
            }

            match self.daemon.as_mut().expect("daemon process").try_wait() {
                Ok(Some(status)) => {
                    panic!(
                        "daemon exited before becoming ready: {status}\nstderr:\n{}",
                        self.daemon_stderr()
                    )
                }
                Ok(None) => {}
                Err(error) => panic!("failed to check daemon status: {error}"),
            }

            assert!(
                Instant::now() < deadline,
                "timed out waiting for daemon socket at {}",
                socket_path.display()
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn daemon_stderr(&self) -> String {
        std::fs::read_to_string(&self.daemon_stderr_path).unwrap_or_default()
    }

    fn settle_jobs(&self) -> Result<(), Box<dyn std::error::Error>> {
        let conn = rusqlite::Connection::open(self.root.join("lib/state.db"))?;
        let mut statement = conn.prepare("SELECT id FROM jobs WHERE parent_job_id IS NULL AND state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')")?;
        let jobs = statement
            .query_map([], |row| row.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for command in ["Cancel", "WaitSubmission"] {
            for job in &jobs {
                let mut stream = UnixStream::connect(self.root.join("run/mslotd.sock"))?;
                stream.set_read_timeout(Some(HANG_TIMEOUT))?;
                writeln!(stream, "{{\"{command}\":{{\"job_id\":{job}}}}}")?;
                let mut reader = BufReader::new(stream);
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line)? == 0 {
                        return Err("daemon closed fixture cleanup connection".into());
                    }
                    let response: serde_json::Value = serde_json::from_str(&line)?;
                    if command == "Cancel" || response.get("TerminalSummary").is_some() {
                        break;
                    }
                    if let Some(error) = response.get("Error") {
                        return Err(format!("fixture cleanup failed: {error}").into());
                    }
                }
            }
        }
        Ok(())
    }

    fn spawn_daemon(&mut self) {
        let daemon_stderr = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.daemon_stderr_path)
            .expect("open daemon log");
        let mut command = Command::new(&self.bin_path);
        command
            .arg("daemon")
            .env("MSLOTD_ROOT", &self.root)
            .env("MSLOTD_CONFIG", self.tempdir.join("no-config"))
            .env("USER", "mslotd-test")
            .envs(self.env_vars.iter().map(|(key, value)| (key, value)))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(daemon_stderr));
        if let Some((_, fd)) = self
            .env_vars
            .iter()
            .find(|(key, _)| key == "MSLOTD_KEEPER_TEST_FD")
        {
            use std::os::unix::process::CommandExt;
            let fd: i32 = fd.parse().unwrap();
            unsafe {
                command.pre_exec(move || {
                    if nix::libc::fcntl(fd, nix::libc::F_SETFD, 0) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        self.daemon = Some(command.spawn().expect("spawn daemon"));
    }
}

impl Drop for TestRuntime {
    fn drop(&mut self) {
        if self
            .daemon
            .as_mut()
            .is_some_and(|daemon| matches!(daemon.try_wait(), Ok(None)))
            && let Err(error) = self.settle_jobs()
        {
            assert!(thread::panicking(), "fixture cleanup failed: {error}");
        }
        self.stop_daemon();
        if let Ok(conn) = rusqlite::Connection::open(self.root.join("lib/state.db"))
            && let Ok(mut stmt) = conn.prepare("SELECT DISTINCT pgid FROM jobs WHERE pgid > 0 AND state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')")
            && let Ok(groups) = stmt.query_map([], |row| row.get::<_, i32>(0))
        {
            for pgid in groups.flatten() {
                let _ = nix::sys::signal::killpg(
                    nix::unistd::Pid::from_raw(pgid),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
        }
        let _ = std::fs::remove_dir_all(&self.tempdir);
    }
}

fn unique_tempdir() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nonce = NEXT.fetch_add(1, Ordering::Relaxed);
    let base = PathBuf::from("/tmp");
    for attempt in 0..1000u32 {
        let path = base.join(format!(
            "mslotd-test-{}-{}-{attempt}",
            std::process::id(),
            nonce
        ));
        match std::fs::create_dir(&path) {
            Ok(()) => return path.canonicalize().expect("canonical tempdir"),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => panic!("failed to create tempdir {}: {error}", path.display()),
        }
    }
    panic!("failed to allocate unique tempdir");
}

pub fn user_name() -> String {
    let output = Command::new("id").arg("-un").output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}
