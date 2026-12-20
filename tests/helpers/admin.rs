use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use super::HANG_TIMEOUT;

const FAKE_COMMANDS: &str = r#"#!/bin/sh
printf '%s\n' "$0 $*" >> "$HOME/services.log"
name=${0##*/}
pidfile="$HOME/service.pid"
binary="$HOME/install/bin/mslotd"

start_daemon() {
  if [ -f "$HOME/reject_basic" ] && grep -q '^MSLOTD_PRIORITY_TYPE=basic$' "$HOME/.config/mslotd/mslotd.env"; then
    echo "rejected basic" >&2
    exit 1
  fi
  if [ -f "$pidfile" ]; then
    kill "$(cat "$pidfile")" 2>/dev/null
    wait_for_exit "$(cat "$pidfile")"
  fi
  nohup "$binary" daemon </dev/null >"$HOME/daemon.log" 2>&1 &
  echo $! >"$pidfile"
  touch "$HOME/service_loaded"
}

wait_for_exit() {
  i=0
  while [ $i -lt 100 ] && kill -0 "$1" 2>/dev/null; do
    sleep 0.1
    i=$((i+1))
  done
}

stop_daemon() {
  if [ -f "$HOME/fail_stop" ]; then
    return 1
  fi
  if [ -f "$pidfile" ]; then
    kill "$(cat "$pidfile")" 2>/dev/null
    wait_for_exit "$(cat "$pidfile")"
    rm -f "$pidfile"
  fi
  if [ -f "$HOME/service_loaded" ]; then
    rm -f "$HOME/service_loaded"
    return 0
  fi
  return 1
}

case "$name" in
  launchctl)
    case "$1" in
      bootstrap)
        if [ -f "$HOME/fail_bootstrap" ] || [ -f "$HOME/linger_remaining" ]; then
          echo "Bootstrap failed: 5: Input/output error" >&2
          exit 5
        fi
        start_daemon
        exit 0;;
      bootout)
        stop_daemon || exit $?
        if [ -f "$HOME/linger" ]; then
          cp "$HOME/linger" "$HOME/linger_remaining"
        fi
        exit 0;;
      print)
        if [ -f "$HOME/linger_remaining" ]; then
          remaining=$(cat "$HOME/linger_remaining")
          if [ "$remaining" -gt 0 ]; then
            echo $((remaining-1)) >"$HOME/linger_remaining"
            printf 'program = %s\n' "$(cat "$HOME/service_program")"
            exit 0
          fi
          rm -f "$HOME/linger_remaining" "$HOME/service_loaded"
        fi
        if [ -f "$HOME/service_loaded" ]; then
          printf 'program = %s\n' "$(cat "$HOME/service_program")"
          exit 0
        fi
        exit 1;;
    esac;;
  systemctl)
    case "$*" in
      *"show mslotd.service"*)
        if [ -f "$HOME/service_loaded" ]; then
          printf 'ExecStart={ path=/usr/bin/env ; argv[]=/usr/bin/env %s daemon ; ignore_errors=no }\n' "$(cat "$HOME/service_program")"
        else
          printf '\n'
        fi
        exit 0;;
      *"enable --now mslotd.service"*) start_daemon; exit 0;;
      *"disable mslotd.service"*) rm -f "$HOME/service_loaded"; exit 0;;
      *"--user stop mslotd.service"*) stop_daemon; exit $?;;
      *"is-active --quiet mslotd.service"*) [ -f "$HOME/service_loaded" ]; exit $?;;
      *"daemon-reload"*) exit 0;;
    esac;;
  loginctl) exit 0;;
  cargo)
    command=$1
    root=""
    shift
    while [ $# -gt 0 ]; do
      if [ "$1" = "--root" ]; then root=$2; shift; fi
      shift
    done
    case "$command" in
      install)
        if [ -f "$HOME/fail_cargo" ]; then
          echo "error: could not compile mslotd as a dependency" >&2
          exit 101
        fi
        mkdir -p "$root/bin"
        stage="$root/bin/.mslotd.$$.tmp"
        cp "$HOME/new-binary" "$stage"
        chmod 755 "$stage"
        mv -f "$stage" "$root/bin/mslotd"
        echo "Installing mslotd v0.1.0 (https://github.com/yor-dev/mslotd?rev=fake1234)" >&2
        exit 0;;
      uninstall) rm -f "$root/bin/mslotd"; exit 0;;
    esac;;
esac
exit 0
"#;

const NEW_BINARY: &str = r#"#!/bin/sh
echo new-binary >"$HOME/new-binary-started"
exec sleep 1000
"#;

pub struct Admin {
    temp: PathBuf,
    pub home: PathBuf,
    pub runtime: PathBuf,
    pub install_root: PathBuf,
    manual: Option<Child>,
}

impl Admin {
    pub fn new() -> Self {
        let temp = unique_tempdir();
        let home = temp.join("home");
        let runtime = temp.join("runtime");
        let install_root = home.join("install");
        let bin_dir = home.join("fakebin");
        fs::create_dir_all(install_root.join("bin")).unwrap();
        fs::create_dir_all(&bin_dir).unwrap();
        fs::create_dir_all(home.join(".config/mslotd")).unwrap();
        fs::create_dir_all(&runtime).unwrap();
        let binary = install_root.join("bin/mslotd");
        // A forked child can inherit an in-process write handle and make exec of
        // the copy fail with ETXTBSY, so copy it in a separate process.
        let status = Command::new("cp")
            .arg(env!("CARGO_BIN_EXE_mslotd"))
            .arg(&binary)
            .status()
            .unwrap();
        assert!(status.success());
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o755)).unwrap();
        for name in ["launchctl", "systemctl", "loginctl", "cargo"] {
            let file = bin_dir.join(name);
            fs::write(&file, FAKE_COMMANDS).unwrap();
            fs::set_permissions(file, fs::Permissions::from_mode(0o755)).unwrap();
        }
        fs::write(home.join("new-binary"), NEW_BINARY).unwrap();
        fs::set_permissions(home.join("new-binary"), fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(home.join("service_program"), binary.display().to_string()).unwrap();
        let admin = Self {
            temp,
            home,
            runtime,
            install_root,
            manual: None,
        };
        admin.write_config(&format!(
            "MSLOTD_ROOT=\"{}\"\nMSLOTD_CPU_COUNT=4\nMSLOTD_MEMORY_MB=4096\nMSLOTD_GPU_COUNT=0\n",
            admin.runtime.display()
        ));
        admin
    }

    pub fn write_config(&self, contents: &str) {
        fs::write(self.config(), contents).unwrap();
    }

    pub fn config(&self) -> PathBuf {
        self.home.join(".config/mslotd/mslotd.env")
    }

    pub fn binary(&self) -> PathBuf {
        self.install_root.join("bin/mslotd")
    }

    pub fn set_service_program(&self, program: impl AsRef<Path>) {
        fs::write(
            self.home.join("service_program"),
            program.as_ref().display().to_string(),
        )
        .unwrap();
    }

    pub fn service_loaded(&self) -> bool {
        self.home.join("service_loaded").exists()
    }

    pub fn service_pid(&self) -> Option<i32> {
        fs::read_to_string(self.home.join("service.pid"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    pub fn definition(&self) -> PathBuf {
        self.home.join(if cfg!(target_os = "macos") {
            "Library/LaunchAgents/local.mslotd.plist"
        } else {
            ".config/systemd/user/mslotd.service"
        })
    }

    pub fn command(&self, args: &[&str]) -> Command {
        self.command_for(&self.binary(), args)
    }

    fn command_for(&self, binary: &Path, args: &[&str]) -> Command {
        let mut command = Command::new(binary);
        command
            .args(args)
            .env("HOME", &self.home)
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.home.join("fakebin").display()),
            )
            .env("USER", "mslotd-test")
            .env_remove("MSLOTD_ROOT")
            .env_remove("MSLOTD_CONFIG")
            .current_dir(&self.temp);
        command
    }

    pub fn run(&self, args: &[&str]) -> Output {
        self.command(args)
            .output()
            .unwrap_or_else(|error| panic!("failed to run {args:?}: {error}"))
    }

    #[track_caller]
    pub fn checked(&self, args: &[&str]) -> Output {
        let output = self.run(args);
        assert!(
            output.status.success(),
            "{args:?} failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        output
    }

    pub fn stdout(&self, args: &[&str]) -> String {
        String::from_utf8(self.checked(args).stdout).unwrap()
    }

    pub fn service_log(&self) -> String {
        fs::read_to_string(self.home.join("services.log")).unwrap_or_default()
    }

    pub fn clear_service_log(&self) {
        let _ = fs::remove_file(self.home.join("services.log"));
    }

    pub fn start_service(&self) {
        self.clear_service_log();
        self.checked(&["service", "start"]);
        self.wait_for_daemon();
    }

    pub fn stop_service(&self) {
        self.checked(&["service", "stop"]);
    }

    pub fn service_registered(&self) -> bool {
        self.definition().exists()
    }

    pub fn start_manual_daemon(&mut self) {
        let mut command = self.command(&["daemon"]);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        self.manual = Some(command.spawn().unwrap());
        self.wait_for_daemon();
    }

    pub fn wait_for_daemon(&self) {
        let deadline = Instant::now() + HANG_TIMEOUT;
        loop {
            let output = self.run(&["sinfo", "--noheader"]);
            if output.status.success() {
                return;
            }
            if Instant::now() >= deadline {
                let daemon_log =
                    fs::read_to_string(self.home.join("daemon.log")).unwrap_or_default();
                let services = self.service_log();
                panic!(
                    "daemon did not become ready\nsinfo stderr:\n{}\ndaemon log:\n{daemon_log}\nservice log:\n{services}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn wait_for_job_state(&self, job_id: i64, expected: &str) {
        let deadline = Instant::now() + HANG_TIMEOUT;
        loop {
            let state = self.job_state(job_id);
            if state == expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for job {job_id} to reach {expected}; last state: {state}"
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn job_state(&self, job_id: i64) -> String {
        let database = self.runtime.join("lib/state.db");
        let connection = rusqlite::Connection::open_with_flags(
            database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let state: String = connection
            .query_row("SELECT state FROM jobs WHERE id=?1", [job_id], |row| {
                row.get(0)
            })
            .unwrap();
        state
    }

    pub fn wait_for_file(&self, path: impl AsRef<Path>) {
        self.wait_for_path(self.home.join(path));
    }

    pub fn wait_for_path(&self, path: impl AsRef<Path>) {
        let path = path.as_ref();
        let deadline = Instant::now() + HANG_TIMEOUT;
        while !fs::read_to_string(path).is_ok_and(|contents| !contents.trim().is_empty()) {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {}",
                path.display()
            );
            thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Admin {
    fn drop(&mut self) {
        if self.manual.is_none() && self.live_service_pid().is_some() {
            self.cancel_active_jobs();
        }
        if let Some(mut child) = self.manual.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(pid) = self.live_service_pid() {
            unsafe {
                nix::libc::kill(pid, nix::libc::SIGKILL);
            }
        }
        if let Ok(connection) = rusqlite::Connection::open(self.runtime.join("lib/state.db"))
            && let Ok(mut statement) = connection.prepare(
                "SELECT DISTINCT pgid FROM jobs WHERE pgid > 0 AND state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'NODE_FAIL')",
            )
            && let Ok(groups) = statement.query_map([], |row| row.get::<_, i32>(0))
        {
            for pgid in groups.flatten() {
                let _ = nix::sys::signal::killpg(
                    nix::unistd::Pid::from_raw(pgid),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
        }
        let _ = fs::remove_dir_all(&self.temp);
    }
}

impl Admin {
    fn live_service_pid(&self) -> Option<i32> {
        let pid = fs::read_to_string(self.home.join("service.pid")).ok()?;
        let pid = pid.trim().parse::<i32>().ok()?;
        (unsafe { nix::libc::kill(pid, 0) } == 0).then_some(pid)
    }

    fn active_job_ids(&self) -> Vec<i64> {
        let Ok(connection) = rusqlite::Connection::open(self.runtime.join("lib/state.db")) else {
            return Vec::new();
        };
        let Ok(mut statement) = connection.prepare(
            "SELECT id FROM jobs WHERE parent_job_id IS NULL AND state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'NODE_FAIL')",
        ) else {
            return Vec::new();
        };
        statement
            .query_map([], |row| row.get::<_, i64>(0))
            .map(|ids| ids.flatten().collect())
            .unwrap_or_default()
    }

    fn cancel_active_jobs(&self) {
        for id in self.active_job_ids() {
            let _ = self
                .command_for(
                    Path::new(env!("CARGO_BIN_EXE_mslotd")),
                    &["scancel", &id.to_string()],
                )
                .output();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && !self.active_job_ids().is_empty() {
            thread::sleep(Duration::from_millis(50));
        }
    }
}

fn unique_tempdir() -> PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nonce = NEXT.fetch_add(1, Ordering::Relaxed);
    let base = PathBuf::from("/tmp");
    for attempt in 0..1000u32 {
        let path = base.join(format!(
            "mslotd-admin-{}-{}-{attempt}",
            std::process::id(),
            nonce
        ));
        match fs::create_dir(&path) {
            Ok(()) => return path.canonicalize().expect("canonical tempdir"),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => panic!("failed to create tempdir {}: {error}", path.display()),
        }
    }
    panic!("failed to allocate unique tempdir");
}
