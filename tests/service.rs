mod helpers;
use helpers::TestRuntime;
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    process::{Command, Output},
};

struct Service {
    home: PathBuf,
    bin: PathBuf,
    runtime: TestRuntime,
}
impl Service {
    fn new() -> Self {
        let runtime = TestRuntime::new();
        let home = runtime.root_dir().join("home");
        let bin = home.join("bin");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(home.join(".config/mslotd")).unwrap();
        fs::write(
            home.join(".config/mslotd/mslotd.env"),
            format!(
                "MSLOTD_ROOT=\"{}\"\nMSLOTD_CPU_COUNT=4\nMSLOTD_MEMORY_MB=4096\nMSLOTD_GPU_COUNT=0\n",
                runtime.root_dir().display()
            ),
        )
        .unwrap();
        fs::write(
            home.join("service_program"),
            fs::canonicalize(env!("CARGO_BIN_EXE_mslotd"))
                .unwrap()
                .display()
                .to_string(),
        )
        .unwrap();
        let fake_script = r#"#!/bin/sh
printf '%s\n' "$0 $*" >> "$HOME/services.log"
name=${0##*/}
case "$name" in
  launchctl)
    case "$1" in
      bootstrap)
        if [ -f "$HOME/fail_bootstrap" ] || [ -f "$HOME/linger_remaining" ]; then
          echo "Bootstrap failed: 5: Input/output error" >&2
          exit 5
        fi
        touch "$HOME/service_loaded"
        exit 0;;
      bootout)
        if [ -f "$HOME/fail_stop" ]; then exit 1; fi
        if [ -f "$HOME/service_loaded" ]; then
          rm -f "$HOME/service_loaded"
          if [ -f "$HOME/linger" ]; then
            cp "$HOME/linger" "$HOME/linger_remaining"
          fi
          exit 0
        fi
        exit 1;;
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
      *"enable --now mslotd.service"*) touch "$HOME/service_loaded"; exit 0;;
      *"disable mslotd.service"*) rm -f "$HOME/service_loaded"; exit 0;;
      *"--user stop mslotd.service"*)
        if [ -f "$HOME/fail_stop" ]; then exit 1; fi
        if [ -f "$HOME/service_loaded" ]; then rm -f "$HOME/service_loaded"; exit 0; fi
        exit 1;;
      *"is-active --quiet mslotd.service"*) [ -f "$HOME/service_loaded" ]; exit $?;;
    esac;;
esac
exit 0
"#;
        for name in ["launchctl", "systemctl", "loginctl"] {
            let file = bin.join(name);
            fs::write(&file, fake_script).unwrap();
            fs::set_permissions(file, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let fake = bin.join("mslotd");
        fs::write(&fake, "#!/bin/sh\nexit 99\n").unwrap();
        fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
        Self { home, bin, runtime }
    }
    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mslotd"));
        cmd.args(args)
            .env("HOME", &self.home)
            .env("PATH", format!("{}:/usr/bin:/bin", self.bin.display()))
            .env_remove("MSLOTD_ROOT")
            .env_remove("MSLOTD_CONFIG");
        cmd
    }
    fn checked(&self, args: &[&str]) -> Output {
        let out = self.command(args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
        out
    }
    fn definition(&self) -> PathBuf {
        self.home.join(if cfg!(target_os = "macos") {
            "Library/LaunchAgents/local.mslotd.plist"
        } else {
            ".config/systemd/user/mslotd.service"
        })
    }
    fn config(&self) -> PathBuf {
        self.home.join(".config/mslotd/mslotd.env")
    }
}

// The probe that guards registration must answer "not registered" on the
// very first run: "systemctl --user show" (systemd 252) reports a never-loaded
// unit with an empty line and exit 0, and launchctl print exits nonzero.
#[test]
fn start_succeeds_when_no_unit_is_loaded() {
    let s = Service::new();
    s.checked(&["service", "start"]);
    assert!(s.definition().exists());
    assert!(s.home.join("service_loaded").exists());
    s.checked(&["service", "stop"]);
    assert!(!s.definition().exists());
}

#[test]
fn start_registers_the_running_binary_and_is_idempotent() {
    let s = Service::new();
    let config = fs::read(s.config()).unwrap();
    s.checked(&["service", "start"]);
    let text = fs::read_to_string(s.definition()).unwrap();
    let binary = fs::canonicalize(env!("CARGO_BIN_EXE_mslotd")).unwrap();
    assert!(
        text.contains(binary.to_str().unwrap()),
        "definition lacks the running binary: {text}"
    );
    assert!(
        !text.contains(s.bin.join("mslotd").to_str().unwrap()),
        "definition used command -v: {text}"
    );
    assert!(!text.contains("MSLOTD_"), "{text}");
    #[cfg(not(target_os = "macos"))]
    assert!(
        text.contains("StartLimitIntervalSec=0"),
        "definition must disable the start rate limit: {text}"
    );
    #[cfg(target_os = "macos")]
    assert!(
        text.contains(
            s.runtime
                .root_dir()
                .join("daemon.stderr.log")
                .to_str()
                .unwrap()
        ),
        "{text}"
    );
    assert_eq!(
        fs::metadata(s.runtime.root_dir())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );

    let job = s
        .runtime
        .submit_batch(&["sbatch", "-t1", "--parsable", "--wrap=sleep 1000"]);
    s.runtime.wait_for_job_state(job, "RUNNING");
    s.checked(&["service", "start"]);
    s.runtime.wait_for_job_state(job, "RUNNING");
    let log = fs::read_to_string(s.home.join("services.log")).unwrap();
    assert_eq!(
        log.lines()
            .filter(|line| line.contains(if cfg!(target_os = "macos") {
                "bootstrap"
            } else {
                "enable --now"
            }))
            .count(),
        2,
        "{log}"
    );
    assert_eq!(
        log.lines()
            .filter(|line| line.contains(if cfg!(target_os = "macos") {
                "bootout"
            } else {
                "disable"
            }))
            .count(),
        2,
        "{log}"
    );

    s.checked(&["service", "stop"]);
    assert!(!s.definition().exists());
    s.runtime.wait_for_job_state(job, "RUNNING");
    s.checked(&["service", "start"]);
    s.runtime.wait_for_job_state(job, "RUNNING");
    s.runtime.run_checked(&["scancel", &job.to_string()]);
    s.runtime.wait_for_job_state(job, "CANCELLED");
    s.checked(&["service", "stop"]);
    assert!(!s.definition().exists());
    assert_eq!(fs::read(s.config()).unwrap(), config);
    assert!(PathBuf::from(env!("CARGO_BIN_EXE_mslotd")).exists());
}

#[test]
fn service_commands_refuse_a_registration_from_another_binary() {
    let s = Service::new();
    s.checked(&["service", "start"]);
    let definition = fs::read(s.definition()).unwrap();
    let current = fs::canonicalize(env!("CARGO_BIN_EXE_mslotd")).unwrap();
    fs::write(s.home.join("service_program"), "/tmp/other-mslotd").unwrap();
    fs::write(s.home.join("services.log"), "").unwrap();

    for args in [["service", "stop"], ["service", "start"]] {
        let out = s.command(&args).output().unwrap();
        assert!(!out.status.success(), "{args:?} succeeded");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("/tmp/other-mslotd"), "{err}");
        assert!(err.contains(current.to_str().unwrap()), "{err}");
        assert!(s.home.join("service_loaded").exists());
        assert_eq!(fs::read(s.definition()).unwrap(), definition);
    }
    let log = fs::read_to_string(s.home.join("services.log")).unwrap();
    assert!(!log.contains("bootout"), "{log}");
    assert!(!log.contains("bootstrap"), "{log}");
    assert!(!log.contains("enable --now"), "{log}");
    assert!(!log.contains("stop mslotd.service"), "{log}");

    fs::write(
        s.home.join("service_program"),
        current.display().to_string(),
    )
    .unwrap();
    s.checked(&["service", "stop"]);
    assert!(!s.definition().exists());
}

#[cfg(target_os = "macos")]
#[test]
fn start_waits_for_launchd_to_release_the_label() {
    let s = Service::new();
    s.checked(&["service", "start"]);
    fs::write(s.home.join("linger"), "1").unwrap();

    s.checked(&["service", "start"]);

    assert!(s.home.join("service_loaded").exists());
}

#[cfg(target_os = "macos")]
#[test]
fn failed_bootstrap_reports_that_the_service_is_stopped() {
    let s = Service::new();
    s.checked(&["service", "start"]);
    fs::write(s.home.join("fail_bootstrap"), "").unwrap();

    let out = s.command(&["service", "start"]).output().unwrap();

    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("The service is stopped"), "{err}");
    assert!(err.contains("mslotd service start"), "{err}");
    assert!(s.definition().exists());
    assert!(!s.home.join("service_loaded").exists());
}

#[test]
fn stop_without_registration_succeeds_and_leaves_a_manual_daemon_running() {
    let s = Service::new();
    let out = s.checked(&["service", "stop"]);
    assert!(String::from_utf8_lossy(&out.stdout).contains("mslotd service is not registered."));
    assert!(!s.definition().exists());
    assert!(s.runtime.run_checked(&["sinfo"]).contains("cpu"));
    s.checked(&["service", "stop"]);
}

#[test]
fn stop_reads_the_definition_when_the_service_is_not_loaded() {
    let s = Service::new();
    s.checked(&["service", "start"]);
    fs::remove_file(s.home.join("service_loaded")).unwrap();

    s.checked(&["service", "stop"]);

    assert!(!s.definition().exists());
}

#[test]
fn stop_failure_keeps_the_definition_and_blocks_reregistration() {
    let s = Service::new();
    s.checked(&["service", "start"]);
    let original = fs::read(s.definition()).unwrap();
    fs::write(s.home.join("fail_stop"), "").unwrap();
    let out = s.command(&["service", "stop"]).output().unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains(if cfg!(target_os = "macos") {
            "launchctl"
        } else {
            "systemctl"
        }),
        "{err}"
    );
    assert_eq!(fs::read(s.definition()).unwrap(), original);
    let out = s.command(&["service", "start"]).output().unwrap();
    assert!(!out.status.success());
    assert_eq!(fs::read(s.definition()).unwrap(), original);
    fs::remove_file(s.home.join("fail_stop")).unwrap();
    s.checked(&["service", "stop"]);
    assert!(!s.definition().exists());
}

#[test]
fn stop_reports_a_service_command_that_cannot_run() {
    if cfg!(target_os = "linux") && !std::path::Path::new("/run/systemd/system").exists() {
        return;
    }
    let s = Service::new();
    s.checked(&["service", "start"]);
    let empty = s.home.join("empty-path");
    fs::create_dir(&empty).unwrap();
    let out = s
        .command(&["service", "stop"])
        .env("PATH", &empty)
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains(if cfg!(target_os = "macos") {
            "could not run launchctl"
        } else {
            "could not run systemctl"
        }),
        "{err}"
    );
    assert!(s.definition().exists());
}

#[test]
fn service_rejects_runtime_environment_overrides() {
    let s = Service::new();
    for (name, value) in [
        ("MSLOTD_ROOT", "/tmp/other-root"),
        ("MSLOTD_CONFIG", "/tmp/other.env"),
    ] {
        let out = s
            .command(&["service", "start"])
            .env(name, value)
            .output()
            .unwrap();
        assert!(!out.status.success());
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("unset MSLOTD_ROOT MSLOTD_CONFIG"), "{err}");
        assert!(!s.definition().exists());
        let out = s
            .command(&["service", "stop"])
            .env(name, value)
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("unset MSLOTD_ROOT MSLOTD_CONFIG"));
    }
}

#[test]
fn stop_attempts_the_service_even_without_the_definition_file() {
    let s = Service::new();
    s.checked(&["service", "start"]);
    fs::remove_file(s.definition()).unwrap();
    #[cfg(not(target_os = "macos"))]
    let wants = s
        .home
        .join(".config/systemd/user/default.target.wants/mslotd.service");
    #[cfg(not(target_os = "macos"))]
    {
        fs::create_dir_all(wants.parent().unwrap()).unwrap();
        fs::write(&wants, "").unwrap();
    }
    fs::write(s.home.join("services.log"), "").unwrap();
    s.checked(&["service", "stop"]);
    let log = fs::read_to_string(s.home.join("services.log")).unwrap();
    assert!(
        log.contains(if cfg!(target_os = "macos") {
            "bootout"
        } else {
            "--user stop mslotd.service"
        }),
        "{log}"
    );
    #[cfg(not(target_os = "macos"))]
    assert!(!wants.exists());
}
