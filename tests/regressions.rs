mod helpers;

use helpers::TestRuntime;
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use std::{fs, process::Stdio};

#[test]
fn launch_failures_and_invalid_dependencies_do_not_stop_scheduler() {
    let r = TestRuntime::new();
    for output in [false, true] {
        let dir = r.root_dir().join("deleted");
        fs::create_dir(&dir).unwrap();
        let path = if output { dir.join("out") } else { dir.clone() };
        let id = r.submit_batch(&[
            "sbatch",
            "-t",
            "1",
            "--parsable",
            "--begin",
            "now+3600seconds",
            if output { "-o" } else { "-D" },
            path.to_str().unwrap(),
            "--wrap",
            "true",
        ]);
        r.run_checked(&["scontrol", "hold", &id.to_string()]);
        fs::remove_dir(&dir).unwrap();
        let db = rusqlite::Connection::open(r.root_dir().join("lib/state.db")).unwrap();
        db.execute("UPDATE jobs SET begin_time = 0 WHERE id = ?1", [id])
            .unwrap();
        r.run_checked(&["scontrol", "release", &id.to_string()]);
        r.wait_for_job_state(id, "FAILED");
        r.assert_job_details_contains(id, &["LaunchFailed", "No such file"]);
    }
    let count = r.sacct_lines("JobID").len();
    for spec in [
        "afterok:abc",
        "afterok:",
        "unknown:1",
        "afterok:1,",
        "afterok:-1",
    ] {
        assert!(
            !r.run_output(&["sbatch", "-t", "1", "--dependency", spec, "--wrap", "true"])
                .status
                .success()
        );
    }
    assert_eq!(r.sacct_lines("JobID").len(), count);
    let id = r.submit_batch(&["sbatch", "-t", "1", "--parsable", "--wrap", "true"]);
    r.wait_for_job_state(id, "COMPLETED");
}

#[test]
fn foreground_signals_stop_children_and_release_all_cpus() {
    for command in ["srun", "salloc"] {
        for signal in [Signal::SIGINT, Signal::SIGTERM, Signal::SIGHUP] {
            let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "2")]);
            let mut client = r
                .command()
                .args([
                    command,
                    "-t",
                    "1",
                    "-c",
                    "2",
                    "bash",
                    "-c",
                    "echo $$ > child-pid; while :; do sleep 1; done",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let path = r.root_dir().join("child-pid");
            r.wait_for_condition(|| {
                fs::read_to_string(&path).is_ok_and(|value| value.trim().parse::<i32>().is_ok())
            });
            let pid: i32 = fs::read_to_string(path).unwrap().trim().parse().unwrap();
            kill(Pid::from_raw(client.id() as i32), signal).unwrap();
            r.wait_for_condition(|| client.try_wait().unwrap().is_some());
            r.wait_for_condition(|| kill(Pid::from_raw(pid), None).is_err());
            r.wait_for_job_state(1, "FAILED");
            let id = r.submit_batch(&[
                "sbatch",
                "-t",
                "1",
                "-c",
                "2",
                "--parsable",
                "--wrap",
                "true",
            ]);
            r.wait_for_job_state(id, "COMPLETED");
        }
    }
}

#[test]
fn srun_inherits_submission_environment() {
    let r = TestRuntime::new();
    let out = r
        .command()
        .env("SUBMITTER_ONLY", "present")
        .args([
            "srun",
            "-t",
            "1",
            "bash",
            "-c",
            "echo \"$SUBMITTER_ONLY\" > inherited",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    r.wait_for_job_state(1, "COMPLETED");
    assert_eq!(
        fs::read_to_string(r.root_dir().join("inherited"))
            .unwrap()
            .trim(),
        "present"
    );
}

#[test]
fn extreme_duration_returns_error_in_submit_and_update() {
    let r = TestRuntime::new();
    for args in [
        vec!["sbatch", "-t", "18446744073709551615", "--wrap", "true"],
        vec![
            "scontrol",
            "update",
            &format!("JobId={}", "1"),
            "TimeLimit=18446744073709551615",
        ],
    ] {
        let out = r.run_output(&args);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("time limit is too large"));
    }
}

#[test]
fn cancelling_allocation_terminates_nested_step_and_keeps_terminal_state() {
    let r = TestRuntime::new();
    let script = format!(
        "{} srun bash -c 'echo $$ > step-pid; while :; do sleep 1; done' & wait",
        env!("CARGO_BIN_EXE_mslotd")
    );
    let mut client = r
        .command()
        .args(["salloc", "-t", "1", "bash", "-c", &script])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let path = r.root_dir().join("step-pid");
    r.wait_for_condition(|| {
        fs::read_to_string(&path).is_ok_and(|value| value.trim().parse::<i32>().is_ok())
    });
    let pid: i32 = fs::read_to_string(path).unwrap().trim().parse().unwrap();
    r.run_checked(&["scancel", "1"]);
    r.wait_for_condition(|| client.try_wait().unwrap().is_some());
    r.wait_for_condition(|| kill(Pid::from_raw(pid), None).is_err());
    assert!(!r.run_output(&["scancel", "1.0"]).status.success());
    r.assert_job_state_stable(1, "CANCELLED");
    assert!(
        r.sacct_lines("JobID,State")
            .iter()
            .any(|line| line == "1.0|CANCELLED")
    );
}

#[test]
fn failed_notifications_are_reaped() {
    let r = TestRuntime::with_env(&[("MSLOTD_NOTIFY_CMD", "false")]);
    for _ in 0..20 {
        let id = r.submit_batch(&["sbatch", "-t", "1", "--parsable", "--wrap", "true"]);
        r.wait_for_job_state(id, "COMPLETED");
    }
    r.wait_for_condition(|| {
        let out = std::process::Command::new("ps")
            .args(["-axo", "ppid=,stat="])
            .output()
            .unwrap();
        !String::from_utf8_lossy(&out.stdout).lines().any(|line| {
            let mut fields = line.split_whitespace();
            fields.next().and_then(|p| p.parse::<u32>().ok()) == Some(r.daemon_pid())
                && fields.next().is_some_and(|state| state.starts_with('Z'))
        })
    });
}
