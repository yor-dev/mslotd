mod helpers;

use helpers::TestRuntime;
use nix::{errno::Errno, sys::signal::kill, unistd::Pid};
use std::fs;

fn assert_cleanup(script: &str, cancel: &[&str], state: &str) {
    let runtime = TestRuntime::new();
    let pid_path = runtime.root_dir().join("child.pid");
    let script = script.replace("PID_FILE", pid_path.to_str().unwrap());
    let id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", &script]);
    runtime.wait_for_condition(|| {
        fs::read_to_string(&pid_path).is_ok_and(|value| !value.trim().is_empty())
    });
    let pid = fs::read_to_string(pid_path)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    if !cancel.is_empty() {
        let id = id.to_string();
        let mut args = cancel.to_vec();
        args.push(&id);
        runtime.run_checked(&args);
    }
    runtime.wait_for_job_state(id, state);
    runtime.wait_for_condition(|| kill(Pid::from_raw(pid), None) == Err(Errno::ESRCH));
}

#[test]
fn interrupt_leaves_no_child() {
    assert_cleanup(
        "bash -c 'while :; do sleep 1; done' & echo $! > PID_FILE; wait",
        &["scancel", "--full", "--signal", "INT"],
        "FAILED",
    );
}

#[test]
fn completion_leaves_no_background_child() {
    assert_cleanup(
        "bash -c 'while :; do sleep 1; done' & echo $! > PID_FILE; exit 0",
        &[],
        "COMPLETED",
    );
}

#[test]
fn cancellation_kills_term_ignoring_child() {
    assert_cleanup(
        "trap '' TERM; bash -c 'while :; do sleep 1; done' & echo $! > PID_FILE; wait",
        &["scancel"],
        "CANCELLED",
    );
}

#[test]
fn foreground_completion_leaves_no_background_child() {
    let runtime = TestRuntime::new();
    for command in ["srun", "salloc"] {
        let pid_path = runtime.root_dir().join(format!("{command}.pid"));
        let script = format!(
            "bash -c 'while :; do sleep 1; done' & echo $! > {}; exit 0",
            pid_path.display()
        );
        runtime.run_checked(&[command, "-t", "60", "bash", "-c", &script]);
        let pid = fs::read_to_string(pid_path)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        runtime.wait_for_condition(|| kill(Pid::from_raw(pid), None) == Err(Errno::ESRCH));
    }
}
