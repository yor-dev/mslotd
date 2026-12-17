mod helpers;

use std::fs;
use std::os::unix::fs::OpenOptionsExt;
use std::process::Stdio;

use helpers::TestRuntime;

fn assert_signal_result(signal: &str, expected_signal_code: i32) {
    let runtime = TestRuntime::new();

    let running_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--wrap",
        "mkfifo signal-gate; exec cat signal-gate",
    ]);
    runtime.wait_for_job_state(running_job_id, "RUNNING");

    let mut gate_writer = None;
    runtime.wait_for_condition(|| {
        gate_writer = fs::OpenOptions::new()
            .write(true)
            .custom_flags(nix::libc::O_NONBLOCK)
            .open(runtime.root_dir().join("signal-gate"))
            .ok();
        gate_writer.is_some()
    });

    let output = runtime.run_checked(&[
        "scancel",
        "--full",
        "--signal",
        signal,
        &running_job_id.to_string(),
    ]);
    assert_eq!(output, format!("Signaled job {running_job_id}"));

    let failed_state = runtime.wait_for_job_state_in(running_job_id, &["FAILED", "COMPLETING"]);
    if failed_state == "COMPLETING" {
        let final_state = runtime.wait_for_job_state(running_job_id, "FAILED");
        assert_eq!(final_state, "FAILED");
    }

    let details = runtime.scontrol_show_job(running_job_id);
    let signaled = details.contains("Reason=Signal")
        && details.contains(&format!("ExitCode=0:{expected_signal_code}"));
    let shell_exit = details.contains("Reason=NonZeroExitCode")
        && details.contains(&format!("ExitCode={}:0", 128 + expected_signal_code));
    // Bash 3.2 returns 129 when SIGINT interrupts wait; Bash 5.2 dies from SIGINT.
    let interrupted_wait = cfg!(target_os = "macos")
        && signal == "INT"
        && details.contains("Reason=NonZeroExitCode")
        && details.contains("ExitCode=129:0");
    assert!(
        details.contains("State=FAILED") && (signaled || shell_exit || interrupted_wait),
        "{details}"
    );
}

#[test]
fn scancel_cancels_pending_job_and_keeps_it_cancelled() {
    let runtime = TestRuntime::new();

    let blocker_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--wrap",
        "while [ ! -e release-blocker ]; do sleep 0.05; done",
    ]);
    let dependency = format!("afterok:{blocker_job_id}");
    let pending_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--dependency",
        &dependency,
        "--wrap",
        "sleep 1",
    ]);

    runtime.wait_for_job_state(pending_job_id, "PENDING");
    runtime.assert_job_state_stable(pending_job_id, "PENDING");

    let output = runtime.run_checked(&["scancel", &pending_job_id.to_string()]);
    assert_eq!(output, format!("Cancelled job {pending_job_id}"));

    runtime.wait_for_job_state(pending_job_id, "CANCELLED");
    runtime.release("blocker");
    runtime.wait_for_job_state(blocker_job_id, "COMPLETED");
    runtime.assert_job_state_stable(pending_job_id, "CANCELLED");
}

#[test]
fn scancel_cancels_running_job_via_completing() {
    let runtime = TestRuntime::new();

    let running_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--wrap",
        "while [ ! -e release-blocker ]; do sleep 0.05; done",
    ]);
    runtime.wait_for_job_state(running_job_id, "RUNNING");

    let output = runtime.run_checked(&["scancel", &running_job_id.to_string()]);
    assert_eq!(output, format!("Cancelled job {running_job_id}"));

    let transition_state =
        runtime.wait_for_job_state_in(running_job_id, &["COMPLETING", "CANCELLED"]);
    assert!(
        transition_state == "COMPLETING" || transition_state == "CANCELLED",
        "unexpected transition state: {transition_state}"
    );

    runtime.wait_for_job_state(running_job_id, "CANCELLED");
    runtime.assert_job_details_contains(
        running_job_id,
        &["State=CANCELLED", "Reason=CancelledByUser"],
    );
}

#[test]
fn scancel_signal_terminates_running_job_as_failed_signal() {
    assert_signal_result("TERM", 15);
}

#[test]
fn scancel_signal_int_terminates_running_job_as_failed_signal() {
    assert_signal_result("INT", 2);
}

#[test]
fn scancel_signal_kill_terminates_running_job_as_failed_signal() {
    assert_signal_result("KILL", 9);
}

#[test]
fn scancel_signal_hup_terminates_running_job_as_failed_signal() {
    assert_signal_result("HUP", 1);
}

#[test]
fn scancel_signal_quit_terminates_running_job_as_failed_signal() {
    // Bash 3.2 dies from SIGQUIT; Bash 5.2 returns the child's 128 + signal status.
    assert_signal_result("QUIT", 3);
}

#[test]
fn scancel_step_reference_terminates_the_target_step() {
    let runtime = TestRuntime::new();
    let alloc_id_path = runtime.root_dir().join("alloc-job-id.txt");
    let step_started_path = runtime.root_dir().join("step-started.txt");
    let step_exit_path = runtime.root_dir().join("step-exit.txt");
    let finished_path = runtime.root_dir().join("allocation-finished.txt");
    let script_path = runtime.root_dir().join("nested-step-cancel.sh");

    fs::write(
        &script_path,
        format!(
            r#"#!/usr/bin/env bash
printf '%s' "$SLURM_JOB_ID" > "{alloc_id}"
set +e
MSLOTD_ROOT="{mslotd_root}" USER="mslotd-test" "{mslotd_bin}" srun bash -lc 'echo started > "{step_started}"; while :; do sleep 1; done'
printf '%s' "$?" > "{step_exit}"
printf done > "{finished}"
"#,
            alloc_id = alloc_id_path.display(),
            mslotd_root = runtime.root_dir().display(),
            mslotd_bin = env!("CARGO_BIN_EXE_mslotd"),
            step_started = step_started_path.display(),
            step_exit = step_exit_path.display(),
            finished = finished_path.display(),
        ),
    )
    .expect("write nested step cancel script");

    let mut child = runtime
        .command()
        .args([
            "salloc",
            "-t",
            "60",
            "-p",
            "cpu",
            "bash",
            script_path.to_str().expect("script path"),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn salloc");

    runtime.wait_for_condition(|| {
        fs::read_to_string(&alloc_id_path).is_ok_and(|value| value.trim().parse::<i64>().is_ok())
    });
    let allocation_job_id = fs::read_to_string(&alloc_id_path)
        .expect("read allocation id")
        .trim()
        .parse::<i64>()
        .expect("parse allocation id");

    let step_reference = format!("{allocation_job_id}.0");
    runtime.wait_for_condition(|| step_started_path.exists());

    let output = runtime.run_checked(&["scancel", &step_reference]);
    assert!(!output.is_empty(), "missing scancel output");

    let step_exit: i32 = runtime.wait_for_file(&step_exit_path);
    let status = child.wait().expect("wait for salloc");
    assert!(status.success(), "salloc exited with status {status}");
    assert!(finished_path.exists(), "allocation script did not finish");

    assert_ne!(step_exit, 0, "step exit unexpectedly succeeded");

    let allocation_final =
        runtime.wait_for_job_state_in(allocation_job_id, &["FAILED", "COMPLETED"]);
    assert!(
        matches!(allocation_final.as_str(), "FAILED" | "COMPLETED"),
        "unexpected allocation state: {allocation_final}"
    );
    let sacct = runtime.run_checked(&["sacct", "-P", "-n", "-o", "JobID,State"]);
    assert!(
        sacct
            .lines()
            .any(|line| line.trim() == format!("{allocation_job_id}.0|CANCELLED")),
        "sacct:\n{sacct}"
    );
}
