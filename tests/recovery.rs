mod helpers;

use helpers::TestRuntime;

#[test]
fn daemon_restart_adopts_running_job_and_records_terminal_state() {
    let mut runtime = TestRuntime::new();

    let job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--wrap",
            "while [ ! -e release-blocker ]; do sleep 0.05; done",
        ])
        .parse::<i64>()
        .expect("parse job id");

    let running_state = runtime.wait_for_job_state(job_id, "RUNNING");
    assert_eq!(running_state, "RUNNING");

    runtime.restart_daemon();
    runtime.assert_job_details_contains(job_id, &["State=RUNNING"]);
    runtime.release("blocker");

    let final_state = runtime.wait_for_job_state_in(job_id, &["COMPLETED"]);
    let details = runtime.scontrol_show_job(job_id);
    assert!(
        details.contains(&format!("JobId={job_id}")),
        "details:\n{details}"
    );
    assert!(
        details.contains(&format!("State={final_state}")),
        "details:\n{details}"
    );
    assert!(details.contains("Reason=Completed"), "details:\n{details}");
}

#[test]
fn daemon_restart_recovers_job_that_finished_while_daemon_was_down() {
    let mut runtime = TestRuntime::new();

    let job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--wrap",
            "while [ ! -e release-blocker ]; do sleep 0.05; done",
        ])
        .parse::<i64>()
        .expect("parse job id");

    let running_state = runtime.wait_for_job_state(job_id, "RUNNING");
    assert_eq!(running_state, "RUNNING");

    runtime.stop_daemon();
    runtime.release("blocker");
    runtime.wait_for_exit_status();
    runtime.restart_daemon();

    let final_state = runtime.wait_for_job_state_in(job_id, &["COMPLETED"]);
    let details = runtime.scontrol_show_job(job_id);
    assert!(
        details.contains(&format!("JobId={job_id}")),
        "details:\n{details}"
    );
    assert!(
        details.contains(&format!("State={final_state}")),
        "details:\n{details}"
    );
    assert!(details.contains("Reason=Completed"), "details:\n{details}");
}

#[test]
fn nonzero_exit_while_down_is_recovered() {
    let mut runtime = TestRuntime::new();
    let id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--wrap",
        "while [ ! -e release-blocker ]; do sleep 0.05; done; exit 7",
    ]);
    runtime.wait_for_job_state(id, "RUNNING");
    runtime.stop_daemon();
    runtime.release("blocker");
    runtime.wait_for_exit_status();
    runtime.restart_daemon();
    runtime.wait_for_job_state(id, "FAILED");
    runtime.assert_job_details_contains(id, &["Reason=NonZeroExitCode", "ExitCode=7:0"]);
}
