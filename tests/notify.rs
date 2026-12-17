mod helpers;

use std::fs;

use helpers::TestRuntime;

#[test]
fn notify_hook_runs_for_terminal_top_level_jobs() {
    let root = std::env::temp_dir().join(format!("mslotd-notify-{}", std::process::id()));
    let notify_path = root.join("notify.log");
    std::fs::create_dir_all(&root).expect("create notify tempdir");
    let command = format!(
        "printf '%s|%s|%s|%s|%s\\n' \"$MSLOTD_JOB_ID\" \"$MSLOTD_JOB_NAME\" \"$MSLOTD_JOB_STATE\" \"$MSLOTD_JOB_PARTITION\" \"$MSLOTD_JOB_REASON\" >> {}",
        notify_path.display()
    );
    let runtime = TestRuntime::with_env(&[("MSLOTD_NOTIFY_CMD", &command)]);

    let job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--job-name",
            "notify-check",
            "--partition",
            "cpu",
            "--wrap",
            "true",
        ])
        .parse::<i64>()
        .expect("parse job id");

    let final_state = runtime.wait_for_job_state(job_id, "COMPLETED");
    assert_eq!(final_state, "COMPLETED");

    runtime.wait_for_condition(|| {
        fs::read_to_string(&notify_path).is_ok_and(|contents| {
            contents.contains(&format!("{job_id}|notify-check|COMPLETED|cpu|Completed"))
        })
    });
    let contents = fs::read_to_string(&notify_path).expect("read notify log");
    assert!(
        contents.contains(&format!("{job_id}|notify-check|COMPLETED|cpu|Completed")),
        "notify log:\n{contents}"
    );

    let _ = std::fs::remove_file(&notify_path);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn notify_hook_failure_does_not_break_job_completion() {
    let runtime = TestRuntime::with_env(&[("MSLOTD_NOTIFY_CMD", "exit 7")]);

    let job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--job-name",
            "notify-fail",
            "--partition",
            "cpu",
            "--wrap",
            "true",
        ])
        .parse::<i64>()
        .expect("parse job id");

    let final_state = runtime.wait_for_job_state(job_id, "COMPLETED");
    assert_eq!(final_state, "COMPLETED");

    let details = runtime.scontrol_show_job(job_id);
    assert!(details.contains("State=COMPLETED"), "details:\n{details}");
    assert!(details.contains("Reason=Completed"), "details:\n{details}");
}
