mod helpers;

use helpers::TestRuntime;

#[test]
fn scontrol_update_changes_pending_job_fields() {
    let runtime = TestRuntime::new();

    let (blocker_job_id, job_id) = runtime.submit_pending_afterok("cpu", &["--wrap", "true"]);

    let output = runtime.run_checked(&[
        "scontrol",
        "update",
        &format!("JobId={}", &job_id.to_string()),
        "JobName=updated-name",
        "TimeLimit=00:01:00",
    ]);
    assert!(output.is_empty(), "stdout:\n{output}");

    runtime.assert_job_details_contains(
        job_id,
        &[
            "JobName=updated-name",
            "TimeLimit=00:01:00",
            "State=PENDING",
        ],
    );

    runtime.release("blocker");
    runtime.wait_for_job_state(blocker_job_id, "COMPLETED");
    runtime.wait_for_job_state(job_id, "COMPLETED");
}

#[test]
fn scontrol_update_changes_pending_partition_and_queue_view() {
    let runtime = TestRuntime::with_env(&[
        ("MSLOTD_GPU_COUNT", "1"),
        ("MSLOTD_CPU_PARTITIONS", "cpu"),
        ("MSLOTD_GPU_PARTITIONS", "gpu"),
    ]);

    let (blocker_job_id, job_id) =
        runtime.submit_pending_afterok("cpu", &["--partition", "cpu", "--wrap", "true"]);

    let output = runtime.run_checked(&[
        "scontrol",
        "update",
        &format!("JobId={}", &job_id.to_string()),
        "Partition=gpu",
    ]);
    assert!(output.is_empty(), "stdout:\n{output}");

    runtime.assert_job_details_contains(job_id, &["Partition=gpu"]);

    let queue = runtime.run_checked(&[
        "squeue",
        "-j",
        &job_id.to_string(),
        "-o",
        "%P",
        "--noheader",
    ]);
    assert_eq!(queue.trim(), "gpu", "squeue:\n{queue}");

    runtime.release("blocker");
    runtime.wait_for_job_state(blocker_job_id, "COMPLETED");
    runtime.wait_for_job_state(job_id, "COMPLETED");
}

#[test]
fn scontrol_update_priority_changes_pending_schedule_order() {
    let runtime = TestRuntime::new();

    let blocker_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--partition",
        "cpu",
        "--exclusive",
        "--wrap",
        "while [ ! -e release-blocker ]; do sleep 0.05; done",
    ]);
    runtime.wait_for_job_state(blocker_job_id, "RUNNING");

    let first_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--partition",
        "cpu",
        "--exclusive",
        "--wrap",
        "while [ ! -e release-winner ]; do sleep 0.05; done",
    ]);
    let second_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--partition",
        "cpu",
        "--exclusive",
        "--wrap",
        "while [ ! -e release-winner ]; do sleep 0.05; done",
    ]);

    runtime.wait_for_job_state(first_job_id, "PENDING");
    runtime.wait_for_job_state(second_job_id, "PENDING");

    let output = runtime.run_checked(&[
        "scontrol",
        "update",
        &format!("JobId={}", &second_job_id.to_string()),
        "Priority=4294967290",
    ]);
    assert!(output.is_empty(), "stdout:\n{output}");

    runtime.release("blocker");
    runtime.wait_for_job_state(blocker_job_id, "COMPLETED");

    let running_job = runtime.wait_for_job_state_in(second_job_id, &["RUNNING"]);
    assert!(matches!(running_job.as_str(), "RUNNING" | "COMPLETED"));
    runtime.assert_job_state_stable(first_job_id, "PENDING");

    runtime.release("winner");
    runtime.wait_for_job_state(second_job_id, "COMPLETED");
    runtime.release("blocker");
    runtime.wait_for_job_state(first_job_id, "COMPLETED");
}

#[test]
fn scontrol_partition_updates_preserve_host_feature_constraints() {
    let runtime = TestRuntime::with_env(&[
        ("MSLOTD_GPU_COUNT", "1"),
        ("MSLOTD_CPU_PARTITIONS", "alpha"),
        ("MSLOTD_GPU_PARTITIONS", "beta"),
    ]);

    let (_blocker_job_id, job_id) = runtime.submit_pending_afterok(
        "alpha",
        &[
            "--partition",
            "alpha",
            "--constraint",
            "gpu",
            "--wrap",
            "true",
        ],
    );

    let output = runtime.run_output(&[
        "scontrol",
        "update",
        &format!("JobId={}", &job_id.to_string()),
        "Partition=beta",
    ]);
    assert!(output.status.success(), "{output:?}");
    assert!(runtime.scontrol_show_job(job_id).contains("Partition=beta"));
}

#[test]
fn scontrol_update_rejects_job_name_change_after_completion() {
    let runtime = TestRuntime::new();

    let job_id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", "true"]);
    runtime.wait_for_job_state(job_id, "COMPLETED");

    let output = runtime.run_output(&[
        "scontrol",
        "update",
        &format!("JobId={}", &job_id.to_string()),
        "JobName=too-late",
    ]);
    assert!(
        !output.status.success(),
        "scontrol update unexpectedly succeeded\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("job name can only be updated while pending"),
        "stderr:\n{stderr}"
    );
}

#[test]
fn scontrol_update_rejects_priority_change_after_completion() {
    let runtime = TestRuntime::new();

    let job_id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", "true"]);
    runtime.wait_for_job_state(job_id, "COMPLETED");

    let output = runtime.run_output(&[
        "scontrol",
        "update",
        &format!("JobId={}", &job_id.to_string()),
        "Priority=999",
    ]);
    assert!(!output.status.success(), "unexpected success");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("priority can only be updated while pending"),
        "stderr:\n{stderr}"
    );
}

#[test]
fn scontrol_update_rejects_partition_change_after_completion() {
    let runtime = TestRuntime::new();

    let job_id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", "true"]);
    runtime.wait_for_job_state(job_id, "COMPLETED");

    let output = runtime.run_output(&[
        "scontrol",
        "update",
        &format!("JobId={}", &job_id.to_string()),
        "Partition=cpu",
    ]);
    assert!(!output.status.success(), "unexpected success");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("partition can only be updated while pending"),
        "stderr:\n{stderr}"
    );
}

#[test]
fn scontrol_update_rejects_time_limit_change_after_completion() {
    let runtime = TestRuntime::new();

    let job_id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", "true"]);
    runtime.wait_for_job_state(job_id, "COMPLETED");

    let output = runtime.run_output(&[
        "scontrol",
        "update",
        &format!("JobId={}", &job_id.to_string()),
        "TimeLimit=00:00:30",
    ]);
    assert!(!output.status.success(), "unexpected success");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("time limit cannot be updated after the job has finished"),
        "stderr:\n{stderr}"
    );
}
