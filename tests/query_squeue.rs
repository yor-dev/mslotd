mod helpers;

use helpers::TestRuntime;

#[test]
fn squeue_filters_views_and_sorting_work_for_active_jobs() {
    let runtime = TestRuntime::new();

    let blocker_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--partition",
        "cpu",
        "--wrap",
        "while [ ! -e release ]; do sleep 0.05; done",
    ]);
    let dependency = format!("afterok:{blocker_job_id}");
    let pending_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--partition",
        "cpu",
        "--dependency",
        &dependency,
        "--wrap",
        "true",
    ]);

    runtime.wait_for_job_state(blocker_job_id, "RUNNING");
    runtime.wait_for_job_state(pending_job_id, "PENDING");

    let named_reason = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "-j",
        &pending_job_id.to_string(),
        "-O",
        "Reason",
    ]);
    let percent_reason = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "-j",
        &pending_job_id.to_string(),
        "-o",
        "%r",
    ]);
    assert_eq!(named_reason.trim(), percent_reason.trim());
    assert!(!named_reason.trim().is_empty());
    let literal = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "-j",
        &pending_job_id.to_string(),
        "-o",
        "Reason",
    ]);
    assert_eq!(literal.trim(), "Reason");

    let listed = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "-j",
        &format!("{blocker_job_id},{pending_job_id}"),
        "-O",
        "JobID,StateCompact,Partition",
    ]);
    assert!(
        listed.contains(&blocker_job_id.to_string()),
        "squeue:\n{listed}"
    );
    assert!(
        listed.contains(&pending_job_id.to_string()),
        "squeue:\n{listed}"
    );
    assert!(listed.contains("R"), "squeue:\n{listed}");
    assert!(listed.contains("PD"), "squeue:\n{listed}");

    let pending_only = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "-t",
        "PENDING",
        "-j",
        &format!("{blocker_job_id},{pending_job_id}"),
        "-O",
        "JobID,StateCompact",
    ]);
    assert!(
        !pending_only.contains(&blocker_job_id.to_string()),
        "squeue:\n{pending_only}"
    );
    assert!(
        pending_only.contains(&pending_job_id.to_string()),
        "squeue:\n{pending_only}"
    );

    let partition_filtered = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "-p",
        "cpu",
        "-j",
        &format!("{blocker_job_id},{pending_job_id}"),
        "-O",
        "JobID,Partition",
    ]);
    assert!(
        partition_filtered.contains(&blocker_job_id.to_string()),
        "squeue:\n{partition_filtered}"
    );
    assert!(
        partition_filtered.contains("cpu"),
        "squeue:\n{partition_filtered}"
    );

    let user_filtered = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "-u",
        &helpers::user_name(),
        "-j",
        &format!("{blocker_job_id},{pending_job_id}"),
        "-O",
        "JobID,UserName",
    ]);
    assert!(
        user_filtered.contains(&blocker_job_id.to_string()),
        "squeue:\n{user_filtered}"
    );
    assert!(
        user_filtered.contains(&helpers::user_name()),
        "squeue:\n{user_filtered}"
    );

    let sorted = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "--sort=-i",
        "-j",
        &format!("{blocker_job_id},{pending_job_id}"),
        "-O",
        "JobID",
    ]);
    let first_job = sorted
        .lines()
        .find(|line| !line.trim().is_empty())
        .and_then(|line| line.split_whitespace().next())
        .expect("sorted first job");
    assert_eq!(first_job, pending_job_id.to_string(), "squeue:\n{sorted}");

    let long_view = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "-l",
        "-j",
        &blocker_job_id.to_string(),
    ]);
    assert!(
        long_view.contains(&blocker_job_id.to_string()),
        "squeue:\n{long_view}"
    );
    assert!(long_view.contains("1:00:00"), "squeue:\n{long_view}");

    let start_view = runtime.run_checked(&[
        "squeue",
        "--noheader",
        "--start",
        "-j",
        &pending_job_id.to_string(),
    ]);
    assert!(
        start_view.contains(&pending_job_id.to_string()),
        "squeue:\n{start_view}"
    );
    std::fs::write(runtime.root_dir().join("release"), "").unwrap();
    runtime.wait_for_job_state(pending_job_id, "COMPLETED");
}

#[test]
fn squeue_all_and_array_views_show_historical_and_array_jobs() {
    let runtime = TestRuntime::new();

    let completed_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--partition",
        "cpu",
        "--wrap",
        "true",
    ]);
    runtime.wait_for_job_state(completed_job_id, "COMPLETED");

    let active_view =
        runtime.run_checked(&["squeue", "--noheader", "-j", &completed_job_id.to_string()]);
    assert!(active_view.is_empty(), "squeue:\n{active_view}");

    let all_view = runtime.run_checked(&[
        "squeue",
        "--states=all",
        "--noheader",
        "-j",
        &completed_job_id.to_string(),
        "-O",
        "JobID,StateCompact",
    ]);
    assert!(
        all_view.contains(&completed_job_id.to_string()),
        "squeue:\n{all_view}"
    );
    assert!(all_view.contains("CD"), "squeue:\n{all_view}");

    let array_job_id = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "--parsable",
        "--partition",
        "cpu",
        "--array",
        "0-1%1",
        "--wrap",
        "while [ ! -e release-array ]; do sleep 0.05; done",
    ]);
    runtime.wait_for_condition(|| {
        let output = runtime.run_checked(&[
            "squeue",
            "--array",
            "--noheader",
            "-O",
            "JobID,StateCompact",
        ]);
        output.contains(&format!("{array_job_id}_0"))
            || output.contains(&format!("{array_job_id}_1"))
    });
    std::fs::write(runtime.root_dir().join("release-array"), "").unwrap();
}

#[test]
fn squeue_compresses_pending_array_ranges_and_limits_only_the_table_id() {
    let runtime = TestRuntime::new();
    let submit = |array| {
        runtime
            .submit_batch(&[
                "sbatch",
                "-t1",
                "--parsable",
                "--begin=now+1hour",
                "--array",
                array,
                "--wrap=true",
            ])
            .to_string()
    };
    let id = submit("26,30-32");
    let table = runtime.run_checked(&["squeue", "-j", &id]);
    let row = table.lines().nth(1).unwrap();
    let grouped = format!("{id}_[26,30-32]");
    assert_eq!(row.split(" | ").next().unwrap(), format!("{grouped:>18}"));

    let expanded = runtime.run_checked(&["squeue", "-h", "-j", &id, "--array", "-o", "%i"]);
    assert_eq!(expanded.lines().count(), 4);
    for task in [26, 30, 31, 32] {
        assert!(expanded.lines().any(|line| line == format!("{id}_{task}")));
    }

    let id = submit("10-11,13,15,17,19,21");
    let full = format!("{id}_[10-11,13,15,17,19,21]");
    let table = runtime.run_checked(&["squeue", "-h", "-j", &id]);
    assert_eq!(table.split(" | ").next().unwrap(), &full[..18]);
    assert_eq!(
        runtime.run_checked(&["squeue", "-h", "-j", &id, "-o", "%i"]),
        full
    );
}
