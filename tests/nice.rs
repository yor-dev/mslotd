mod helpers;
use helpers::TestRuntime;

#[test]
fn normal_job_passes_an_older_nice_job_without_preempting() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    let submit = |nice: &str, command: &str| {
        r.submit_batch(&["sbatch", "-t1", "--parsable", nice, "--wrap", command])
    };
    let first = submit(
        "--nice=200",
        "while [ ! -e release-first ]; do sleep 0.1; done",
    );
    r.wait_for_job_state(first, "RUNNING");
    let low = submit("--nice", "true");
    let normal = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--wrap",
        "while [ ! -e release-normal ]; do sleep 0.1; done",
    ]);
    r.assert_job_details_contains(first, &["JobState=RUNNING", "Priority=1800 Nice=200"]);
    r.assert_job_details_contains(low, &["JobState=PENDING", "Priority=1900 Nice=100"]);
    r.assert_job_details_contains(normal, &["JobState=PENDING", "Priority=2000 Nice=0"]);
    r.release("first");
    r.wait_for_job_state(normal, "RUNNING");
    r.assert_job_state_stable(low, "PENDING");
    r.release("normal");
    r.wait_for_job_state(low, "COMPLETED");
}

#[test]
fn nice_in_batch_headers_can_be_overridden_and_invalid_values_are_rejected() {
    let r = TestRuntime::with_env(&[("MSLOTD_PRIORITY_TYPE", "basic")]);
    std::fs::write(
        r.root_dir().join("job.sh"),
        "#!/bin/sh\n#SBATCH --nice=42\ntrue\n",
    )
    .unwrap();
    let base = ["sbatch", "-t1", "--parsable", "--begin=now+1hour"];
    for (option, expected) in [
        (None, "Priority=4294901717 Nice=42"),
        (Some("--nice=0"), "Priority=4294901758 Nice=0"),
    ] {
        let mut args = base.to_vec();
        args.extend(option);
        args.push("job.sh");
        let id = r.submit_batch(&args);
        r.assert_job_details_contains(id, &[expected]);
        r.run_checked(&["scontrol", "update", &format!("JobId={id}"), "Priority=10"]);
        r.assert_job_details_contains(id, &["Priority=10 Nice=0"]);
    }
    for flag in [
        "--nice=-1",
        "--nice=-2147483646",
        "--nice=2147483646",
        "--nice=foo",
    ] {
        assert!(
            !r.run_output(&["sbatch", "-t1", flag, "--wrap=true"])
                .status
                .success()
        );
    }
}

#[test]
fn held_jobs_keep_adjustments_until_release() {
    let r = TestRuntime::with_env(&[("MSLOTD_PRIORITY_TYPE", "basic")]);
    let id = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--begin=now+1hour",
        "--nice=2147483645",
        "--wrap=true",
    ]);
    let update = |field: &str| {
        r.run_checked(&["scontrol", "update", &format!("JobId={id}"), field]);
    };
    r.assert_job_details_contains(id, &["Priority=2147418114 Nice=2147483645"]);
    update("Priority=0");
    r.assert_job_details_contains(id, &["Priority=0 Nice=2147483645"]);
    update("Nice=25");
    r.assert_job_details_contains(id, &["Priority=0 Nice=25"]);
    r.run_checked(&["scontrol", "release", &id.to_string()]);
    r.assert_job_details_contains(id, &["Priority=4294901734 Nice=25"]);
    update("Priority=100");
    r.assert_job_details_contains(id, &["Priority=100 Nice=0"]);
    update("Nice=10");
    r.assert_job_details_contains(id, &["Priority=100 Nice=0"]);
}

#[test]
fn existing_jobs_keep_automatic_and_explicit_priorities_on_upgrade() {
    let mut r = TestRuntime::with_env(&[("MSLOTD_PRIORITY_TYPE", "basic")]);
    let args = [
        "sbatch",
        "-t1",
        "--parsable",
        "--begin=now+1hour",
        "--wrap=true",
    ];
    let automatic = r.submit_batch(&args);
    let explicit = r.submit_batch(&args);
    let done = r.submit_batch(&["sbatch", "-t1", "--parsable", "--wrap=true"]);
    r.wait_for_job_state(done, "COMPLETED");
    r.run_checked(&[
        "scontrol",
        "update",
        &format!("JobId={explicit}"),
        "Priority=100",
    ]);
    r.stop_daemon();
    rusqlite::Connection::open(r.root_dir().join("lib/state.db"))
        .unwrap()
        .execute_batch("ALTER TABLE jobs DROP COLUMN nice; ALTER TABLE jobs DROP COLUMN submit_seq; ALTER TABLE jobs DROP COLUMN saved_priority")
        .unwrap();
    r.restart_daemon();
    r.assert_job_details_contains(done, &["Priority=0 Nice=0"]);
    r.assert_job_details_contains(automatic, &["Priority=4294901759 Nice=0"]);
    r.assert_job_details_contains(explicit, &["Priority=100 Nice=0"]);
}

#[test]
fn array_uses_one_submission_slot_across_restart() {
    let mut r = TestRuntime::with_env(&[("MSLOTD_PRIORITY_TYPE", "basic")]);
    let id = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--begin=now+1hour",
        "--array=0-2",
        "--nice=2",
        "--wrap=true",
    ]);
    r.restart_daemon();
    for task in 0..3 {
        let details = r.run_checked(&["scontrol", "show", "job", &format!("{id}_{task}")]);
        assert!(details.contains("Priority=4294901757 Nice=2"), "{details}");
    }
    let next = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--begin=now+1hour",
        "--wrap=true",
    ]);
    r.assert_job_details_contains(next, &["Priority=4294901758 Nice=0"]);
    assert!(
        !r.run_output(&["scontrol", "update", &format!("JobId={next}"), "Nice=-1"])
            .status
            .success()
    );
}

#[test]
fn multifactor_uses_wait_time_cpu_share_and_nice_in_the_queue() {
    let r = TestRuntime::with_env(&[
        ("MSLOTD_CPU_COUNT", "4"),
        ("MSLOTD_PRIORITY_MAX_AGE", "1"),
        ("MSLOTD_PRIORITY_WEIGHT_AGE", "1200"),
        ("MSLOTD_PRIORITY_WEIGHT_JOB_SIZE", "800"),
        ("MSLOTD_PRIORITY_WEIGHT_PARTITION", "200"),
        ("MSLOTD_PRIORITY_WEIGHT_FAIRSHARE", "50"),
        ("MSLOTD_PRIORITY_WEIGHT_QOS", "10"),
    ]);
    let blocker = r.submit_batch(&[
        "sbatch",
        "-t1",
        "-c4",
        "--parsable",
        "--wrap",
        "while [ ! -e release-blocker ]; do sleep 0.1; done",
    ]);
    r.wait_for_job_state(blocker, "RUNNING");
    let small = r.submit_batch(&[
        "sbatch",
        "-t1",
        "-c0.5",
        "-n2",
        "--nice=100",
        "--parsable",
        "--wrap",
        "while [ ! -e release-small ]; do sleep 0.1; done",
    ]);
    let large = r.submit_batch(&["sbatch", "-t1", "-c4", "--parsable", "--wrap=true"]);
    rusqlite::Connection::open(r.root_dir().join("lib/state.db"))
        .unwrap()
        .execute(
            "UPDATE jobs SET submit_time=submit_time-120 WHERE id=?1",
            [small],
        )
        .unwrap();
    r.assert_job_details_contains(small, &["Priority=1560 Nice=100"]);
    r.release("blocker");
    r.wait_for_job_state(small, "RUNNING");
    r.assert_job_state_stable(large, "PENDING");
    r.release("small");
    r.wait_for_job_state(large, "COMPLETED");
}

#[test]
fn upgrade_snapshots_started_jobs_before_policy_changes() {
    let mut r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "4")]);
    let job = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--nice=50",
        "--wrap",
        "while [ ! -e release-job ]; do sleep 0.1; done",
    ]);
    r.wait_for_job_state(job, "RUNNING");
    r.stop_daemon();
    rusqlite::Connection::open(r.root_dir().join("lib/state.db"))
        .unwrap()
        .execute_batch("ALTER TABLE jobs DROP COLUMN saved_priority")
        .unwrap();
    r.restart_daemon();
    r.assert_job_details_contains(job, &["Priority=1200 Nice=50"]);
    std::fs::write(
        r.root_dir().parent().unwrap().join("no-config"),
        "MSLOTD_PRIORITY_TYPE=basic\n",
    )
    .unwrap();
    r.restart_daemon();
    r.assert_job_details_contains(job, &["JobState=RUNNING", "Priority=1200 Nice=50"]);
    r.release("job");
    r.wait_for_job_state(job, "COMPLETED");
    r.assert_job_details_contains(job, &["Priority=1200 Nice=50"]);
}
