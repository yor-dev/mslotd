mod helpers;
use helpers::TestRuntime;
use std::fs;

#[test]
fn impossible_pending_requests_do_not_block_jobs_and_resume_when_capacity_returns() {
    for (request, reduced, reason) in [
        (
            "-c4",
            "MSLOTD_CPU_COUNT=2\nMSLOTD_MEMORY_MB=4096\n",
            "PartitionConfig",
        ),
        (
            "--mem=4G",
            "MSLOTD_CPU_COUNT=4\nMSLOTD_MEMORY_MB=2048\n",
            "None",
        ),
    ] {
        let mut r = TestRuntime::with_env(&[("MSLOTD_GPU_COUNT", "0")]);
        let config = r.root_dir().parent().unwrap().join("no-config");
        let original = "MSLOTD_CPU_COUNT=4\nMSLOTD_MEMORY_MB=4096\n";
        std::fs::write(&config, original).unwrap();
        r.restart_daemon();
        let large = r.submit_batch(&[
            "sbatch",
            "-t1",
            "--parsable",
            "--begin=now+3seconds",
            request,
            "--wrap=true",
        ]);
        std::fs::write(&config, reduced).unwrap();
        r.restart_daemon();
        r.wait_for_condition(|| {
            r.scontrol_show_job(large)
                .contains(&format!("Reason={reason}"))
        });
        let small = r.submit_batch(&["sbatch", "-t1", "--parsable", "--wrap=true"]);
        r.wait_for_job_state(small, "COMPLETED");
        r.wait_for_job_state(large, "PENDING");
        assert!(
            r.run_checked(&[
                "squeue",
                "--start",
                "-j",
                &large.to_string(),
                "-O",
                "StartTime"
            ])
            .contains("N/A")
        );
        std::fs::write(&config, original).unwrap();
        r.restart_daemon();
        r.wait_for_job_state(large, "COMPLETED");
    }
}

#[test]
fn deleting_a_partition_fails_pending_work_without_blocking_the_surviving_partition() {
    let mut r = TestRuntime::with_env(&[("MSLOTD_GPU_COUNT", "0")]);
    let config = r.root_dir().parent().unwrap().join("no-config");
    let job = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--no-requeue",
        "--begin=now+1hour",
        "--wrap=touch must-not-run",
    ]);
    std::fs::write(&config, "MSLOTD_CPU_PARTITIONS=other\n").unwrap();
    r.restart_daemon();
    r.wait_for_job_state(job, "NODE_FAIL");
    assert!(r.scontrol_show_job(job).contains("Reason=NodeDown"));
    assert!(!r.root_dir().join("must-not-run").exists());
    let small = r.submit_batch(&["sbatch", "-t1", "--parsable", "--wrap=true"]);
    r.wait_for_job_state(small, "COMPLETED");
    std::fs::write(&config, "").unwrap();
    r.restart_daemon();
    r.wait_for_job_state(job, "NODE_FAIL");
    assert!(!r.root_dir().join("must-not-run").exists());
}

#[test]
fn requeue_enabled_partition_loss_recovers_when_the_partition_returns() {
    let mut r = TestRuntime::with_env(&[("MSLOTD_GPU_COUNT", "0")]);
    let config = r.root_dir().parent().unwrap().join("no-config");
    let job = r.submit_batch(&[
        "sbatch",
        "--requeue",
        "--begin=now+3seconds",
        "--parsable",
        "-t1",
        "--wrap=echo ${SLURM_RESTART_COUNT:-0} > recovered",
    ]);
    r.run_checked(&["scontrol", "hold", &job.to_string()]);
    fs::write(&config, "MSLOTD_CPU_PARTITIONS=other\n").unwrap();
    r.restart_daemon();
    r.wait_for_job_state(job, "NODE_FAIL");
    r.restart_daemon();
    r.wait_for_job_state(job, "NODE_FAIL");
    fs::write(&config, "").unwrap();
    r.restart_daemon();
    r.wait_for_job_state(job, "PENDING");
    r.run_checked(&["scontrol", "update", &format!("JobId={job}"), "TimeLimit=1"]);
    r.run_checked(&["scontrol", "release", &job.to_string()]);
    r.wait_for_job_state(job, "COMPLETED");
    assert_eq!(r.wait_for_file::<u32>("recovered"), 1);
}
