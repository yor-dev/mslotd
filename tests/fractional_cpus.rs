mod helpers;
use helpers::TestRuntime;

#[test]
fn two_half_cpu_jobs_fill_one_slot_across_restart() {
    let mut r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    let submit =
        |body: &str| r.submit_batch(&["sbatch", "-t1", "-c0.5", "--parsable", "--wrap", body]);
    let a = submit("while [ ! -e release-a ]; do sleep 0.1; done");
    let b = submit("while [ ! -e release-b ]; do sleep 0.1; done");
    r.wait_for_job_state(a, "RUNNING");
    r.wait_for_job_state(b, "RUNNING");
    let c = submit("echo $SLURM_CPUS_PER_TASK");
    r.restart_daemon();
    r.assert_job_state_stable(c, "PENDING");
    r.assert_job_details_contains(a, &["CPUs/Task=0.5", "ReqTRES=cpu=0.5"]);
    r.release("a");
    r.wait_for_job_state(c, "COMPLETED");
    let output = std::fs::read_to_string(r.root_dir().join(format!("slurm-{c}.out"))).unwrap();
    assert_eq!(output.trim(), "0.5");
    r.release("b");
    r.wait_for_job_state(b, "COMPLETED");
    assert_eq!(
        r.run_checked(&[
            "sacct",
            "-Pn",
            "-j",
            &format!("{a},{b},{c}"),
            "-o",
            "AllocCPUS"
        ]),
        "0.5\n0.5\n0.5"
    );
}

#[test]
fn fractional_cpu_environment_survives_nested_srun() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    let bin = env!("CARGO_BIN_EXE_mslotd");
    let body = format!("echo $SLURM_CPUS_PER_TASK; '{bin}' srun sh -c 'echo $SLURM_CPUS_PER_TASK'");
    let output = r.run_checked(&["salloc", "-t1", "-c0.5", "sh", "-c", &body]);
    assert_eq!(output, "0.5\n0.5");
    let output = r.run_checked(&[
        "srun",
        "-t1",
        "-n10",
        "-c0.1",
        "sh",
        "-c",
        "echo $SLURM_CPUS_ON_NODE",
    ]);
    assert_eq!(output.lines().collect::<Vec<_>>(), vec!["1"; 10]);
    for invalid in ["0", "0.0001", "1.001", "-0.5", "NaN"] {
        assert!(
            !r.run_output(&["srun", "-t1", "-c", invalid, "true"])
                .status
                .success()
        );
    }
}
