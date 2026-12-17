mod helpers;

use helpers::TestRuntime;

#[test]
fn inner_srun_obeys_an_explicit_task_count_and_rejects_excess() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "4")]);
    let bin = env!("CARGO_BIN_EXE_mslotd");
    for (option, count) in [("-n 1", 1), ("", 2)] {
        let body = format!("'{bin}' srun {option} --label sh -c 'echo rank-$SLURM_PROCID'");
        let output = r.run_checked(&["salloc", "-t", "1", "-n", "2", "sh", "-c", &body]);
        assert_eq!(
            output.lines().filter(|x| x.contains(": rank-")).count(),
            count,
            "{output}"
        );
    }
    for option in ["3", "0"] {
        let body = format!("'{bin}' srun -n {option} true");
        let output = r.run_output(&["salloc", "-t", "1", "-n", "2", "sh", "-c", &body]);
        assert!(!output.status.success(), "-n {option} was accepted");
        assert!(String::from_utf8_lossy(&output.stderr).contains("task"));
    }
}

#[test]
fn step_rejections_explain_requested_and_allocated_cpus() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "4")]);
    let bin = env!("CARGO_BIN_EXE_mslotd");
    for (options, expected) in [
        (
            "-n 3 -c 1",
            "3 tasks * 1 CPUs/task = 3 CPUs requested, 2 CPUs allocated",
        ),
        (
            "-n 2",
            "2 tasks * 2 CPUs/task = 4 CPUs requested, 2 CPUs allocated",
        ),
        (
            "-n 0 -c 1",
            "0 tasks * 1 CPUs/task = 0 CPUs requested, 2 CPUs allocated",
        ),
        (
            "-n 1 -c 0",
            "1 tasks * 0 CPUs/task = 0 CPUs requested, 2 CPUs allocated",
        ),
    ] {
        let body = format!("'{bin}' srun {options} true");
        let id = r.submit_batch(&["sbatch", "-t1", "-c2", "--parsable", "--wrap", &body]);
        r.wait_for_job_state(id, "FAILED");
        let output = std::fs::read_to_string(r.root_dir().join(format!("slurm-{id}.out"))).unwrap();
        assert!(output.contains(expected), "{options}: {output}");
        assert!(output.contains("must be positive"), "{output}");
    }
    let body = format!("'{bin}' srun -n 2 -c 1 sh -c 'echo accepted'");
    let id = r.submit_batch(&["sbatch", "-t1", "-c2", "--parsable", "--wrap", &body]);
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        std::fs::read_to_string(r.root_dir().join(format!("slurm-{id}.out")))
            .unwrap()
            .lines()
            .filter(|line| *line == "accepted")
            .count(),
        2
    );
}
