mod helpers;
use helpers::TestRuntime;

#[test]
fn removed_options_and_fields_are_rejected_without_creating_jobs() {
    let r = TestRuntime::new();
    for flag in [
        "-N1",
        "--ntasks-per-node=1",
        "--mem-per-cpu=512M",
        "--gres=gpu:1",
        "--gpus-per-node=1",
        "--gpus-per-task=1",
        "--cpus-per-gpu=1",
        "--mem-per-gpu=512M",
        "-H",
        "--test-only",
        "--account=personal",
        "--qos=normal",
        "--wckey=test",
        "--comment=test",
        "--nice=1",
        "--mail-type=END",
        "--signal=USR1@30",
        "--cpu-bind=none",
    ] {
        let out = r.run_output(&["sbatch", "-t1", flag, "--wrap=true"]);
        assert!(!out.status.success(), "accepted {flag}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("unexpected argument"),
            "{flag}: {out:?}"
        );
    }
    for args in [
        vec!["srun", "-t1", "--immediate", "true"],
        vec!["srun", "-t1", "--exclusive", "true"],
        vec!["sacct", "--brief"],
        vec!["squeue", "--steps"],
        vec!["scancel", "--me"],
        vec!["scancel", "--name=test"],
        vec!["squeue", "-o", "%.18i"],
        vec!["sinfo", "-O", "Partition:20"],
        vec!["squeue", "-O", "%i"],
        vec!["sacct", "-o", "TotalCPU"],
        vec!["sacct", "-o", "JobID%20"],
        vec!["sbatch", "-t1", "--mem=0", "--wrap=true"],
    ] {
        let out = r.run_output(&args);
        assert!(!out.status.success(), "accepted {args:?}");
        assert!(!out.stderr.is_empty(), "{args:?}");
    }
    for args in [
        vec!["scontrol", "show", "node"],
        vec!["scontrol", "show", "partition"],
        vec!["scontrol", "show", "hostnames"],
        vec!["scontrol", "requeue", "1"],
        vec!["scontrol", "update", "JobId=1", "NumCPUs=2"],
    ] {
        let out = r.run_output(&args);
        assert!(!out.status.success(), "accepted {args:?}");
        assert!(!out.stderr.is_empty());
    }
    assert_eq!(r.run_checked(&["squeue", "-h"]), "");
}

#[test]
fn gpu_partition_advertises_only_resources_it_accepts_and_defaults_remain_small() {
    let r = TestRuntime::with_env(&[
        ("MSLOTD_CPU_COUNT", "4"),
        ("MSLOTD_MEMORY_MB", "4096"),
        ("MSLOTD_GPU_COUNT", "2"),
        ("MSLOTD_GPU_MODEL", "Test-GPU"),
    ]);
    assert_eq!(
        r.run_checked(&["sinfo", "-h", "-p", "cpu", "-o", "%G"]),
        "(null)"
    );
    assert_eq!(
        r.run_checked(&["sinfo", "-h", "-p", "gpu", "-o", "%G"]),
        "gpu:Test-GPU:2"
    );
    assert!(
        !r.run_output(&["sbatch", "-t1", "-G1", "--wrap=true"])
            .status
            .success()
    );
    let id = r.submit_batch(&["sbatch", "-t1", "-pgpu", "-G1", "--parsable", "--wrap=true"]);
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        r.run_checked(&["sacct", "-nP", "-j", &id.to_string(), "-o", "ReqMem"]),
        "512M"
    );
}
