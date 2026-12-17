mod helpers;

use helpers::TestRuntime;

#[test]
fn sbatch_rejects_unknown_constraint() {
    let runtime = TestRuntime::new();

    let output = runtime.run_output(&[
        "sbatch",
        "-t",
        "60",
        "--constraint",
        "missing_feature",
        "--wrap",
        "true",
    ]);
    assert!(
        !output.status.success(),
        "sbatch unexpectedly succeeded\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("constraint \"missing_feature\" does not match local features"),
        "stderr:\n{stderr}"
    );
}

#[test]
fn configured_features_are_available_on_cpu_and_gpu_partitions() {
    let r = TestRuntime::with_env(&[("MSLOTD_FEATURES", "fast"), ("MSLOTD_GPU_COUNT", "1")]);
    for partition in ["cpu", "gpu"] {
        r.run_checked(&[
            "srun",
            "-t",
            "1",
            "-p",
            partition,
            "--constraint",
            "fast",
            "true",
        ]);
        let text = r.run_checked(&["sinfo", "-p", partition, "--noheader", "-O", "features"]);
        assert!(text.contains("fast"), "{text}");
    }
}

#[test]
fn features_describe_the_node_instead_of_partition_names() {
    let r = TestRuntime::with_env(&[
        ("MSLOTD_CPU_PARTITIONS", "cpu_alias"),
        ("MSLOTD_GPU_PARTITIONS", "gpu_alias"),
        ("MSLOTD_GPU_COUNT", "1"),
    ]);
    for partition in ["cpu_alias", "gpu_alias"] {
        r.run_checked(&["srun", "-t1", "-p", partition, "-Cgpu", "true"]);
        let features = r.run_checked(&["sinfo", "-p", partition, "-hO", "Features"]);
        assert!(
            features.split(',').any(|value| value.trim() == "gpu"),
            "{features}"
        );
        let output = r.run_output(&["srun", "-t1", "-p", partition, "-C", partition, "true"]);
        assert!(!output.status.success(), "{output:?}");
    }
}
