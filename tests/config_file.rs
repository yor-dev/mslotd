mod helpers;
use helpers::TestRuntime;

#[test]
fn file_config_locates_the_daemon_and_client_resource_overrides_are_ignored() {
    let runtime = TestRuntime::new();
    let config = runtime.root_dir().join("test.env");
    std::fs::write(
        &config,
        format!(
            "MSLOTD_ROOT=\"{}\"\nMSLOTD_GPU_COUNT=1\nMSLOTD_GPU_MODEL=Test-GPU\n",
            runtime.root_dir().display()
        ),
    )
    .unwrap();
    let output = runtime
        .command()
        .env_remove("MSLOTD_ROOT")
        .env_remove("MSLOTD_GPU_COUNT")
        .env("MSLOTD_CONFIG", &config)
        .args([
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "-p",
            "gpu",
            "--begin",
            "now+3600seconds",
            "--wrap",
            "true",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let output = runtime
        .command()
        .env("MSLOTD_CONFIG", &config)
        .env("MSLOTD_GPU_COUNT", "0")
        .args(["sbatch", "-t", "60", "-p", "gpu", "--wrap", "true"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(runtime.root_dir())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
}
