mod helpers;

use helpers::TestRuntime;
use std::os::unix::process::CommandExt;

#[test]
fn subcommand_help_and_final_columns_are_readable() {
    let r = TestRuntime::with_env(&[
        ("MSLOTD_GPU_COUNT", "2"),
        ("MSLOTD_GPU_MODEL", "Test-GPU-With-A-Long-Name"),
    ]);
    for subcommand in [
        "sbatch", "srun", "salloc", "scontrol", "squeue", "sacct", "scancel", "sinfo",
    ] {
        let out = r.command().arg(subcommand).arg("--help").output().unwrap();
        assert!(out.status.success());
        let text = String::from_utf8(out.stdout).unwrap();
        let usage = text.lines().find(|x| x.starts_with("Usage:")).unwrap();
        assert!(
            !usage.contains(&format!("{subcommand} {subcommand}")),
            "{usage}"
        );
        assert!(
            usage.starts_with(&format!("Usage: mslotd {subcommand} ")),
            "{usage}"
        );
    }
}

#[test]
fn final_columns_are_not_truncated() {
    let r = TestRuntime::with_env(&[
        ("MSLOTD_GPU_COUNT", "2"),
        ("MSLOTD_GPU_MODEL", "Test-GPU-With-A-Long-Name"),
    ]);
    assert!(
        r.run_checked(&["sinfo", "-o", "%G"])
            .contains("Test-GPU-With-A-Long-Name")
    );
    let id = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--array",
        "0-1%1",
        "--wrap",
        "sleep 30",
    ]);
    r.wait_for_job_state(id, "RUNNING");
    let queue = r.run_checked(&["squeue", "--array"]);
    assert!(queue.contains("(JobArrayTaskLimit)"), "{queue}");
}

#[test]
fn executable_name_does_not_select_a_subcommand() {
    let r = TestRuntime::new();
    let out = r
        .command()
        .arg0("sbatch")
        .args(["-t1", "--wrap=true"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("unexpected argument"));
}
