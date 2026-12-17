mod helpers;
use helpers::TestRuntime;

#[test]
fn unknown_inputs_are_ignored_but_documented_unsupported_options_are_rejected() {
    let r = TestRuntime::new();
    for (command, key, args) in [
        (
            "sbatch",
            "SBATCH_USER_DATA",
            vec!["-t1", "--parsable", "--wrap", "true"],
        ),
        ("srun", "SRUN_USER_DATA", vec!["-t1", "true"]),
        ("squeue", "SQUEUE_USER_DATA", vec!["-h"]),
    ] {
        let output = r
            .command()
            .arg(command)
            .args(args)
            .env(key, "arbitrary")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }
    let output = r
        .command()
        .args(["sbatch", "-t1", "--wrap", "true"])
        .env("SBATCH_ACCOUNT", "unimplemented")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("SBATCH_ACCOUNT"));
}
