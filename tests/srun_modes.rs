mod helpers;

use helpers::TestRuntime;

#[test]
fn undocumented_no_wait_is_rejected() {
    let runtime = TestRuntime::new();
    let output = runtime.run_output(&["srun", "-t", "1", "--no-wait", "true"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--no-wait"));
}
