mod helpers;

use helpers::TestRuntime;

#[test]
fn srun_label_prefixes_stdout_and_stderr_lines() {
    let runtime = TestRuntime::new();

    let output = runtime.run_output(&[
        "srun",
        "-t",
        "60",
        "-p",
        "cpu",
        "--label",
        "--",
        "bash",
        "-lc",
        "echo labeled-out; echo labeled-err >&2",
    ]);
    assert!(
        output.status.success(),
        "srun failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stdout.contains("0: labeled-out"), "stdout:\n{stdout}");
    assert!(stderr.contains("0: labeled-err"), "stderr:\n{stderr}");
}

#[test]
fn srun_unbuffered_rejects_output_without_a_terminal() {
    let runtime = TestRuntime::new();
    let output = runtime.run_output(&[
        "srun",
        "-t",
        "1",
        "--unbuffered",
        "sh",
        "-c",
        "printf hello",
    ]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("require an inherited terminal"));
    assert!(output.stdout.is_empty());
}

#[test]
fn srun_pty_requires_a_terminal() {
    let runtime = TestRuntime::new();

    let output = runtime.run_output(&[
        "srun",
        "-t",
        "60",
        "-p",
        "cpu",
        "--pty",
        "--",
        "bash",
        "-lc",
        "echo pty-ok",
    ]);
    assert!(
        !output.status.success(),
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("require an inherited terminal"),
        "stderr:\n{stderr}"
    );
}
