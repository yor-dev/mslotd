mod helpers;

use helpers::TestRuntime;
use std::{os::unix::process::ExitStatusExt, process::Stdio};

#[test]
fn queries_handle_a_closed_stdout_without_panicking() {
    let r = TestRuntime::new();
    let id = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--begin",
        "now+60",
        "--wrap",
        "true",
    ]);
    for args in [
        vec!["sacct".into()],
        vec!["squeue".into()],
        vec!["sinfo".into()],
        vec![
            "scontrol".into(),
            "show".into(),
            "job".into(),
            id.to_string(),
        ],
    ] {
        let mut p = r
            .command()
            .args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(p.stdout.take());
        let out = p.wait_with_output().unwrap();
        assert!(
            out.status.success() || out.status.signal() == Some(13),
            "{args:?}: {:?}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(!String::from_utf8_lossy(&out.stderr).contains("panicked"));
    }
}
