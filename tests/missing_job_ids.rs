mod helpers;
use helpers::TestRuntime;
#[test]
fn nonexistent_queue_and_cancel_ids_have_native_exit_statuses() {
    let r = TestRuntime::new();
    let query = r.run_output(&["squeue", "-j999999"]);
    assert_eq!(query.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&query.stderr).contains("Invalid job id specified"));
    for id in ["999999", "999999_1"] {
        let out = r.run_output(&["scancel", id]);
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        assert!(out.stdout.is_empty() && out.stderr.is_empty(), "{out:?}");
    }
    assert_eq!(
        r.run_output(&["scancel", "999999.0"]).status.code(),
        Some(1)
    );
    let job = r.submit_batch(&["sbatch", "-t1", "--parsable", "--wrap=true"]);
    r.wait_for_job_state(job, "COMPLETED");
    assert_eq!(
        r.run_output(&["scancel", &job.to_string()]).status.code(),
        Some(0)
    );
}
