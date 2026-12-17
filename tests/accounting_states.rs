mod helpers;
use helpers::TestRuntime;

#[test]
fn sacct_exposes_base_states_to_external_job_watchers() {
    let r = TestRuntime::new();
    for _ in 0..5 {
        let job = r.submit_batch(&["sbatch", "-t1", "--parsable", "--wrap=sleep .2"]);
        for _ in 0..3 {
            let text = r.run_checked(&["sacct", "-nPX", "-j", &job.to_string(), "-o", "State"]);
            assert!(
                ["PENDING", "RUNNING", "COMPLETING", "COMPLETED"].contains(&text.as_str()),
                "{text}"
            );
        }
        r.wait_for_job_state(job, "COMPLETED");
    }
}
