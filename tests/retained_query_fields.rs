mod helpers;
use helpers::TestRuntime;

#[test]
fn long_node_names_and_existing_start_time_codes_keep_their_information() {
    let node = "node-with-a-name-longer-than-fifteen-characters";
    let r = TestRuntime::with_env(&[("MSLOTD_NODE_NAME", node)]);
    assert!(r.run_checked(&["sinfo", "-N"]).contains(node));
    let job = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--begin=2035-01-02T03:04:05",
        "--wrap=true",
    ]);
    assert_eq!(
        r.run_checked(&["squeue", "-h", "-j", &job.to_string(), "-o", "%S"]),
        "2035-01-02T03:04:05"
    );
    assert_eq!(
        r.run_checked(&["squeue", "-h", "-j", &job.to_string(), "-O", "StartTime"])
            .trim(),
        "2035-01-02T03:04:05"
    );
    r.run_checked(&["scancel", &job.to_string()]);
}
