mod helpers;

use helpers::TestRuntime;

#[test]
fn begin_time_keeps_job_pending_until_requested_time() {
    let runtime = TestRuntime::new();

    let job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--begin",
            "now+3seconds",
            "--wrap",
            "true",
        ])
        .parse::<i64>()
        .expect("parse begin job id");

    let final_state = runtime.wait_for_job_state(job_id, "COMPLETED");
    assert_eq!(final_state, "COMPLETED");
    let db = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
    let (begin, start): (i64, i64) = db
        .query_row(
            "SELECT begin_time, start_time FROM jobs WHERE id = ?1",
            [job_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(
        start >= begin,
        "job started at {start} before its requested begin time {begin}"
    );
}
