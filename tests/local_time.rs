mod helpers;

use helpers::TestRuntime;

#[test]
fn local_times_are_parsed_and_displayed_in_the_clients_timezone() {
    let r = TestRuntime::with_env(&[("TZ", "JST-9")]);
    let id = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--begin",
        "2035-07-01T12:34:56",
        "--wrap",
        "true",
    ]);
    let db = rusqlite::Connection::open(r.root_dir().join("lib/state.db")).unwrap();
    let begin: i64 = db
        .query_row("select begin_time from jobs where id=?1", [id], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(begin, 2066873696);
    db.execute("update jobs set submit_time=0 where id=?1", [id])
        .unwrap();
    let show = r.scontrol_show_job(id);
    assert!(show.contains("BeginTime=2035-07-01T12:34:56"), "{show}");

    let accounting = r.run_checked(&["sacct", "-j", &id.to_string(), "-Pn", "-o", "Submit"]);
    assert_eq!(accounting, "1970-01-01T09:00:00");
}
