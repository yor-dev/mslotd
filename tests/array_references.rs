mod helpers;

use helpers::TestRuntime;

#[test]
fn displayed_array_ids_work_for_queries_controls_and_cancellation() {
    let r = TestRuntime::new();
    let id = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--array",
        "4-6",
        "--begin",
        "now+60",
        "--wrap",
        "true",
    ]);
    let element = format!("{id}_5");
    let all = r.run_checked(&["scontrol", "show", "job", &id.to_string()]);
    assert_eq!(all.matches("JobId=").count(), 3, "{all}");
    r.run_checked(&["scontrol", "hold", &element]);
    assert!(
        r.run_checked(&["scontrol", "show", "job", &element])
            .contains(&format!("ArrayTask={element}"))
    );
    let db = rusqlite::Connection::open(r.root_dir().join("lib/state.db")).unwrap();
    let held: i64 = db
        .query_row(
            "SELECT sum(held) FROM jobs WHERE array_job_id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(held, 1);
    r.run_checked(&["scontrol", "release", &element]);
    r.run_checked(&[
        "scontrol",
        "update",
        &format!("JobId={}", &id.to_string()),
        "JobName=renamed",
    ]);
    let accounting = r.run_checked(&["sacct", "-j", &id.to_string(), "-Pn", "-o", "JobID,JobName"]);
    assert_eq!(
        accounting.lines().filter(|x| x.contains("renamed")).count(),
        3,
        "{accounting}"
    );
    let one = r.run_checked(&["sacct", "-j", &element, "-Pn", "-o", "JobID"]);
    assert_eq!(one, element);
    assert_eq!(
        r.run_checked(&["scancel", &element]),
        format!("Cancelled job {element}")
    );
    for index in 4..=6 {
        assert!(all.contains(&format!("JobId={id}_{index} ")), "{all}");
    }
    let shown = r.run_checked(&["scontrol", "show", "job", &element]);
    assert!(shown.starts_with(&format!("JobId={element} ")), "{shown}");
    assert_eq!(
        r.run_checked(&["sacct", "-j", &element, "-Pn", "-o", "State"]),
        "CANCELLED"
    );
    assert_eq!(
        r.run_checked(&["scancel", &id.to_string()]),
        format!("Cancelled job {id}_6\nCancelled job {id}_4\nSkipped 1 inapplicable elements")
    );
    assert_eq!(
        r.run_checked(&["sacct", "-j", &id.to_string(), "-Pn", "-o", "State"])
            .lines()
            .filter(|x| *x == "CANCELLED")
            .count(),
        3
    );
    assert_eq!(
        r.run_checked(&["scancel", &id.to_string()]),
        "Skipped 3 inapplicable elements"
    );
}
