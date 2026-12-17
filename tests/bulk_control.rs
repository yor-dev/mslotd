mod helpers;
use helpers::TestRuntime;
use std::{
    fs,
    process::{Command, Stdio},
};

#[test]
fn array_cancellation_finishes_before_a_closed_reader_can_interrupt_it() {
    let r = TestRuntime::new();
    let job = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--array",
        "0-999",
        "--begin",
        "now+60",
        "--wrap",
        "true",
    ]);
    let mut producer = r
        .command()
        .args(["scancel", &job.to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let head = Command::new("head")
        .args(["-n", "1"])
        .stdin(producer.stdout.take().unwrap())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(head.wait_with_output().unwrap().status.success());
    let result = producer.wait_with_output().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let rows = r.run_checked(&["sacct", "-j", &job.to_string(), "-Pn", "-o", "State"]);
    assert_eq!(rows.lines().filter(|s| *s == "CANCELLED").count(), 1000);
}

#[test]
fn whole_array_controls_skip_ineligible_elements_and_finish_before_printing() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_PARTITIONS", "cpu,other")]);
    assert!(
        Command::new("mkfifo")
            .arg(r.root_dir().join("gate"))
            .status()
            .unwrap()
            .success()
    );
    let job = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--array",
        "0-3%1",
        "--wrap",
        "echo started >> starts; touch ready; read x < gate",
    ]);
    r.wait_for_condition(|| r.root_dir().join("ready").exists());
    for args in [vec!["scontrol", "hold"], vec!["scontrol", "release"]] {
        let output = r.run_output(&[&args[..], &[job.to_string().as_str()][..]].concat());
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("Skipped 1"),
            "{output:?}"
        );
        assert!(String::from_utf8_lossy(&output.stderr).contains("unsupported"));
    }
    for change in ["JobName=renamed", "Partition=other", "TimeLimit=2"] {
        let mut child = r
            .command()
            .args([
                "scontrol",
                "update",
                &format!("JobId={}", &job.to_string()),
                change,
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stdout.take());
        let result = child.wait_with_output().unwrap();
        assert_eq!(
            result.status.success(),
            change.starts_with("TimeLimit="),
            "{result:?}"
        );
    }
    let conn = rusqlite::Connection::open(r.root_dir().join("lib/state.db")).unwrap();
    let pending: i64 = conn
        .query_row(
            "SELECT count(*) FROM jobs WHERE array_job_id=?1 AND state='PENDING'
             AND name='renamed' AND partition='other' AND time_limit_secs=120",
            [job],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending, 3);
    assert!(
        !r.run_output(&["scontrol", "hold", &format!("{job}_0")])
            .status
            .success()
    );
    r.run_checked(&["scancel", &job.to_string()]);
    assert_eq!(
        fs::read_to_string(r.root_dir().join("starts"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    let output = r.run_output(&["scontrol", "hold", &job.to_string()]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("Skipped 4"));
}
