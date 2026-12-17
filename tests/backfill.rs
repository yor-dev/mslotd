mod helpers;
use helpers::TestRuntime;

#[test]
fn backfill_prevents_starvation_and_all_submission_paths_obey_priority() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "4")]);
    let running = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "-c",
        "3",
        "--parsable",
        "--wrap",
        "while [ ! -e release-running ]; do sleep 0.05; done",
    ]);
    // Keep the reservation well in the future while testing backfill.
    r.run_checked(&[
        "scontrol",
        "update",
        &format!("JobId={}", &running.to_string()),
        "TimeLimit=10",
    ]);
    let head = r.submit_batch(&[
        "sbatch",
        "-t",
        "60",
        "-c",
        "4",
        "--parsable",
        "--wrap",
        "while [ ! -e release-head ]; do sleep 0.05; done",
    ]);
    let short = r.submit_batch(&["sbatch", "-t", "00:00:01", "--parsable", "--wrap", "true"]);
    r.wait_for_job_state(short, "COMPLETED");
    let long = r.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", "true"]);
    r.assert_job_details_contains(long, &["State=PENDING", "Reason=Priority"]);
    let starts = r.run_checked(&[
        "squeue",
        "--start",
        "--noheader",
        "-j",
        &format!("{head},{long}"),
        "-O",
        "JobID,StartTime",
    ]);
    for line in starts.lines() {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        if fields[0] == head.to_string() {
            assert_ne!(fields[1], "N/A");
        }
        if fields[0] == long.to_string() {
            assert_eq!(fields[1], "N/A");
        }
    }
    let mut queued = r
        .command()
        .args(["srun", "-t", "60", "-J", "queued-srun", "true"])
        .spawn()
        .unwrap();
    r.wait_for_condition(|| {
        !r.run_checked(&["squeue", "-n", "queued-srun", "-h", "-o", "%i"])
            .is_empty()
    });
    let queued_id = r
        .run_checked(&["squeue", "-n", "queued-srun", "-h", "-o", "%i"])
        .parse::<i64>()
        .unwrap();
    r.wait_for_job_state(queued_id, "PENDING");
    r.assert_job_details_contains(queued_id, &["State=PENDING", "Reason=Priority"]);

    std::fs::write(r.root_dir().join("release-running"), "").unwrap();
    r.wait_for_job_state(head, "RUNNING");
    r.assert_job_details_contains(long, &["State=PENDING", "Reason=Resources"]);
    std::fs::write(r.root_dir().join("release-head"), "").unwrap();
    r.wait_for_job_state(head, "COMPLETED");
    r.wait_for_job_state(long, "COMPLETED");
    r.wait_for_job_state(queued_id, "COMPLETED");
    assert!(queued.wait().unwrap().success());
}

#[test]
fn planned_duration_never_terminates_job() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "2")]);
    let id = r.submit_batch(&[
        "sbatch",
        "-t",
        "00:00:01",
        "--parsable",
        "--wrap",
        "sleep 62; touch overrun; while [ ! -e release ]; do sleep 0.05; done",
    ]);
    r.wait_for_condition(|| r.root_dir().join("overrun").exists());
    r.assert_job_details_contains(id, &["State=RUNNING", "TimeLimit=00:01:00"]);
    std::fs::write(r.root_dir().join("release"), "").unwrap();
    r.wait_for_job_state(id, "COMPLETED");
}

#[test]
fn top_level_duration_is_required_but_allocation_steps_need_none() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "2")]);
    for command in ["sbatch", "srun", "salloc"] {
        for time in [
            None,
            Some("0"),
            Some("00:00:00"),
            Some("UNLIMITED"),
            Some("infinite"),
        ] {
            let mut args = vec![command];
            if let Some(value) = time {
                args.extend(["-t", value]);
            }
            if command == "sbatch" {
                args.extend(["--wrap", "true"]);
            } else {
                args.push("true");
            }
            let output = r.run_output(&args);
            assert!(!output.status.success(), "{args:?}: {output:?}");
            assert!(String::from_utf8_lossy(&output.stderr).contains(
                if matches!(time, Some("UNLIMITED" | "infinite")) {
                    "time limit"
                } else {
                    "positive planned duration"
                }
            ));
        }
    }
    let script = r.root_dir().join("planned.sh");
    std::fs::write(&script, "#!/bin/sh\n#SBATCH -t 1\ntrue\n").unwrap();
    let id = r.submit_batch(&["sbatch", "--parsable", script.to_str().unwrap()]);
    r.wait_for_job_state(id, "COMPLETED");
    let output = r.run_output(&[
        "salloc",
        "-t",
        "1",
        "sh",
        "-c",
        &format!("'{}' srun true", env!("CARGO_BIN_EXE_mslotd")),
    ]);
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("Granted job allocation"),
        "{output:?}"
    );
    assert!(output.stdout.is_empty(), "{output:?}");
}
