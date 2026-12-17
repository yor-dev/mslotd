mod helpers;
use helpers::TestRuntime;
use std::fs;

#[test]
fn array_dependencies_wait_for_all_elements_and_accept_element_references() {
    for (kind, failure) in [("afterok", false), ("afterany", true), ("afternotok", true)] {
        let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "4")]);
        let script = format!(
            "if [ $SLURM_ARRAY_TASK_ID = 0 ]; then exit {}; fi; echo ready > ready; while [ ! -e release ]; do sleep 0.02; done",
            u8::from(failure)
        );
        let array = r.submit_batch(&[
            "sbatch",
            "-t1",
            "--parsable",
            "--array=0-1%1",
            "--wrap",
            &script,
        ]);
        r.wait_for_condition(|| r.root_dir().join("ready").exists());
        let job = r.submit_batch(&[
            "sbatch",
            "-t1",
            "--parsable",
            "-d",
            &format!("{kind}:{array}"),
            "--wrap",
            "touch collected",
        ]);
        assert!(r.scontrol_show_job(job).contains("JobState=PENDING"));
        assert!(!r.root_dir().join("collected").exists());
        if !failure {
            let element = r.submit_batch(&[
                "sbatch",
                "-t1",
                "--parsable",
                "-d",
                &format!("afterok:{array}_0"),
                "--wrap",
                "true",
            ]);
            r.wait_for_job_state(element, "COMPLETED");
        }
        fs::write(r.root_dir().join("release"), "").unwrap();
        r.wait_for_job_state(job, "COMPLETED");
        assert!(r.root_dir().join("collected").exists());
    }
}

#[test]
fn after_waits_until_every_element_started_and_afterok_does_not_ignore_a_failed_element() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "4")]);
    let array = r.submit_batch(&["sbatch", "-t1", "--parsable", "--array=0-1%1", "--wrap", "echo ready > ready-$SLURM_ARRAY_TASK_ID; while [ ! -e release-$SLURM_ARRAY_TASK_ID ]; do sleep 0.02; done; exit $SLURM_ARRAY_TASK_ID"]);
    r.wait_for_condition(|| r.root_dir().join("ready-0").exists());
    let after = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "-d",
        &format!("after:{array}"),
        "--wrap",
        "true",
    ]);
    let ok = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "-d",
        &format!("afterok:{array}"),
        "--wrap",
        "touch wrong",
    ]);
    assert!(r.scontrol_show_job(after).contains("JobState=PENDING"));
    fs::write(r.root_dir().join("release-0"), "").unwrap();
    r.wait_for_condition(|| r.root_dir().join("ready-1").exists());
    r.wait_for_job_state(after, "COMPLETED");
    assert!(r.scontrol_show_job(ok).contains("JobState=PENDING"));
    fs::write(r.root_dir().join("release-1"), "").unwrap();
    r.wait_for_condition(|| {
        r.run_checked(&["sacct", "-nP", "-j", &format!("{array}_1"), "-o", "State"]) == "FAILED"
    });
    assert!(r.scontrol_show_job(ok).contains("JobState=PENDING"));
    assert!(!r.root_dir().join("wrong").exists());
}
