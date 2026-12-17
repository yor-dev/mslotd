mod helpers;
use helpers::TestRuntime;
use std::fs;
use std::os::unix::fs::OpenOptionsExt;
use std::process::Stdio;

#[test]
fn default_signals_tasks_batch_selects_shell_and_full_includes_children() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "4")]);
    let gate = r.root_dir().join("gate");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&gate)
            .status()
            .unwrap()
            .success()
    );
    let _gate = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(nix::libc::O_NONBLOCK)
        .open(gate)
        .unwrap();
    let bin = env!("CARGO_BIN_EXE_mslotd");
    let body = format!(
        "trap 'echo batch >> events' USR1; sh -c 'trap \"echo child >> events\" USR1; echo ready > child-ready; while :; do read x < gate; done' & '{bin}' srun sh -c 'trap \"echo step >> events\" USR1; echo ready > step-ready; while :; do read x < gate; done' & step=$!; while kill -0 $step 2>/dev/null; do wait $step; done"
    );
    let job = r.submit_batch(&["sbatch", "-t1", "--parsable", "--wrap", &body]);
    r.wait_for_condition(|| {
        r.root_dir().join("step-ready").exists() && r.root_dir().join("child-ready").exists()
    });
    r.run_checked(&["scancel", "-s", "USR1", &job.to_string()]);
    r.wait_for_condition(|| {
        fs::read_to_string(r.root_dir().join("events"))
            .is_ok_and(|text| text.lines().any(|line| line == "step"))
    });
    assert_eq!(
        fs::read_to_string(r.root_dir().join("events")).unwrap(),
        "step\n"
    );
    r.run_checked(&["scancel", "-b", "-s", "USR1", &format!("{job}.0")]);
    r.wait_for_condition(|| {
        fs::read_to_string(r.root_dir().join("events"))
            .is_ok_and(|text| text.lines().filter(|line| *line == "step").count() == 2)
    });
    r.run_checked(&["scancel", "-b", "-s", "USR1", &job.to_string()]);
    r.wait_for_condition(|| {
        fs::read_to_string(r.root_dir().join("events")).is_ok_and(|text| text.contains("batch\n"))
    });
    let text = fs::read_to_string(r.root_dir().join("events")).unwrap();
    assert_eq!(text, "step\nstep\nbatch\n");
    r.run_checked(&["scancel", "-b", "-f", "-s", "USR1", &job.to_string()]);
    r.wait_for_condition(|| {
        fs::read_to_string(r.root_dir().join("events")).is_ok_and(|text| {
            text.contains("child\n")
                && text.lines().filter(|line| *line == "step").count() >= 3
                && text.lines().filter(|line| *line == "batch").count() >= 2
        })
    });
    assert!(r.scontrol_show_job(job).contains("JobState=RUNNING"));
    r.run_checked(&["scancel", &job.to_string()]);
    r.wait_for_job_state(job, "CANCELLED");
}

#[test]
fn batch_without_steps_ignores_default_signal_and_srun_signals_its_tasks() {
    let r = TestRuntime::new();
    let job = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--wrap",
        "echo ready > batch-ready; sleep 60",
    ]);
    r.wait_for_condition(|| r.root_dir().join("batch-ready").exists());
    r.run_checked(&["scancel", "-s", "USR1", &job.to_string()]);
    assert!(r.scontrol_show_job(job).contains("JobState=RUNNING"));
    r.run_checked(&["scancel", &job.to_string()]);
    r.wait_for_job_state(job, "CANCELLED");
    let child = r
        .command()
        .args([
            "srun",
            "-t1",
            "-n2",
            "sh",
            "-c",
            "trap 'exit 7' USR1; echo ready > ready-$SLURM_PROCID; while :; do read x; done",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    r.wait_for_condition(|| {
        r.root_dir().join("ready-0").exists() && r.root_dir().join("ready-1").exists()
    });
    let id = r
        .run_checked(&["squeue", "-h", "-o", "%i"])
        .trim()
        .to_string();
    r.run_checked(&["scancel", "-s", "USR1", &id]);
    let result = child.wait_with_output().unwrap();
    assert_eq!(result.status.code(), Some(7), "{result:?}");
}
