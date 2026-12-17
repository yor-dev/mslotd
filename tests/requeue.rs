mod helpers;

use std::fs;

use helpers::TestRuntime;

#[test]
fn failed_jobs_are_not_retried_even_when_requeue_is_enabled() {
    let runtime = TestRuntime::new();
    let attempt_log = runtime.root_dir().join("attempts.log");
    let wrap = format!("echo attempt >> {}; exit 1", attempt_log.display());

    let job_id = runtime
        .run_checked(&["sbatch", "-t", "60", "--parsable", "--wrap", &wrap])
        .parse::<i64>()
        .expect("parse requeue job id");

    let state = runtime.wait_for_job_state(job_id, "FAILED");
    assert_eq!(state, "FAILED");

    let attempts = fs::read_to_string(&attempt_log).expect("read attempt log");
    let attempt_count = attempts.lines().count();
    assert_eq!(attempt_count, 1, "attempt log contents:\n{attempts}");
    let job = runtime.submit_batch(&["sbatch", "-t1", "--parsable", "--requeue", "--wrap", &wrap]);
    runtime.wait_for_job_state(job, "FAILED");
    assert_eq!(fs::read_to_string(&attempt_log).unwrap().lines().count(), 2);
}

#[test]
fn keeper_loss_requeues_five_times_then_holds_and_no_requeue_disables_it() {
    use std::os::unix::fs::OpenOptionsExt;
    use std::process::Command;
    let r = TestRuntime::new();
    let path = r.root_dir().join("gate");
    assert!(
        Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let _gate = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(nix::libc::O_NONBLOCK)
        .open(path)
        .unwrap();
    let body = "echo $$ > task-pid; echo ${SLURM_RESTART_COUNT:-0} >> starts; read x < gate";
    let job = r.submit_batch(&["sbatch", "-t1", "--parsable", "--requeue", "--wrap", body]);
    for generation in 0..6 {
        r.wait_for_condition(|| {
            fs::read_to_string(r.root_dir().join("starts"))
                .is_ok_and(|text| text.lines().count() == generation + 1)
        });
        let pid = fs::read_to_string(r.root_dir().join("task-pid"))
            .unwrap()
            .trim()
            .to_string();
        let parent = Command::new("ps")
            .args(["-o", "ppid=", "-p", &pid])
            .output()
            .unwrap();
        let worker: i32 = String::from_utf8(parent.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(unsafe { nix::libc::kill(worker, nix::libc::SIGKILL) }, 0);
    }
    r.wait_for_condition(|| r.scontrol_show_job(job).contains("Reason=JobHeldAdmin"));
    assert_eq!(
        fs::read_to_string(r.root_dir().join("starts")).unwrap(),
        "0\n1\n2\n3\n4\n5\n"
    );
    assert!(r.scontrol_show_job(job).contains("JobState=PENDING"));
    r.run_checked(&["scontrol", "release", &job.to_string()]);
    r.wait_for_condition(|| {
        fs::read_to_string(r.root_dir().join("starts")).is_ok_and(|text| text.lines().count() == 7)
    });
    r.run_checked(&["scancel", &job.to_string()]);
    r.wait_for_job_state(job, "CANCELLED");
    let job = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--requeue",
        "--no-requeue",
        "--wrap",
        "echo $$ > no-requeue-pid; read x < gate",
    ]);
    r.wait_for_condition(|| {
        fs::read_to_string(r.root_dir().join("no-requeue-pid"))
            .is_ok_and(|value| value.trim().parse::<i32>().is_ok())
    });
    let pid = fs::read_to_string(r.root_dir().join("no-requeue-pid"))
        .unwrap()
        .trim()
        .to_string();
    let parent = Command::new("ps")
        .args(["-o", "ppid=", "-p", &pid])
        .output()
        .unwrap();
    let worker: i32 = String::from_utf8(parent.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(unsafe { nix::libc::kill(worker, nix::libc::SIGKILL) }, 0);
    r.wait_for_job_state(job, "FAILED");
    assert!(r.scontrol_show_job(job).contains("Reason=KeeperLost"));
}

#[test]
fn both_supervisors_lost_while_daemon_is_down_requeues_on_restore() {
    use std::os::unix::fs::OpenOptionsExt;
    use std::process::Command;
    let mut r = TestRuntime::new();
    let path = r.root_dir().join("gate");
    assert!(
        Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let _gate = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(nix::libc::O_NONBLOCK)
        .open(path)
        .unwrap();
    let job = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--requeue",
        "--wrap",
        "echo $$ > task-pid; echo ${SLURM_RESTART_COUNT:-0} >> restored; read x < gate",
    ]);
    r.wait_for_condition(|| {
        fs::read_to_string(r.root_dir().join("restored")).is_ok_and(|text| text == "0\n")
    });
    fn parent(pid: &str) -> i32 {
        let result = Command::new("ps")
            .args(["-o", "ppid=", "-p", pid])
            .output()
            .unwrap();
        String::from_utf8(result.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    }
    let task = fs::read_to_string(r.root_dir().join("task-pid"))
        .unwrap()
        .trim()
        .to_string();
    let worker = parent(&task);
    let anchor = parent(&worker.to_string());
    r.stop_daemon();
    assert_eq!(unsafe { nix::libc::kill(worker, nix::libc::SIGKILL) }, 0);
    assert_eq!(unsafe { nix::libc::kill(anchor, nix::libc::SIGKILL) }, 0);
    r.restart_daemon();
    r.wait_for_condition(|| {
        fs::read_to_string(r.root_dir().join("restored")).is_ok_and(|text| text == "0\n1\n")
    });
    r.run_checked(&["scancel", &job.to_string()]);
    r.wait_for_job_state(job, "CANCELLED");
}
