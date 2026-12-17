mod helpers;

use helpers::TestRuntime;
use nix::libc;
use std::fs;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::process::Stdio;
use std::time::{Duration, Instant};

#[test]
fn cancellation_and_client_loss_interrupt_blocked_label_delivery() {
    for label in [false, true] {
        for client_lost in [false, true] {
            let runtime = TestRuntime::new();
            let mut pipe = [0; 2];
            assert_eq!(unsafe { libc::pipe(pipe.as_mut_ptr()) }, 0);
            let reader = unsafe { OwnedFd::from_raw_fd(pipe[0]) };
            let writer = unsafe { OwnedFd::from_raw_fd(pipe[1]) };
            let mut command = runtime.command();
            command.args(["srun", "-t", "1"]);
            if label {
                command.arg("--label");
            }
            let mut client = command
                .args([
                    "sh",
                    "-c",
                    "echo $SLURM_JOB_ID > job; yes | head -c 100000000",
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::from(writer))
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let job: i64 = runtime.wait_for_file("job");
            runtime.wait_for_job_state(job, "RUNNING");
            if client_lost {
                client.kill().unwrap();
                client.wait().unwrap();
            } else {
                runtime.run_checked(&["scancel", &job.to_string()]);
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            runtime.wait_for_condition(|| {
                assert!(
                    Instant::now() < deadline,
                    "delivery retained the reservation"
                );
                runtime
                    .run_checked(&["sacct", "-n", "-P", "-j", &job.to_string(), "-o", "State"])
                    .lines()
                    .all(|s| s == "CANCELLED")
            });
            runtime.wait_for_condition(|| client.try_wait().unwrap().is_some());
            let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
            let reserved: i64 = conn
                .query_row("SELECT sum(reserved) FROM jobs", [], |row| row.get(0))
                .unwrap();
            assert_eq!(reserved, 0);
            assert!(!runtime.scontrol_show_job(job).contains("OutputFailed"));
            drop(reader);
        }
    }
}

#[test]
fn cancelling_a_stopped_batch_runs_its_term_handler() {
    let runtime = TestRuntime::new();
    let job = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--wrap",
        "trap 'touch handled; exit 0' TERM; echo $$ > pid; while :; do sleep 1; done",
    ]);
    let pid: i32 = runtime.wait_for_file("pid");
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    runtime.run_checked(&["scancel", &job.to_string()]);
    runtime.wait_for_job_state(job, "CANCELLED");
    assert!(runtime.root_dir().join("handled").exists());
}

#[test]
fn cancellation_interrupts_delivery_after_the_task_exits() {
    let runtime = TestRuntime::new();
    let (reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
    let size: libc::c_int = 1024;
    assert_eq!(
        unsafe {
            libc::setsockopt(
                writer.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&size as *const libc::c_int).cast(),
                std::mem::size_of_val(&size) as _,
            )
        },
        0
    );
    let mut client = runtime
        .command()
        .args([
            "srun",
            "-t",
            "1",
            "--label",
            "sh",
            "-c",
            "echo $SLURM_JOB_ID > job; head -c 8192 /dev/zero",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::from(OwnedFd::from(writer)))
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let job: i64 = runtime.wait_for_file("job");
    runtime.wait_for_condition(|| {
        let path = runtime
            .root_dir()
            .join(format!("lib/jobs/{job}/attempt-0/group.json"));
        let Ok(file) = fs::File::open(path) else {
            return false;
        };
        let identity: serde_json::Value = serde_json::from_reader(file).unwrap();
        let pid = identity["roots"][0]["pid"].as_i64().unwrap() as i32;
        unsafe { libc::kill(pid, 0) < 0 }
    });
    runtime.run_checked(&["scancel", &job.to_string()]);
    let deadline = Instant::now() + Duration::from_secs(10);
    runtime.wait_for_condition(|| {
        assert!(Instant::now() < deadline);
        client.try_wait().unwrap().is_some()
    });
    runtime.wait_for_job_state(job, "CANCELLED");
    assert!(!runtime.scontrol_show_job(job).contains("OutputFailed"));
    drop(reader);
}
