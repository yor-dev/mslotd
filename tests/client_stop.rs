mod helpers;

use helpers::TestRuntime;
use nix::libc;
use std::io::Read;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

fn fifo(runtime: &TestRuntime, name: &str) -> std::path::PathBuf {
    let path = runtime.root_dir().join(name);
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    path
}

fn wait_for<T>(mut check: impl FnMut() -> Option<T>) -> T {
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(Instant::now() < until, "timed out waiting for a condition");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn wait_row(runtime: &TestRuntime, id: i64) -> (String, String, i64) {
    wait_for(|| {
        let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
        let row = conn
            .query_row(
                "SELECT state,state_reason,reserved FROM jobs WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        (row.0 == "COMPLETED" || row.0 == "FAILED" || row.0 == "CANCELLED").then_some(row)
    })
}

fn pending_job(runtime: &TestRuntime, after: i64) -> Option<i64> {
    let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
    conn.query_row(
        "SELECT id FROM jobs WHERE parent_job_id IS NULL AND id>?1 AND state='PENDING' ORDER BY id LIMIT 1",
        [after],
        |r| r.get(0),
    )
    .ok()
}

fn start_client(runtime: &TestRuntime) -> Child {
    runtime
        .command()
        .args(["srun", "-t", "1", "sh", "-c", "exit 0"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

fn blocker(runtime: &TestRuntime, gate: &std::path::Path) -> i64 {
    runtime.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--wrap",
        &format!("read value < {}", gate.display()),
    ])
}

#[test]
fn a_stopped_starting_client_cancels_and_reports_its_reason() {
    let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    let gate = fifo(&runtime, "gate");
    let first = blocker(&runtime, &gate);
    runtime.wait_for_job_state(first, "RUNNING");
    let mut client = start_client(&runtime);
    let job = wait_for(|| pending_job(&runtime, first));
    let pid = client.id() as i32;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    std::fs::write(&gate, b"go\n").unwrap();
    let (state, reason, reserved) = wait_row(&runtime, job);
    assert_eq!(state, "CANCELLED");
    assert_eq!(reason, "ClientStopped");
    assert_eq!(reserved, 0);
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    let status = client.wait().unwrap();
    assert!(!status.success());
    let mut stderr = String::new();
    client
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        stderr.contains("stopped while starting"),
        "client stderr: {stderr}"
    );
    runtime.wait_for_job_state(first, "COMPLETED");
}

#[test]
fn ctrl_z_while_pending_is_not_cancelled() {
    let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    let gate = fifo(&runtime, "gate");
    let first = blocker(&runtime, &gate);
    runtime.wait_for_job_state(first, "RUNNING");
    let mut client = start_client(&runtime);
    let job = wait_for(|| pending_job(&runtime, first));
    let pid = client.id() as i32;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTSTP) }, 0);
    std::thread::sleep(Duration::from_millis(500));
    std::fs::write(&gate, b"go\n").unwrap();
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        pending_job(&runtime, first),
        Some(job),
        "Ctrl-Z must keep the job pending even when capacity is free"
    );
    assert!(client.try_wait().unwrap().is_none());
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    let (state, reason, _) = wait_row(&runtime, job);
    assert_eq!(state, "COMPLETED", "{reason}");
    assert_eq!(client.wait().unwrap().code(), Some(0));
    runtime.wait_for_job_state(first, "COMPLETED");
}

#[test]
fn a_running_client_held_in_a_slow_start_is_not_cancelled() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;

    struct Cleanup {
        client: Option<Child>,
        hook: UnixStream,
    }
    impl Drop for Cleanup {
        fn drop(&mut self) {
            if let Some(mut client) = self.client.take() {
                let _ = client.kill();
                let _ = client.wait();
            }
            let _ = self.hook.write_all(b"GGGGGGGGGGGGGGGG");
        }
    }

    let (observer, hook) = UnixStream::pair().unwrap();
    observer
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    let fd = hook.as_raw_fd();
    assert_eq!(unsafe { libc::fcntl(fd, libc::F_SETFD, 0) }, 0);
    let descriptor = fd.to_string();
    let runtime = TestRuntime::with_env(&[
        ("MSLOTD_CPU_COUNT", "1"),
        ("MSLOTD_KEEPER_TEST_FD", &descriptor),
    ]);
    let client = runtime
        .command()
        .args(["srun", "-t", "1", "sh", "-c", "exit 0"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut cleanup = Cleanup {
        client: Some(client),
        hook: hook.try_clone().unwrap(),
    };
    let mut reader = BufReader::new(observer.try_clone().unwrap());
    let mut writer = observer;
    let mut line = String::new();
    loop {
        assert!(reader.read_line(&mut line).unwrap() > 0);
        if line.trim() == "ready" {
            break;
        }
        writer.write_all(b"G").unwrap();
        line.clear();
    }
    line.clear();
    let job: i64 = wait_for(|| {
        let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
        conn.query_row(
            "SELECT id FROM jobs WHERE parent_job_id IS NULL ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .ok()
    });
    std::thread::sleep(Duration::from_secs(4));
    let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
    let (state, reason): (String, String) = conn
        .query_row(
            "SELECT state,state_reason FROM jobs WHERE id=?1",
            [job],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, "CONFIGURING", "{reason}");
    assert_ne!(reason, "ClientStopped");
    let pid = cleanup.client.as_ref().unwrap().id() as i32;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTSTP) }, 0);
    std::thread::sleep(Duration::from_secs(3));
    let (state, reason): (String, String) = conn
        .query_row(
            "SELECT state,state_reason FROM jobs WHERE id=?1",
            [job],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, "CONFIGURING", "{reason}");
    assert_ne!(reason, "ClientStopped");
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    let mut release = writer.try_clone().unwrap();
    let mut rest = BufReader::new(reader.into_inner());
    std::thread::spawn(move || {
        let mut line = String::new();
        while rest.read_line(&mut line).unwrap_or(0) > 0 {
            if release.write_all(b"G").is_err() {
                break;
            }
            line.clear();
        }
    });
    let mut client = cleanup.client.take().unwrap();
    let _ = client.kill();
    let _ = client.wait();
    let _ = runtime.run_output(&["scancel", &job.to_string()]);
    let (_, reason, _) = wait_row(&runtime, job);
    assert_ne!(
        reason, "ClientStopped",
        "a slow start with a running client must not be cancelled as stopped"
    );
}

#[test]
fn a_stopped_step_client_in_an_allocation_is_cancelled() {
    use std::io::{BufRead, BufReader, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;

    let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "2")]);
    let release = runtime.root_dir().join("release");
    let loop_command = format!("while [ ! -e {} ]; do sleep 0.1; done", release.display());
    let mut allocation = runtime
        .command()
        .args(["salloc", "-n", "2", "-t", "1", "sh", "-c", &loop_command])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let allocation_id: i64 = wait_for(|| {
        let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
        conn.query_row(
            "SELECT id FROM jobs WHERE parent_job_id IS NULL AND state='RUNNING' ORDER BY id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .ok()
    });

    let (observer, hook) = UnixStream::pair().unwrap();
    observer
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    let fd = hook.as_raw_fd();
    assert_eq!(unsafe { libc::fcntl(fd, libc::F_SETFD, 0) }, 0);
    let descriptor = fd.to_string();
    let mut client = runtime
        .command()
        .args(["srun", "-n", "1", "true"])
        .env("SLURM_JOB_ID", allocation_id.to_string())
        .env("MSLOTD_KEEPER_TEST_FD", &descriptor)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = BufReader::new(observer.try_clone().unwrap());
    let mut writer = observer;
    let mut line = String::new();
    loop {
        assert!(reader.read_line(&mut line).unwrap() > 0);
        if line.trim() == "submitted" {
            break;
        }
        writer.write_all(b"G").unwrap();
        line.clear();
    }
    let step: i64 = wait_for(|| {
        let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
        conn.query_row(
            "SELECT id FROM jobs WHERE parent_job_id=?1 AND state='CONFIGURING' ORDER BY id DESC LIMIT 1",
            [allocation_id],
            |r| r.get(0),
        )
        .ok()
    });
    assert_eq!(unsafe { libc::kill(client.id() as i32, libc::SIGSTOP) }, 0);
    let (state, reason): (String, String) = wait_for(|| {
        let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
        let row = conn
            .query_row(
                "SELECT state,state_reason FROM jobs WHERE id=?1",
                [step],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        (row.0 == "CANCELLED").then_some(row)
    });
    assert_eq!(state, "CANCELLED");
    assert_eq!(reason, "ClientStopped");
    assert_eq!(unsafe { libc::kill(client.id() as i32, libc::SIGCONT) }, 0);
    writer.write_all(b"G").unwrap();
    assert!(!client.wait().unwrap().success());
    drop(reader);
    drop(writer);
    let mut stderr = String::new();
    client
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(stderr.contains("stopped while starting"), "{stderr}");
    std::fs::write(&release, b"done\n").unwrap();
    runtime.wait_for_job_state(allocation_id, "COMPLETED");
    let _ = allocation.wait();
}
