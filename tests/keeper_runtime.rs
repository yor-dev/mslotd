mod helpers;

use helpers::TestRuntime;
use nix::libc;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::Stdio;
use std::time::Duration;

#[test]
fn real_client_and_daemon_death_at_every_keeper_boundary() {
    actor_death_at_boundaries("srun");
}

#[test]
fn real_salloc_client_and_daemon_death_at_every_keeper_boundary() {
    actor_death_at_boundaries("salloc");
}

fn actor_death_at_boundaries(program: &str) {
    let cuts = [
        "ticket_locked",
        "submitted",
        "ready",
        "started",
        "locked",
        "forked",
        "synced:1",
        "renamed:1",
        "registered",
        "go",
        "released",
        "exited",
        "empty",
        "reaped",
        "synced:2",
        "renamed:2",
    ];
    for victim in ["client", "daemon", "keeper"] {
        for cut in cuts {
            if victim == "keeper" && matches!(cut, "ticket_locked" | "submitted") {
                continue;
            }
            let mut runtime = TestRuntime::new();
            let (observer, hook) = UnixStream::pair().unwrap();
            observer
                .set_read_timeout(Some(Duration::from_secs(180)))
                .unwrap();
            let mut command = runtime.command();
            command
                .args([
                    program,
                    "-t",
                    "1",
                    "/bin/sh",
                    "-c",
                    "printf ran > executed; exit 23",
                ])
                .env("MSLOTD_KEEPER_TEST_FD", hook.as_raw_fd().to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(fs::File::create(runtime.root_dir().join("client.stderr")).unwrap());
            let fd = hook.as_raw_fd();
            unsafe {
                command.pre_exec(move || {
                    if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let mut client = command.spawn().unwrap();
            drop(hook);
            let mut observer = BufReader::new(observer);
            let mut counts = std::collections::HashMap::new();
            let mut reached = false;
            loop {
                let mut phase = String::new();
                let count = match observer.read_line(&mut phase) {
                    Ok(count) => count,
                    Err(error)
                        if reached
                            && matches!(victim, "client" | "keeper")
                            && error.kind() == std::io::ErrorKind::ConnectionReset =>
                    {
                        0
                    }
                    Err(error) => panic!(
                        "{program} {victim} {cut}: {error}; {}",
                        fs::read_to_string(runtime.root_dir().join("client.stderr"))
                            .unwrap_or_default()
                    ),
                };
                if count == 0 {
                    break;
                }
                let phase = phase.trim();
                let count = counts.entry(phase.to_string()).or_insert(0);
                *count += 1;
                let name = if matches!(phase, "synced" | "renamed") {
                    format!("{phase}:{count}")
                } else {
                    phase.to_string()
                };
                if name == cut {
                    if cut == "locked" {
                        for state in ["CF", "CONFIGURING"] {
                            assert_eq!(
                                runtime.run_checked(&[
                                    "squeue",
                                    "--noheader",
                                    "-t",
                                    state,
                                    "-o",
                                    "%t"
                                ]),
                                "CF"
                            );
                            assert!(
                                runtime
                                    .run_checked(&[
                                        "sacct",
                                        "-X",
                                        "-Pn",
                                        "-j",
                                        "1",
                                        "-s",
                                        state,
                                        "-o",
                                        "JobID,State"
                                    ])
                                    .is_empty()
                            );
                        }
                        assert_eq!(
                            runtime.run_checked(&[
                                "sacct",
                                "-X",
                                "-Pn",
                                "-j",
                                "1",
                                "-s",
                                "RUNNING",
                                "-o",
                                "JobID,State"
                            ]),
                            "1|RUNNING"
                        );
                        assert!(
                            runtime
                                .run_checked(&["squeue", "--noheader", "-t", "CG"])
                                .is_empty()
                        );
                    }
                    if victim == "client" {
                        client.kill().unwrap();
                        client.wait().unwrap();
                    } else if victim == "daemon" {
                        runtime.restart_daemon();
                    } else {
                        let output = std::process::Command::new("ps")
                            .args(["-axo", "pid=,ppid=,command="])
                            .output()
                            .unwrap();
                        assert!(output.status.success());
                        let keeper = String::from_utf8(output.stdout)
                            .unwrap()
                            .lines()
                            .find_map(|line| {
                                let fields = line.split_whitespace().collect::<Vec<_>>();
                                (fields.len() >= 4
                                    && fields[1] == client.id().to_string()
                                    && fields[3] == "__attached")
                                    .then(|| fields[0].parse::<i32>().unwrap())
                            })
                            .expect("keeper child at cut");
                        assert_eq!(unsafe { libc::kill(keeper, libc::SIGKILL) }, 0);
                    }
                    reached = true;
                }
                if let Err(error) = observer.get_mut().write_all(b"A") {
                    // A cgroup system collects the keeper once its result is
                    // durable: a daemon restarted at the "renamed:2" cut (the
                    // result rename) accepts the finished attempt and kills
                    // the keeper while it still waits for this ack, and the
                    // client then reads result.json and exits. The outcomes
                    // below still assert the exit code and the committed row.
                    assert!(
                        reached && (matches!(victim, "client" | "keeper") || cut == "renamed:2"),
                        "{victim} {cut}: {error}"
                    );
                    break;
                }
            }
            assert!(reached, "{victim} {cut}");
            let status = client.wait().unwrap();
            if victim == "daemon"
                || (victim == "keeper"
                    && (["empty", "reaped", "synced:2", "renamed:2"].contains(&cut)
                        || (cfg!(target_os = "linux") && ["released", "exited"].contains(&cut))))
            {
                assert_eq!(
                    status.code(),
                    Some(23),
                    "{cut}: {}",
                    fs::read_to_string(runtime.root_dir().join("client.stderr"))
                        .unwrap_or_default()
                );
            }
            let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
            if victim == "client" && cut == "ticket_locked" {
                let count: i64 = conn
                    .query_row("SELECT count(*) FROM jobs", [], |r| r.get(0))
                    .unwrap();
                assert_eq!(count, 0);
                assert!(!runtime.root_dir().join("executed").exists());
                continue;
            }
            let id: i64 = conn
                .query_row("SELECT id FROM jobs WHERE parent_job_id IS NULL", [], |r| {
                    r.get(0)
                })
                .unwrap();
            runtime.wait_for_job_state_in(id, &["FAILED", "CANCELLED"]);
            let (pgid, code): (Option<i32>, Option<i32>) = conn
                .query_row("SELECT pgid,exit_code FROM jobs WHERE id=?1", [id], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .unwrap();
            if victim == "daemon"
                || (victim == "keeper"
                    && (["empty", "reaped", "synced:2", "renamed:2"].contains(&cut)
                        || (cfg!(target_os = "linux") && ["released", "exited"].contains(&cut))))
            {
                assert_eq!(code, Some(23), "{cut}");
            }
            if let Some(pgid) = pgid {
                let output = std::process::Command::new("ps")
                    .args(["-axo", "pgid=,stat="])
                    .output()
                    .unwrap();
                assert!(output.status.success());
                assert!(
                    !String::from_utf8(output.stdout)
                        .unwrap()
                        .lines()
                        .any(|row| {
                            let v: Vec<_> = row.split_whitespace().collect();
                            v.len() == 2 && v[0] == pgid.to_string() && !v[1].starts_with('Z')
                        }),
                    "{victim} {cut}"
                );
            }
            if victim == "client"
                && [
                    "started",
                    "locked",
                    "forked",
                    "synced:1",
                    "renamed:1",
                    "registered",
                ]
                .contains(&cut)
            {
                assert!(!runtime.root_dir().join("executed").exists(), "{cut}");
            }
        }
    }
}

#[test]
fn rank_zero_input_and_output_bytes_survive_label_and_multiple_ranks() {
    let runtime = TestRuntime::new();
    let payload = b"hi\nlast line without newline";
    for label in [false, true] {
        for ranks in [1, 2] {
            let mut command = runtime.command();
            command.args(["srun", "-t", "1", "--input=0", "-n", &ranks.to_string()]);
            if label {
                command.arg("--label");
            }
            let mut child = command
                .arg("cat")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            child.stdin.take().unwrap().write_all(payload).unwrap();
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                output.stdout,
                if label {
                    b"0: hi\n0: last line without newline".to_vec()
                } else {
                    payload.to_vec()
                }
            );
        }
    }
    for signal in ["INT", "TERM", "HUP"] {
        let pidfile = runtime.root_dir().join(format!("ready-{signal}"));
        let script = format!("printf '%s' $$ > {}; exec cat", pidfile.display());
        let mut client = runtime
            .command()
            .args(["srun", "-t", "1", "sh", "-c", &script])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        runtime.wait_for_condition(|| fs::read_to_string(&pidfile).is_ok_and(|s| !s.is_empty()));
        let sig = match signal {
            "INT" => libc::SIGINT,
            "TERM" => libc::SIGTERM,
            _ => libc::SIGHUP,
        };
        let input = client.stdin.take().unwrap();
        unsafe {
            libc::kill(client.id() as i32, sig);
        }
        assert!(!client.wait().unwrap().success());
        drop(input);
    }
}

#[test]
fn batch_parent_end_drains_step_with_and_without_daemon() {
    use std::os::unix::fs::OpenOptionsExt;
    for daemon_down in [false, true] {
        let mut runtime = TestRuntime::new();
        let path = runtime.root_dir().join("parent-gate");
        let name = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        let step_path = runtime.root_dir().join("step-gate");
        let step_name = std::ffi::CString::new(step_path.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(step_name.as_ptr(), 0o600) }, 0);
        let _step_gate = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(step_path)
            .unwrap();
        let mut gate = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
            .unwrap();
        let script = format!(
            "{} srun sh -c 'printf ready > step-ready; while :; do read value; done' < step-gate & read value < parent-gate; exit 0",
            env!("CARGO_BIN_EXE_mslotd")
        );
        let id = runtime.submit_batch(&["sbatch", "-t", "1", "--parsable", "--wrap", &script]);
        runtime.wait_for_condition(|| {
            fs::read_to_string(runtime.root_dir().join("step-ready")).is_ok_and(|s| s == "ready")
        });
        if daemon_down {
            runtime.stop_daemon();
        }
        gate.write_all(b"done\n").unwrap();
        if daemon_down {
            runtime.wait_for_exit_status();
            runtime.restart_daemon();
        }
        runtime.wait_for_job_state(id, "COMPLETED");
        assert!(
            runtime
                .sacct_lines("JobID,State")
                .iter()
                .any(|s| s == &format!("{id}.0|CANCELLED"))
        );
    }
}

#[test]
fn killed_keeper_releases_resources_only_after_group_is_empty() {
    let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    let mut client = runtime
        .command()
        .args([
            "srun",
            "-t",
            "1",
            "sh",
            "-c",
            "printf ready > running; exec cat",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let input = client.stdin.take().unwrap();
    runtime.wait_for_condition(|| {
        fs::read_to_string(runtime.root_dir().join("running")).is_ok_and(|s| s == "ready")
    });
    let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
    let (id, group): (i64, i32) = conn
        .query_row(
            "SELECT id,pgid FROM jobs WHERE parent_job_id IS NULL",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let output = std::process::Command::new("ps")
        .args(["-p", &group.to_string(), "-o", "ppid="])
        .output()
        .unwrap();
    assert!(output.status.success());
    let keeper: i32 = String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(unsafe { libc::kill(keeper, libc::SIGKILL) }, 0);
    assert!(!client.wait().unwrap().success());
    drop(input);
    runtime.wait_for_job_state(id, "FAILED");
    let (reason, code, signal): (String, Option<i32>, Option<i32>) = conn
        .query_row(
            "SELECT state_reason,exit_code,term_signal FROM jobs WHERE id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    // Another daemon's live anchor can be reported as a doubt; one daemon per user
    // is the supported setup, so both reasons are valid here.
    assert!(reason == "KeeperLost" || reason == "KeeperLostOrphansUnconfirmed");
    assert_eq!((code, signal), (None, None));
    runtime.assert_job_details_contains(id, &["ExitCode=Unknown"]);
    let ps = std::process::Command::new("ps")
        .args(["-axo", "pgid=,stat="])
        .output()
        .unwrap();
    assert!(ps.status.success());
    assert!(!String::from_utf8(ps.stdout).unwrap().lines().any(|row| {
        let v: Vec<_> = row.split_whitespace().collect();
        v.len() == 2 && v[0] == group.to_string() && !v[1].starts_with('Z')
    }));
    for action in ["hold", "release"] {
        assert!(
            !runtime
                .run_output(&["scontrol", action, "job", &id.to_string()])
                .status
                .success()
        );
    }
    let next = runtime.submit_batch(&["sbatch", "-t", "1", "--parsable", "--wrap", "true"]);
    runtime.wait_for_job_state(next, "COMPLETED");
}

#[test]
fn pipeline_sigpipe_and_multirank_output_are_complete() {
    let runtime = TestRuntime::new();
    let mut producer = runtime
        .command()
        .args(["srun", "-t", "1", "yes"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let head = std::process::Command::new("head")
        .arg("-1")
        .stdin(Stdio::from(producer.stdout.take().unwrap()))
        .output()
        .unwrap();
    assert!(head.status.success());
    assert_eq!(head.stdout, b"y\n");
    runtime.wait_for_condition(|| producer.try_wait().unwrap().is_some());
    assert!(!producer.wait().unwrap().success());
    for label in [false, true] {
        let mut command = runtime.command();
        command.args(["srun", "-t", "1", "-n", "2"]);
        if label {
            command.arg("--label");
        }
        let output = command.args(["sh", "-c", "i=0; while [ $i -lt 1000 ]; do printf '%s:%04d:abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz\\n' \"$SLURM_PROCID\" \"$i\"; i=$((i+1)); done"]).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut actual = output
            .stdout
            .split_inclusive(|b| *b == b'\n')
            .map(|l| l.to_vec())
            .collect::<Vec<_>>();
        let mut expected = Vec::new();
        for rank in 0..2 {
            for i in 0..1000 {
                expected.push(
                    format!(
                        "{}{rank}:{i:04}:abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz\n",
                        if label {
                            format!("{rank}: ")
                        } else {
                            String::new()
                        }
                    )
                    .into_bytes(),
                );
            }
        }
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected);
    }
}

#[test]
fn utf8_arguments_and_shared_output_file_are_preserved() {
    let runtime = TestRuntime::new();
    let output = runtime.run_output(&["srun", "-t", "1", "printf", "%s", "日本語の引数"]);
    assert!(output.status.success());
    assert_eq!(output.stdout, "日本語の引数".as_bytes());
    let output = runtime
        .command()
        .env("PATH", "/nonexistent")
        .args(["srun", "-t", "1", "/usr/bin/true"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    for label in [false, true] {
        let mut command = runtime.command();
        command.args(["srun", "-t", "1", "-o", "combined", "-e", "./combined"]);
        if label {
            command.arg("--label");
        }
        let output = command
            .args(["sh", "-c", "printf 'out\\n'; printf 'err\\n' >&2"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let bytes = fs::read(runtime.root_dir().join("combined")).unwrap();
        let mut lines = bytes
            .split_inclusive(|b| *b == b'\n')
            .map(|l| l.to_vec())
            .collect::<Vec<_>>();
        lines.sort();
        assert_eq!(
            lines,
            if label {
                vec![b"0: err\n".to_vec(), b"0: out\n".to_vec()]
            } else {
                vec![b"err\n".to_vec(), b"out\n".to_vec()]
            }
        );
    }
}

#[test]
fn real_batch_daemon_death_at_every_keeper_boundary() {
    for cut in [
        "spawned",
        "started",
        "locked",
        "forked",
        "synced:1",
        "renamed:1",
        "registered",
        "go",
        "released",
        "exited",
        "empty",
        "reaped",
        "synced:2",
        "renamed:2",
    ] {
        let (observer, hook) = UnixStream::pair().unwrap();
        observer
            .set_read_timeout(Some(Duration::from_secs(180)))
            .unwrap();
        let descriptor = hook.as_raw_fd().to_string();
        let mut runtime = TestRuntime::with_env(&[("MSLOTD_KEEPER_TEST_FD", &descriptor)]);
        let submit = runtime
            .command()
            .args(["sbatch", "-t", "1", "--parsable", "--wrap", "exit 23"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let id = 1;

        let mut observer = BufReader::new(observer);
        let mut counts = std::collections::HashMap::new();
        let mut reached = false;
        loop {
            let mut phase = String::new();
            assert!(observer.read_line(&mut phase).unwrap() > 0);
            let phase = phase.trim();
            let count = counts.entry(phase.to_owned()).or_insert(0);
            *count += 1;
            let name = if matches!(phase, "synced" | "renamed") {
                format!("{phase}:{count}")
            } else {
                phase.to_owned()
            };
            if name == "spawned" {
                let lock = fs::OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(runtime.root_dir().join("lib/jobs/1/attempt-0/keeper.lock"))
                    .unwrap();
                assert_ne!(
                    unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
                    0,
                    "attempt lock is not owned before keeper exec"
                );
            }
            if name == cut {
                runtime.restart_daemon();
                reached = true;
            }
            observer.get_mut().write_all(b"A").unwrap();
            if name == "renamed:2" {
                break;
            }
        }
        assert!(reached, "{cut}");
        let submission = submit.wait_with_output().unwrap();
        if submission.status.success() {
            assert_eq!(String::from_utf8(submission.stdout).unwrap().trim(), "1");
        }
        runtime.wait_for_job_state(id, "FAILED");
        runtime.assert_job_details_contains(id, &["ExitCode=23:0"]);
    }
}

#[test]
fn parent_waits_for_a_step_submitted_before_ready() {
    use std::os::unix::fs::OpenOptionsExt;
    let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "4")]);
    let path = runtime.root_dir().join("parent-gate");
    let name = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let mut gate = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .unwrap();
    let parent = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "-c",
        "4",
        "--parsable",
        "--wrap",
        "printf ready > parent-ready; read value < parent-gate",
    ]);
    runtime.wait_for_condition(|| {
        fs::read_to_string(runtime.root_dir().join("parent-ready")).is_ok_and(|s| s == "ready")
    });
    let (observer, hook) = UnixStream::pair().unwrap();
    observer
        .set_read_timeout(Some(Duration::from_secs(180)))
        .unwrap();
    let fd = hook.as_raw_fd();
    let mut command = runtime.command();
    command
        .env("SLURM_JOB_ID", parent.to_string())
        .env("MSLOTD_KEEPER_TEST_FD", fd.to_string())
        .args(["srun", "sh", "-c", "printf wrong > executed"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    unsafe {
        command.pre_exec(move || {
            if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut client = command.spawn().unwrap();
    drop(hook);
    let mut observer = BufReader::new(observer);
    loop {
        let mut phase = String::new();
        assert!(observer.read_line(&mut phase).unwrap() > 0);
        if phase.trim() == "submitted" {
            break;
        }
        observer.get_mut().write_all(b"A").unwrap();
    }
    gate.write_all(b"G\n").unwrap();
    runtime.wait_for_job_state(parent, "COMPLETED");
    assert!(
        runtime
            .sacct_lines("JobID,State")
            .iter()
            .any(|s| s == &format!("{parent}.0|CANCELLED"))
    );
    observer.get_mut().write_all(b"A").unwrap();
    loop {
        let mut phase = String::new();
        if observer.read_line(&mut phase).unwrap() == 0 {
            break;
        }
        observer.get_mut().write_all(b"A").unwrap();
    }
    assert!(!client.wait().unwrap().success());
    assert!(!runtime.root_dir().join("executed").exists());
    let next = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "-c",
        "4",
        "--parsable",
        "--wrap",
        "true",
    ]);
    runtime.wait_for_job_state(next, "COMPLETED");
}
