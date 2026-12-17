mod helpers;

use helpers::TestRuntime;
use nix::libc;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::Stdio;
use std::time::Duration;

fn fifo(runtime: &TestRuntime, name: &str) -> fs::File {
    let path = runtime.root_dir().join(name);
    let name = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .unwrap()
}

#[test]
fn client_eof_before_registration_releases_capacity_while_tasks_still_wait_at_gate() {
    let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    let (observer, hook) = UnixStream::pair().unwrap();
    observer
        .set_read_timeout(Some(Duration::from_secs(180)))
        .unwrap();
    let fd = hook.as_raw_fd();
    let mut command = runtime.command();
    command
        .args(["srun", "-t", "1", "sh", "-c", "printf wrong > executed"])
        .env("MSLOTD_KEEPER_TEST_FD", fd.to_string())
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
        if phase.trim() == "registered" {
            break;
        }
        observer.get_mut().write_all(b"A").unwrap();
    }
    client.kill().unwrap();
    client.wait().unwrap();
    runtime.wait_for_job_state(1, "CANCELLED");
    let next = runtime.submit_batch(&["sbatch", "-t", "1", "--parsable", "--wrap", "true"]);
    runtime.wait_for_job_state(next, "COMPLETED");
    assert!(!runtime.root_dir().join("executed").exists());
    // Walking the cancelled keeper to the end must not run the task. On a
    // cgroup system the cancelled keeper is already collected, so its end of
    // the socketpair is closed and the acks can fail with BrokenPipe; the
    // released capacity and next-job completion above are the outcomes this
    // test promises the user.
    let _ = observer.get_mut().write_all(b"A");
    loop {
        let mut phase = String::new();
        match observer.read_line(&mut phase) {
            Ok(0) => break,
            Ok(_) => {
                let _ = observer.get_mut().write_all(b"A");
            }
            Err(error) => panic!("cancellation protocol stalled: {error}"),
        }
    }
    assert!(!runtime.root_dir().join("executed").exists());
}

#[test]
fn an_unresumed_owner_is_watched_until_its_lock_is_released() {
    for resume in [false, true] {
        let mut runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
        let mut gate = fifo(&runtime, "blocker");
        let blocker = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "10",
            "--parsable",
            "--wrap",
            "printf ready > blocker-ready; read value < blocker",
        ]);
        runtime.wait_for_condition(|| runtime.root_dir().join("blocker-ready").exists());
        let (observer, hook) = UnixStream::pair().unwrap();
        observer
            .set_read_timeout(Some(Duration::from_secs(180)))
            .unwrap();
        let fd = hook.as_raw_fd();
        let mut command = runtime.command();
        command
            .args(["srun", "-t", "1", "sh", "-c", "printf ready > owner-ran"])
            .env("MSLOTD_KEEPER_TEST_FD", fd.to_string())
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
        let mut owner = command.spawn().unwrap();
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
        assert_eq!(unsafe { libc::kill(owner.id() as i32, libc::SIGSTOP) }, 0);
        let mut status = 0;
        assert_eq!(
            unsafe { libc::waitpid(owner.id() as i32, &mut status, libc::WUNTRACED) },
            owner.id() as i32
        );
        assert!(libc::WIFSTOPPED(status));
        observer.get_mut().write_all(b"A").unwrap();
        runtime.restart_daemon();
        let prefix = runtime
            .root_dir()
            .join("run")
            .to_string_lossy()
            .into_owned();
        let waiting = || {
            let out = std::process::Command::new("ps")
                .args(["-axo", "command="])
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8(out.stdout)
                .unwrap()
                .lines()
                .any(|line| line.contains("__wait-lock") && line.contains(&prefix))
        };
        runtime.wait_for_condition(waiting);
        if resume {
            assert_eq!(unsafe { libc::kill(owner.id() as i32, libc::SIGCONT) }, 0);
            runtime.wait_for_condition(|| !waiting());
        } else {
            owner.kill().unwrap();
            runtime.wait_for_job_state(2, "CANCELLED");
            runtime.wait_for_condition(|| !waiting());
        }
        assert!(!runtime.root_dir().join("owner-ran").exists());
        gate.write_all(b"G\n").unwrap();
        runtime.wait_for_job_state(blocker, "COMPLETED");
        if resume {
            loop {
                let mut phase = String::new();
                if observer.read_line(&mut phase).unwrap() == 0 {
                    break;
                }
                observer.get_mut().write_all(b"A").unwrap();
            }
            assert_eq!(
                fs::read_to_string(runtime.root_dir().join("owner-ran")).unwrap(),
                "ready"
            );
        }
        assert_eq!(owner.wait().unwrap().success(), resume);
    }
}

#[test]
fn client_death_discards_undelivered_label_output_and_releases_capacity() {
    use std::io::Read;
    let runtime = TestRuntime::new();
    let (observer, hook) = UnixStream::pair().unwrap();
    observer
        .set_read_timeout(Some(Duration::from_secs(180)))
        .unwrap();
    let fd = hook.as_raw_fd();
    let (stdout, writer) = UnixStream::pair().unwrap();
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
    let mut command = runtime.command();
    let script = "import os,pathlib; data=b'x'*1048576+b'\\n'; view=memoryview(data)\nwhile view: view=view[os.write(1,view):]\npathlib.Path('accepted').write_text('ready'); os.read(0,1)";
    command
        .args(["srun", "-t", "1", "--label", "python3", "-c", script])
        .env("MSLOTD_KEEPER_TEST_FD", fd.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::from(std::os::fd::OwnedFd::from(writer)))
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
    drop(command);
    drop(hook);
    let mut observer = BufReader::new(observer);
    loop {
        let mut phase = String::new();
        assert!(observer.read_line(&mut phase).unwrap() > 0);
        if phase.trim() == "released" {
            break;
        }
        observer.get_mut().write_all(b"A").unwrap();
    }
    let mut stdout = stdout;
    let reader = std::thread::spawn(move || {
        let mut bytes = vec![0; 1048576 + 4 - 8192];
        stdout.read_exact(&mut bytes).unwrap();
        (stdout, bytes)
    });
    runtime.wait_for_condition(|| {
        fs::read_to_string(runtime.root_dir().join("accepted")).is_ok_and(|s| s == "ready")
    });
    let (mut stdout, bytes) = reader.join().unwrap();
    client.kill().unwrap();
    client.wait().unwrap();
    observer.get_mut().write_all(b"A").unwrap();
    loop {
        let mut phase = String::new();
        if observer.read_line(&mut phase).unwrap() == 0 {
            break;
        }
        assert_ne!(phase.trim(), "output_wait");
        observer.get_mut().write_all(b"A").unwrap();
    }
    runtime.wait_for_job_state(1, "CANCELLED");
    let mut rest = Vec::new();
    stdout.read_to_end(&mut rest).unwrap();
    assert!(bytes.len() + rest.len() < 1048576 + 4);
    assert!(!runtime.scontrol_show_job(1).contains("OutputFailed"));
}

#[test]
fn cancellation_of_a_starting_client_does_not_wait_for_that_client_to_resume() {
    let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    let (observer, hook) = UnixStream::pair().unwrap();
    observer
        .set_read_timeout(Some(Duration::from_secs(180)))
        .unwrap();
    let fd = hook.as_raw_fd();
    let mut command = runtime.command();
    command
        .args(["srun", "-t", "1", "sh", "-c", "printf wrong > executed"])
        .env("MSLOTD_KEEPER_TEST_FD", fd.to_string())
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
    runtime.wait_for_job_state(1, "CONFIGURING");
    runtime.run_checked(&["scancel", "1"]);
    runtime.wait_for_job_state(1, "CANCELLED");
    let next = runtime.submit_batch(&["sbatch", "-t", "1", "--parsable", "--wrap", "true"]);
    runtime.wait_for_job_state(next, "COMPLETED");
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
}
