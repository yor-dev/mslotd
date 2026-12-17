mod helpers;

use std::fs;
use std::os::unix::net::UnixListener;
use std::process::{Command, Stdio};
use std::thread;
use std::time::Instant;

use helpers::admin::Admin;

fn running_job(admin: &Admin, command: &str) -> i64 {
    let job = admin
        .stdout(&["sbatch", "-t", "60", "--parsable", "--wrap", command])
        .trim()
        .parse()
        .unwrap();
    admin.wait_for_job_state(job, "RUNNING");
    job
}

#[test]
fn uninstall_without_a_terminal_requires_yes_and_keeps_everything() {
    let admin = Admin::new();
    admin.start_service();
    let job = running_job(&admin, "sleep 1000");
    let binary = fs::read(admin.binary()).unwrap();
    let definition = fs::read(admin.definition()).unwrap();

    let output = admin
        .command(&["uninstall"])
        .stdin(Stdio::null())
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--yes"), "{stderr}");
    assert_eq!(admin.job_state(job), "RUNNING");
    assert_eq!(fs::read(admin.binary()).unwrap(), binary);
    assert_eq!(fs::read(admin.definition()).unwrap(), definition);
}

#[test]
fn uninstall_yes_cancels_jobs_removes_the_service_and_the_binary() {
    let admin = Admin::new();
    admin.start_service();
    let job = running_job(&admin, "echo $$ > \"$HOME/job.pid\"; sleep 1000");
    admin.wait_for_file("job.pid");
    let worker: i32 = fs::read_to_string(admin.home.join("job.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let config = fs::read(admin.config()).unwrap();

    let output = admin.checked(&["uninstall", "--yes"]);

    assert!(
        String::from_utf8_lossy(&output.stdout).contains(&job.to_string()),
        "{output:?}"
    );
    assert!(!admin.service_registered());
    assert!(!admin.binary().exists());
    assert_eq!(admin.job_state(job), "CANCELLED");
    assert!(unsafe { nix::libc::kill(worker, 0) } < 0);
    assert_eq!(fs::read(admin.config()).unwrap(), config);
    assert!(admin.runtime.exists());
    let log = admin.service_log();
    assert!(
        log.contains(&format!(
            "uninstall --root {} mslotd",
            admin.install_root.display()
        )),
        "{log}"
    );
}

#[test]
fn uninstall_without_unfinished_jobs_does_not_ask() {
    let admin = Admin::new();
    admin.start_service();

    let output = admin
        .command(&["uninstall"])
        .stdin(Stdio::null())
        .output()
        .unwrap();

    assert!(output.status.success(), "{output:?}");
    assert!(!admin.service_registered());
    assert!(!admin.binary().exists());
}

#[test]
fn uninstall_deadline_failure_keeps_the_registration_the_binary_and_the_jobs() {
    let admin = Admin::new();
    admin.start_service();
    assert!(
        Command::new("mkfifo")
            .arg(admin.runtime.join("gate"))
            .status()
            .unwrap()
            .success()
    );
    let job = admin
        .stdout(&[
            "sbatch",
            "-t1",
            "--parsable",
            "-D",
            admin.runtime.to_str().unwrap(),
            "--wrap",
            "echo $PPID > worker; read x < gate",
        ])
        .trim()
        .parse::<i64>()
        .unwrap();
    admin.wait_for_path(admin.runtime.join("worker"));
    let worker: i32 = fs::read_to_string(admin.runtime.join("worker"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(unsafe { nix::libc::kill(worker, nix::libc::SIGSTOP) }, 0);
    struct Resume(i32);
    impl Drop for Resume {
        fn drop(&mut self) {
            unsafe {
                nix::libc::kill(self.0, nix::libc::SIGCONT);
            }
        }
    }
    let resume = Resume(worker);
    let started = Instant::now();
    let output = admin
        .command(&["uninstall", "--yes"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    drop(resume);
    let elapsed = started.elapsed();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("remaining jobs") && stderr.contains(&job.to_string()),
        "{stderr}"
    );
    assert!(
        elapsed.as_secs() >= 28 && elapsed.as_secs() <= 45,
        "{elapsed:?}"
    );
    assert!(admin.service_registered());
    assert!(admin.binary().exists());
    assert!(admin.config().exists());
    admin.wait_for_job_state(job, "CANCELLED");
    admin.checked(&["uninstall", "--yes"]);
    assert!(!admin.service_registered());
    assert!(!admin.binary().exists());
}

#[test]
fn uninstall_recovers_with_a_temporary_daemon_when_the_daemon_is_gone() {
    let admin = Admin::new();
    admin.start_service();
    let job = running_job(&admin, "echo $$ > \"$HOME/job.pid\"; sleep 1000");
    admin.wait_for_file("job.pid");
    let worker: i32 = fs::read_to_string(admin.home.join("job.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let pid: i32 = fs::read_to_string(admin.home.join("service.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    unsafe {
        nix::libc::kill(pid, nix::libc::SIGKILL);
    }
    let deadline = Instant::now() + helpers::HANG_TIMEOUT;
    while unsafe { nix::libc::kill(pid, 0) } == 0 {
        assert!(Instant::now() < deadline, "daemon {pid} did not stop");
        thread::sleep(std::time::Duration::from_millis(50));
    }

    let output = admin.checked(&["uninstall", "--yes"]);

    assert!(
        String::from_utf8_lossy(&output.stderr).contains("temporary daemon"),
        "{output:?}"
    );
    admin.wait_for_job_state(job, "CANCELLED");
    assert!(unsafe { nix::libc::kill(worker, 0) } < 0);
    assert!(!admin.service_registered());
    assert!(!admin.binary().exists());
}

#[test]
fn uninstall_refuses_a_service_registered_to_another_binary() {
    let admin = Admin::new();
    admin.start_service();
    let job = running_job(&admin, "echo $$ > \"$HOME/job.pid\"; sleep 1000");
    admin.wait_for_file("job.pid");
    let worker: i32 = fs::read_to_string(admin.home.join("job.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let binary = fs::read(admin.binary()).unwrap();
    admin.set_service_program("/tmp/other-mslotd");
    admin.clear_service_log();

    let output = admin.run(&["uninstall", "--yes"]);

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("/tmp/other-mslotd"), "{stderr}");
    assert!(
        stderr.contains(admin.binary().to_str().unwrap()),
        "{stderr}"
    );
    assert_eq!(admin.job_state(job), "RUNNING");
    assert_eq!(fs::read(admin.binary()).unwrap(), binary);
    assert!(admin.service_loaded());
    assert!(unsafe { nix::libc::kill(worker, 0) } >= 0);
    let log = admin.service_log();
    assert!(!log.contains("bootout"), "{log}");
    assert!(!log.contains("--user stop"), "{log}");
}

#[test]
fn uninstall_refuses_a_manual_daemon_without_a_registration() {
    let mut admin = Admin::new();
    admin.start_manual_daemon();
    let job = running_job(&admin, "echo $$ > \"$HOME/job.pid\"; sleep 1000");
    let worker: i32 = {
        admin.wait_for_file("job.pid");
        fs::read_to_string(admin.home.join("job.pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    };

    let output = admin.run(&["uninstall", "--yes"]);

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("without a service registration"),
        "{stderr}"
    );
    assert!(stderr.contains("stop it first"), "{stderr}");
    assert_eq!(admin.job_state(job), "RUNNING");
    assert!(admin.binary().exists());
    assert!(unsafe { nix::libc::kill(worker, 0) } >= 0);
}

#[test]
fn uninstall_refuses_a_manual_daemon_with_a_stale_registration_file() {
    let mut admin = Admin::new();
    admin.start_service();
    let pid = admin.service_pid().unwrap();
    unsafe {
        nix::libc::kill(pid, nix::libc::SIGKILL);
    }
    fs::remove_file(admin.home.join("service_loaded")).unwrap();
    fs::remove_file(admin.home.join("service.pid")).unwrap();
    admin.start_manual_daemon();

    let output = admin.run(&["uninstall", "--yes"]);

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("without a service registration"),
        "{stderr}"
    );
    assert!(admin.definition().exists());
    assert!(admin.binary().exists());
}

#[test]
fn uninstall_purge_removes_history_and_the_configuration_file() {
    let admin = Admin::new();
    admin.start_service();

    admin.checked(&["uninstall", "--yes", "--purge"]);

    assert!(!admin.service_registered());
    assert!(!admin.binary().exists());
    assert!(!admin.runtime.exists());
    assert!(!admin.config().exists());
}

#[test]
fn uninstall_list_failure_keeps_everything_and_reports_the_state_path() {
    let admin = Admin::new();
    admin.start_service();
    let pid: i32 = fs::read_to_string(admin.home.join("service.pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    unsafe {
        nix::libc::kill(pid, nix::libc::SIGKILL);
    }
    let socket = admin.runtime.join("run/mslotd.sock");
    let _ = fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket).unwrap();
    let server = thread::spawn(move || {
        use std::io::{Read, Write};
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request);
        let _ = stream.write_all(b"not-json\n");
    });

    let output = admin
        .command(&["uninstall", "--yes"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    server.join().unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("saved state"), "{stderr}");
    assert!(
        stderr.contains(admin.runtime.join("lib/state.db").to_str().unwrap()),
        "{stderr}"
    );
    assert!(admin.service_registered());
    assert!(admin.binary().exists());
    let _ = fs::remove_file(&socket);
}

#[test]
fn uninstall_requires_an_installed_binary_layout() {
    let admin = Admin::new();
    let output = Command::new(env!("CARGO_BIN_EXE_mslotd"))
        .arg("uninstall")
        .arg("--yes")
        .env("HOME", &admin.home)
        .env(
            "PATH",
            format!("{}:/usr/bin:/bin", admin.home.join("fakebin").display()),
        )
        .env_remove("MSLOTD_ROOT")
        .env_remove("MSLOTD_CONFIG")
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("<root>/bin/mslotd"), "{stderr}");
    assert!(admin.binary().exists());
}

#[test]
fn uninstall_removes_the_binary_without_cargo() {
    let admin = Admin::new();
    admin.start_service();
    let no_cargo = admin.home.join("no-cargo");
    fs::create_dir(&no_cargo).unwrap();
    for name in ["launchctl", "systemctl", "loginctl"] {
        fs::copy(admin.home.join("fakebin").join(name), no_cargo.join(name)).unwrap();
    }

    let output = admin
        .command(&["uninstall", "--yes"])
        .env("PATH", format!("{}:/usr/bin:/bin", no_cargo.display()))
        .stdin(Stdio::null())
        .output()
        .unwrap();

    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("could not run cargo"),
        "{output:?}"
    );
    assert!(!admin.binary().exists());
    assert!(!admin.service_registered());
}
