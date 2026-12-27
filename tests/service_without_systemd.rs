#![cfg(target_os = "linux")]

mod helpers;

use std::fs;
use std::time::{Duration, Instant};

use helpers::admin::Admin;

fn admin() -> Admin {
    let admin = Admin::new();
    fs::write(
        admin.home.join("fakebin/systemctl"),
        "#!/bin/sh\necho offline\nexit 1\n",
    )
    .unwrap();
    admin
}

fn start(admin: &Admin) -> i32 {
    admin.start_service();
    track(admin)
}

// Admin stops the process recorded in service.pid when a test ends.
fn track(admin: &Admin) -> i32 {
    let pid = fs::read_to_string(admin.runtime.join("run/supervisor.lock")).unwrap();
    fs::write(admin.home.join("service.pid"), &pid).unwrap();
    pid.parse().unwrap()
}

fn daemon_of(supervisor: i32) -> Option<i32> {
    fs::read_to_string(format!("/proc/{supervisor}/task/{supervisor}/children"))
        .ok()?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn wait_until(what: &str, check: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !check() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn submit(admin: &Admin, command: &str) -> i64 {
    let wrap = format!("--wrap={command}");
    admin
        .stdout(&["sbatch", "-t9", "--parsable", &wrap])
        .trim()
        .parse()
        .unwrap()
}

#[test]
fn a_killed_daemon_is_restarted_and_jobs_survive_stop_and_start() {
    let admin = admin();
    let supervisor = start(&admin);
    let gate = admin.home.join("gate");
    let job = submit(
        &admin,
        &format!("while [ ! -e {} ]; do sleep 0.1; done", gate.display()),
    );
    admin.wait_for_job_state(job, "RUNNING");

    let first = daemon_of(supervisor).unwrap();
    unsafe { nix::libc::kill(first, nix::libc::SIGKILL) };
    wait_until("a new daemon", || {
        daemon_of(supervisor).is_some_and(|pid| pid != first)
    });
    admin.wait_for_daemon();
    let done = submit(&admin, "true");
    admin.wait_for_job_state(done, "COMPLETED");

    let daemon = daemon_of(supervisor).unwrap();
    assert!(admin.stdout(&["service", "stop"]).contains("stopped"));
    assert!(!admin.run(&["sinfo"]).status.success());
    assert_ne!(unsafe { nix::libc::kill(daemon, 0) }, 0);
    assert!(
        admin
            .stdout(&["service", "stop"])
            .contains("not registered")
    );
    assert_eq!(admin.job_state(job), "RUNNING");

    let again = start(&admin);
    start(&admin);
    wait_until("the replaced supervisor to exit", || {
        daemon_of(again).is_none()
    });
    fs::write(gate, "").unwrap();
    admin.wait_for_job_state(job, "COMPLETED");
}

#[test]
fn config_changes_restart_the_supervised_daemon() {
    let admin = admin();
    start(&admin);
    admin.checked(&["config", "set", "MSLOTD_CPU_COUNT=3"]);
    track(&admin);
    assert_eq!(
        admin.stdout(&["sinfo", "-h", "-o", "%c"]).trim(),
        "3",
        "the new daemon must use the saved value"
    );
}

#[test]
fn stop_works_when_start_inherited_an_ignored_sigterm() {
    use std::os::unix::process::CommandExt;
    let admin = admin();
    let mut command = admin.command(&["service", "start"]);
    unsafe {
        command.pre_exec(|| {
            nix::libc::signal(nix::libc::SIGTERM, nix::libc::SIG_IGN);
            Ok(())
        });
    }
    assert!(command.output().unwrap().status.success());
    track(&admin);
    admin.wait_for_daemon();
    admin.checked(&["service", "stop"]);
}

#[test]
fn update_replaces_the_supervised_binary() {
    let admin = admin();
    let old = start(&admin);
    admin.checked(&["update"]);
    assert_ne!(track(&admin), old);
    admin.wait_for_file("new-binary-started");
}

#[test]
fn uninstall_stops_the_supervised_daemon() {
    let admin = admin();
    let supervisor = start(&admin);
    let job = submit(&admin, "sleep 600");
    admin.wait_for_job_state(job, "RUNNING");
    admin.checked(&["uninstall", "--yes"]);
    assert_eq!(admin.job_state(job), "CANCELLED");
    assert!(daemon_of(supervisor).is_none());
    assert!(!admin.binary().exists());
    assert!(!admin.service_registered());
}

#[test]
fn a_manual_daemon_is_left_alone() {
    let mut admin = admin();
    admin.start_manual_daemon();
    let refused = admin.run(&["service", "start"]);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("stop it first"));
    for args in [
        ["config", "set", "MSLOTD_NODE_NAME=pod"],
        ["config", "unset", "MSLOTD_NODE_NAME"],
    ] {
        let saved = admin.stdout(&args);
        assert!(saved.contains("restart `mslotd daemon`"), "{saved}");
        let config = fs::read_to_string(admin.config()).unwrap();
        assert_eq!(config.contains("MSLOTD_NODE_NAME=pod"), args[1] == "set");
    }
    admin.checked(&["sinfo"]);
}
