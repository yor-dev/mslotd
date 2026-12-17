mod helpers;

use std::fs;
use std::process::Command;

use helpers::admin::Admin;

#[test]
fn update_build_failure_keeps_the_binary_and_the_service() {
    let admin = Admin::new();
    admin.start_service();
    let definition = fs::read(admin.definition()).unwrap();
    let binary = fs::read(admin.binary()).unwrap();

    fs::write(admin.home.join("fail_cargo"), "").unwrap();
    let output = admin.run(&["update"]);

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("error: could not compile mslotd as a dependency"),
        "{stderr}"
    );
    assert!(stderr.contains("unchanged"), "{stderr}");
    assert_eq!(fs::read(admin.binary()).unwrap(), binary);
    assert_eq!(fs::read(admin.definition()).unwrap(), definition);
    assert!(admin.service_registered());
    assert!(admin.run(&["sinfo"]).status.success());
}

#[test]
fn update_builds_before_stopping_and_restarts_the_service() {
    let admin = Admin::new();
    admin.start_service();
    admin.clear_service_log();

    let output = admin.checked(&["update"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("rev=fake1234"), "{stderr}");

    let log = admin.service_log();
    assert!(
        log.contains(&format!(
            "install --git https://github.com/yor-dev/mslotd --locked --force --root {}",
            admin.install_root.display()
        )),
        "{log}"
    );
    let stopped = log
        .lines()
        .position(|line| {
            line.contains(if cfg!(target_os = "macos") {
                "bootout"
            } else {
                "--user stop mslotd.service"
            })
        })
        .unwrap_or_else(|| panic!("service was not stopped: {log}"));
    let started = log
        .lines()
        .position(|line| {
            line.contains(if cfg!(target_os = "macos") {
                "bootstrap"
            } else {
                "enable --now mslotd.service"
            })
        })
        .unwrap_or_else(|| panic!("service was not started: {log}"));
    assert!(stopped < started, "service restart order:\n{log}");

    assert_eq!(
        fs::read_to_string(admin.binary()).unwrap(),
        fs::read_to_string(admin.home.join("new-binary")).unwrap()
    );
    assert!(admin.service_registered());
    admin.wait_for_file("new-binary-started");
}

#[test]
fn update_refuses_a_manual_daemon_without_a_registration() {
    let mut admin = Admin::new();
    admin.start_manual_daemon();
    let binary = fs::read(admin.binary()).unwrap();

    let output = admin.run(&["update"]);

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("without a service registration"),
        "{stderr}"
    );
    assert_eq!(fs::read(admin.binary()).unwrap(), binary);
    assert!(!admin.service_registered());
    assert!(!admin.service_log().contains("install --git"));
    assert!(admin.run(&["sinfo"]).status.success());
}

#[test]
fn update_replaces_the_binary_when_nothing_is_running() {
    let admin = Admin::new();

    let output = admin.checked(&["update"]);

    assert!(String::from_utf8_lossy(&output.stdout).contains("Start it with"));
    assert_eq!(
        fs::read_to_string(admin.binary()).unwrap(),
        fs::read_to_string(admin.home.join("new-binary")).unwrap()
    );
    assert!(!admin.service_registered());
    let log = admin.service_log();
    assert!(!log.contains("bootstrap"), "{log}");
    assert!(!log.contains("enable --now"), "{log}");
}

#[test]
fn update_refuses_a_service_registered_to_another_binary() {
    let admin = Admin::new();
    admin.start_service();
    let binary = fs::read(admin.binary()).unwrap();
    let definition = fs::read(admin.definition()).unwrap();
    admin.set_service_program("/tmp/other-mslotd");
    admin.clear_service_log();

    let output = admin.run(&["update"]);

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("/tmp/other-mslotd"), "{stderr}");
    assert!(
        stderr.contains(admin.binary().to_str().unwrap()),
        "{stderr}"
    );
    assert_eq!(fs::read(admin.binary()).unwrap(), binary);
    assert_eq!(fs::read(admin.definition()).unwrap(), definition);
    assert!(admin.service_loaded());
    let log = admin.service_log();
    assert!(!log.contains("install --git"), "{log}");
    assert!(!log.contains("bootout"), "{log}");
    assert!(!log.contains("--user stop"), "{log}");
    assert!(!log.contains("enable --now"), "{log}");
}

#[cfg(target_os = "macos")]
#[test]
fn update_waits_for_launchd_to_release_the_label() {
    let admin = Admin::new();
    admin.start_service();
    fs::write(admin.home.join("linger"), "1").unwrap();

    admin.checked(&["update"]);

    admin.wait_for_file("new-binary-started");
}

#[test]
fn update_rejects_runtime_environment_overrides() {
    let admin = Admin::new();
    let binary = fs::read(admin.binary()).unwrap();

    let output = admin
        .command(&["update"])
        .env("MSLOTD_ROOT", "/tmp/other-root")
        .output()
        .unwrap();

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unset MSLOTD_ROOT MSLOTD_CONFIG"));
    assert_eq!(fs::read(admin.binary()).unwrap(), binary);
}

#[test]
fn update_refuses_a_binary_outside_the_install_root_layout() {
    let admin = Admin::new();
    let binary = fs::read(admin.binary()).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_mslotd"))
        .arg("update")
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
    assert_eq!(fs::read(admin.binary()).unwrap(), binary);
    assert!(!admin.service_registered());
    let log = admin.service_log();
    assert!(!log.contains("install --git"), "{log}");
}
