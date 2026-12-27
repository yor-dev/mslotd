mod helpers;

use std::fs;

use helpers::admin::Admin;

#[test]
fn config_shows_the_file_and_the_values_the_daemon_uses() {
    let admin = Admin::new();
    admin.start_service();

    let stdout = admin.stdout(&["config"]);

    assert!(
        stdout.contains(&format!("configuration file: {}", admin.config().display())),
        "{stdout}"
    );
    assert!(stdout.contains("MSLOTD_CPU_COUNT=4"), "{stdout}");
    assert!(stdout.contains("daemon values:"), "{stdout}");
    assert!(stdout.contains("MSLOTD_MESSAGE_TIMEOUT=10"), "{stdout}");
    assert!(stdout.contains("MSLOTD_CPU_COUNT=4"), "{stdout}");
    assert!(stdout.contains("MSLOTD_MEMORY_MB=4096"), "{stdout}");
    assert!(stdout.contains("MSLOTD_NODE_NAME="), "{stdout}");
    assert!(stdout.contains("MSLOTD_CPU_PARTITIONS=cpu"), "{stdout}");
    assert!(stdout.contains("MSLOTD_GPU_COUNT=0"), "{stdout}");
}

#[test]
fn message_timeout_can_be_set_and_reset() {
    let admin = Admin::new();
    admin.start_service();
    admin.checked(&["config", "set", "MSLOTD_MESSAGE_TIMEOUT=30"]);
    let config = admin.stdout(&["config"]);
    assert_eq!(config.matches("MSLOTD_MESSAGE_TIMEOUT=30").count(), 2);
    admin.checked(&["config", "unset", "MSLOTD_MESSAGE_TIMEOUT"]);
    assert!(
        admin
            .stdout(&["config"])
            .contains("MSLOTD_MESSAGE_TIMEOUT=10")
    );
}

#[test]
fn config_reports_a_stopped_daemon_and_still_shows_the_file() {
    let admin = Admin::new();

    let stdout = admin.stdout(&["config"]);

    assert!(
        stdout.contains(&format!("configuration file: {}", admin.config().display())),
        "{stdout}"
    );
    assert!(stdout.contains("MSLOTD_CPU_COUNT=4"), "{stdout}");
    assert!(stdout.contains("daemon is not running"), "{stdout}");
    assert!(stdout.contains("mslotd service start"), "{stdout}");
}

#[test]
fn config_set_validates_before_writing() {
    let admin = Admin::new();
    let before = fs::read(admin.config()).unwrap();

    for (entry, message) in [
        ("MSLOTD_PRIORITY_TYPE=other", "basic or multifactor"),
        ("MSLOTD_PRIORITY_MAX_AGE=0", "must be positive"),
        ("MSLOTD_PRIORITY_MAX_AGE=14-25", "out-of-range"),
        ("MSLOTD_PRIORITY_WEIGHT_AGE=-1", "nonnegative integer"),
        ("MSLOTD_MESSAGE_TIMEOUT=0", "positive integer"),
        ("MSLOTD_MESSAGE_TIMEOUT=-1", "positive integer"),
        ("MSLOTD_CPU_COUNT=0", "must be positive"),
        ("MSLOTD_CPU_COUNT=abc", "expected a positive integer"),
        ("MSLOTD_CPU_COUNT=4294967296", "expected a positive integer"),
        ("MSLOTD_MEMORY_MB=0", "must be positive"),
        ("MSLOTD_MEMRY_MB=2048", "unknown MSLOTD setting"),
        ("MSLOTD_ROOT=/tmp/elsewhere", "cannot be changed"),
        ("MSLOTD_GPU_COUNT=-1", "expected an integer"),
        ("MSLOTD_NODE_NAME=two words", "without spaces"),
    ] {
        let output = admin.run(&["config", "set", entry]);
        assert!(!output.status.success(), "{entry} was accepted");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(message), "{entry}: {stderr}");
        assert_eq!(fs::read(admin.config()).unwrap(), before, "{entry}");
    }

    let output = admin.run(&["config", "unset", "MSLOTD_ROOT"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("cannot be changed"));
    assert_eq!(fs::read(admin.config()).unwrap(), before);
}

#[test]
fn config_set_creates_the_file_and_its_directory() {
    let admin = Admin::new();
    fs::remove_dir_all(admin.home.join(".config/mslotd")).unwrap();

    let output = admin.checked(&["config", "set", "MSLOTD_CPU_COUNT=6"]);

    assert_eq!(
        fs::read_to_string(admin.config()).unwrap(),
        "MSLOTD_CPU_COUNT=6\n"
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("restart `mslotd daemon`"),
        "{output:?}"
    );
    assert!(!admin.service_registered());
}

#[test]
fn config_set_and_unset_restart_a_registered_service() {
    let admin = Admin::new();
    admin.start_service();
    admin.clear_service_log();

    admin.checked(&["config", "set", "MSLOTD_CPU_COUNT=6"]);

    let config = fs::read_to_string(admin.config()).unwrap();
    assert_eq!(config.matches("MSLOTD_CPU_COUNT=").count(), 1, "{config}");
    assert!(config.contains("MSLOTD_CPU_COUNT=6"), "{config}");
    admin.wait_for_daemon();
    assert_eq!(admin.stdout(&["sinfo", "-h", "-o", "%c"]).trim(), "6");
    let log = admin.service_log();
    assert!(
        log.contains(if cfg!(target_os = "macos") {
            "bootout"
        } else {
            "--user stop mslotd.service"
        }),
        "{log}"
    );

    admin.clear_service_log();
    admin.checked(&["config", "unset", "MSLOTD_CPU_COUNT"]);

    let config = fs::read_to_string(admin.config()).unwrap();
    assert!(!config.contains("MSLOTD_CPU_COUNT"), "{config}");
    admin.wait_for_daemon();
    assert!(admin.service_log().contains(if cfg!(target_os = "macos") {
        "bootstrap"
    } else {
        "enable --now mslotd.service"
    }));
}

#[test]
fn config_set_writes_a_value_the_daemon_accepts() {
    let mut admin = Admin::new();
    admin.checked(&["config", "set", "MSLOTD_CPU_COUNT=6"]);
    admin.checked(&["config", "set", "MSLOTD_MEMORY_MB=8192"]);
    admin.checked(&["config", "set", "MSLOTD_NODE_NAME=test-node"]);

    admin.start_manual_daemon();

    assert_eq!(admin.stdout(&["sinfo", "-h", "-o", "%c"]).trim(), "6");
    assert_eq!(admin.stdout(&["sinfo", "-h", "-o", "%m"]).trim(), "8192");
    assert_eq!(
        admin.stdout(&["sinfo", "-N", "-h", "-o", "%N"]).trim(),
        "test-node"
    );
}

#[test]
fn config_set_of_an_unchanged_value_keeps_the_file_and_the_daemon() {
    let admin = Admin::new();
    admin.write_config(&format!(
        "MSLOTD_ROOT=\"{}\"\nMSLOTD_MEMORY_MB=4096\nMSLOTD_GPU_COUNT=0\n",
        admin.runtime.display()
    ));
    admin.start_service();
    let before = fs::read(admin.config()).unwrap();
    let pid = admin.service_pid().unwrap();
    admin.clear_service_log();

    let output = admin.checked(&["config", "set", "MSLOTD_MEMORY_MB=4096"]);

    assert!(
        String::from_utf8_lossy(&output.stdout).contains("already set"),
        "{output:?}"
    );
    assert_eq!(fs::read(admin.config()).unwrap(), before);
    assert_eq!(admin.service_pid(), Some(pid));
    assert_eq!(admin.service_log(), "");
}

#[test]
fn config_set_replaces_the_line_where_it_is() {
    let admin = Admin::new();
    admin.write_config(&format!(
        "MSLOTD_ROOT=\"{}\"\nMSLOTD_MEMORY_MB=4096\nMSLOTD_GPU_COUNT=0\n",
        admin.runtime.display()
    ));
    admin.start_service();
    admin.clear_service_log();

    admin.checked(&["config", "set", "MSLOTD_MEMORY_MB=8192"]);

    let config = fs::read_to_string(admin.config()).unwrap();
    assert_eq!(
        config,
        format!(
            "MSLOTD_ROOT=\"{}\"\nMSLOTD_MEMORY_MB=8192\nMSLOTD_GPU_COUNT=0\n",
            admin.runtime.display()
        )
    );
    admin.wait_for_daemon();
    assert_eq!(admin.stdout(&["sinfo", "-h", "-o", "%m"]).trim(), "8192");
}

#[test]
fn config_restart_refuses_a_service_registered_to_another_binary() {
    let admin = Admin::new();
    admin.start_service();
    let pid = admin.service_pid().unwrap();
    let before = fs::read(admin.config()).unwrap();
    admin.set_service_program("/tmp/other-mslotd");
    admin.clear_service_log();

    for args in [
        ["config", "set", "MSLOTD_CPU_COUNT=6"],
        ["config", "unset", "MSLOTD_CPU_COUNT"],
    ] {
        let output = admin.run(&args);
        assert!(!output.status.success(), "{args:?} succeeded");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("/tmp/other-mslotd"), "{stderr}");
        assert!(
            stderr.contains(admin.binary().to_str().unwrap()),
            "{stderr}"
        );
        assert_eq!(fs::read(admin.config()).unwrap(), before);
        assert_eq!(admin.service_pid(), Some(pid));
        assert!(admin.service_loaded());
    }
    let log = admin.service_log();
    assert!(!log.contains("bootout"), "{log}");
    assert!(!log.contains("--user stop"), "{log}");
    assert!(!log.contains("enable --now"), "{log}");
}

#[cfg(target_os = "macos")]
#[test]
fn config_set_waits_for_launchd_to_release_the_label() {
    let admin = Admin::new();
    admin.start_service();
    fs::write(admin.home.join("linger"), "1").unwrap();

    admin.checked(&["config", "set", "MSLOTD_CPU_COUNT=6"]);

    admin.wait_for_daemon();
    assert_eq!(admin.stdout(&["sinfo", "-h", "-o", "%c"]).trim(), "6");
}

#[test]
fn config_set_rejects_runtime_environment_overrides() {
    let admin = Admin::new();
    let before = fs::read(admin.config()).unwrap();

    let output = admin
        .command(&["config", "set", "MSLOTD_CPU_COUNT=6"])
        .env("MSLOTD_CONFIG", "/tmp/other.env")
        .output()
        .unwrap();

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unset MSLOTD_ROOT MSLOTD_CONFIG"));
    assert_eq!(fs::read(admin.config()).unwrap(), before);
}

#[test]
fn priority_settings_apply_to_the_registered_daemon() {
    let admin = Admin::new();
    admin.start_service();
    let active = || {
        admin
            .stdout(&["config"])
            .split_once("daemon values:")
            .unwrap()
            .1
            .to_owned()
    };
    let defaults = active();
    for entry in [
        "TYPE=multifactor",
        "MAX_AGE=14-0",
        "WEIGHT_AGE=1000",
        "WEIGHT_FAIRSHARE=0",
        "WEIGHT_JOB_SIZE=1000",
        "WEIGHT_PARTITION=1000",
        "WEIGHT_QOS=0",
    ] {
        assert!(
            defaults.contains(&format!("MSLOTD_PRIORITY_{entry}\n")),
            "{defaults}"
        );
    }
    admin.checked(&["config", "set", "MSLOTD_PRIORITY_TYPE=basic"]);
    admin.wait_for_daemon();
    assert!(active().contains("MSLOTD_PRIORITY_TYPE=basic"));
    admin.checked(&["config", "unset", "MSLOTD_PRIORITY_TYPE"]);
    admin.wait_for_daemon();
    assert!(active().contains("MSLOTD_PRIORITY_TYPE=multifactor"));
}

#[test]
fn failed_restart_restores_the_file_and_daemon_and_allows_retry() {
    let admin = Admin::new();
    admin.start_service();
    let before = fs::read(admin.config()).unwrap();
    let flag = admin.home.join("reject_basic");
    fs::write(&flag, "").unwrap();
    let args = ["config", "set", "MSLOTD_PRIORITY_TYPE=basic"];
    let output = admin.run(&args);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("rejected basic"),
        "{output:?}"
    );
    assert_eq!(fs::read(admin.config()).unwrap(), before);
    let active = || {
        admin
            .stdout(&["config"])
            .split_once("daemon values:")
            .unwrap()
            .1
            .to_owned()
    };
    assert!(active().contains("MSLOTD_PRIORITY_TYPE=multifactor"));
    fs::remove_file(flag).unwrap();
    admin.checked(&args);
    assert!(active().contains("MSLOTD_PRIORITY_TYPE=basic"));
}

#[test]
fn changing_policy_only_recalculates_waiting_jobs() {
    let admin = Admin::new();
    admin.start_service();
    let submit = |option: &str| {
        admin
            .stdout(&["sbatch", "-t1", "--parsable", option, "--wrap=true"])
            .trim()
            .to_owned()
    };
    let show = |id: &str| admin.stdout(&["scontrol", "show", "job", id]);
    let done = submit("--nice=100");
    admin.wait_for_job_state(done.parse().unwrap(), "COMPLETED");
    let waiting = submit("--begin=now+1hour");
    assert!(show(&done).contains("Priority=1150 Nice=100"));
    assert!(show(&waiting).contains("Priority=1250 Nice=0"));
    admin.checked(&["config", "set", "MSLOTD_PRIORITY_TYPE=basic"]);
    assert!(show(&done).contains("Priority=1150 Nice=100"));
    assert!(show(&waiting).contains("Priority=4294901758 Nice=0"));
    admin.checked(&["scancel", &waiting]);
    admin.wait_for_job_state(waiting.parse().unwrap(), "CANCELLED");
    admin.checked(&["config", "unset", "MSLOTD_PRIORITY_TYPE"]);
    assert!(show(&waiting).contains("Priority=4294901758 Nice=0"));
}

#[cfg(not(target_os = "macos"))]
#[test]
fn config_changes_are_saved_without_systemd() {
    let admin = Admin::new();
    for (args, saved) in [
        (["config", "set", "MSLOTD_NODE_NAME=pod"], true),
        (["config", "unset", "MSLOTD_NODE_NAME"], false),
    ] {
        let output = std::process::Command::new(admin.binary())
            .args(args)
            .env("HOME", &admin.home)
            .env("PATH", "/nonexistent")
            .env_remove("MSLOTD_ROOT")
            .env_remove("MSLOTD_CONFIG")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("restart `mslotd daemon`"));
        let config = fs::read_to_string(admin.config()).unwrap();
        assert_eq!(config.contains("MSLOTD_NODE_NAME=pod"), saved, "{config}");
    }
}
