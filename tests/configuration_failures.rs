mod helpers;
use helpers::TestRuntime;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;

#[test]
fn configuration_failures_drain_new_work_but_preserve_control_and_uninstall() {
    for (case, message) in [
        ("memory", "MSLOTD_MEMORY_MB=32G"),
        ("typo", "unknown setting MSLOTD_MEMRY_MB"),
        ("unreadable", "no-config"),
    ] {
        let scratch =
            std::env::temp_dir().join(format!("mslotd-config-{}-{case}", std::process::id()));
        std::fs::create_dir_all(&scratch).unwrap();
        let fake = scratch.join("nvidia-smi");
        std::fs::write(&fake, "#!/bin/sh\necho Test-GPU\n").unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = format!("{}:{}", scratch.display(), std::env::var("PATH").unwrap());
        let mut r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "2"), ("PATH", &path)]);
        let config = r.root_dir().parent().unwrap().join("no-config");
        for rank in 0..2 {
            assert!(
                Command::new("mkfifo")
                    .arg(r.root_dir().join(format!("gate{rank}")))
                    .status()
                    .unwrap()
                    .success()
            );
        }
        let mut jobs = Vec::new();
        for rank in 0..2 {
            jobs.push(r.submit_batch(&[
                "sbatch",
                "--parsable",
                "-t1",
                "--wrap",
                &format!("echo $$ > pid{rank}; read x < gate{rank}"),
            ]));
            let _: i32 = r.wait_for_file(format!("pid{rank}"));
        }
        let pending = r.submit_batch(&[
            "sbatch",
            "--parsable",
            "-t1",
            "--begin=now+1hour",
            "--wrap=true",
        ]);
        match case {
            "memory" => std::fs::write(&config, "MSLOTD_MEMORY_MB=32G\n").unwrap(),
            "typo" => std::fs::write(&config, "MSLOTD_MEMRY_MB=2048\n").unwrap(),
            _ => {
                std::fs::remove_file(&config).unwrap();
                std::fs::create_dir(&config).unwrap();
            }
        }
        r.restart_daemon();
        let reason = r.run_checked(&["sinfo", "-R"]);
        assert!(
            reason.contains(message) && reason.contains("restart mslotd"),
            "{case}: {reason}"
        );
        assert!(
            r.run_checked(&["sinfo", "-h", "-o", "%c|%m|%G"])
                .lines()
                .all(|line| line == "UNKNOWN|UNKNOWN|UNKNOWN")
        );
        assert!(
            r.run_checked(&["sinfo", "-h", "-o", "%t"])
                .lines()
                .all(|state| state == "drain")
        );
        assert!(r.scontrol_show_job(pending).contains("ReqNodeNotAvail"));
        let denied = r.run_output(&["sbatch", "-t1", "--mem=512M", "--wrap=true"]);
        assert!(!denied.status.success());
        assert!(
            String::from_utf8_lossy(&denied.stderr).contains(message),
            "{denied:?}"
        );
        r.wait_for_job_state(jobs[0], "RUNNING");
        r.run_checked(&["scancel", &jobs[0].to_string()]);
        r.wait_for_job_state(jobs[0], "CANCELLED");
        r.wait_for_job_state(jobs[1], "RUNNING");
        for name in ["launchctl", "systemctl", "loginctl"] {
            let file = scratch.join(name);
            std::fs::write(
                &file,
                "#!/bin/sh\ncase \"$*\" in\n  *print*|*\"show mslotd.service\"*) exit 1;;\nesac\nexit 0\n",
            )
            .unwrap();
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let cargo = scratch.join("cargo");
        std::fs::write(&cargo, "#!/bin/sh\nexit 1\n").unwrap();
        std::fs::set_permissions(&cargo, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir_all(scratch.join("install/bin")).unwrap();
        let installed = scratch.join("install/bin/mslotd");
        std::fs::copy(env!("CARGO_BIN_EXE_mslotd"), &installed).unwrap();
        std::fs::set_permissions(&installed, std::fs::Permissions::from_mode(0o755)).unwrap();
        let output = r.command().args(["sinfo", "-R"]).output().unwrap();
        assert!(output.status.success());
        r.stop_daemon();
        let service_home = scratch.join("service-home");
        std::fs::create_dir_all(service_home.join(".config/mslotd")).unwrap();
        std::fs::write(
            service_home.join(".config/mslotd/mslotd.env"),
            format!("MSLOTD_ROOT=\"{}\"\n", r.root_dir().display()),
        )
        .unwrap();
        let output = Command::new(&installed)
            .args(["uninstall", "--yes"])
            .env("HOME", &service_home)
            .env(
                "PATH",
                format!("{}:{}", scratch.display(), std::env::var("PATH").unwrap()),
            )
            .env_remove("MSLOTD_ROOT")
            .env_remove("MSLOTD_CONFIG")
            .output()
            .unwrap();
        assert!(output.status.success(), "{case}: {output:?}");
        for rank in 0..2 {
            let pid: i32 = r.wait_for_file(format!("pid{rank}"));
            assert!(unsafe { nix::libc::kill(pid, 0) } < 0);
        }
        assert!(!installed.exists());
        r.restart_daemon();
        r.wait_for_job_state(jobs[1], "CANCELLED");
        if config.is_dir() {
            std::fs::remove_dir(&config).unwrap();
        }
        std::fs::write(&config, "").unwrap();
        r.restart_daemon();
        assert!(!r.run_checked(&["sinfo", "-R"]).contains("restart mslotd"));
        let recovered = r.submit_batch(&["sbatch", "--parsable", "-t1", "--wrap=true"]);
        r.wait_for_job_state(recovered, "COMPLETED");
        std::fs::remove_dir_all(scratch).unwrap();
    }
}

#[test]
fn gpu_detection_failure_drains_only_the_gpu_partition() {
    for (case, failure, message) in [
        ("exit", "echo unavailable >&2; exit 1", "nvidia-smi failed"),
        ("empty", "echo No devices were found", "found no devices"),
    ] {
        let scratch =
            std::env::temp_dir().join(format!("mslotd-gpu-error-{}-{case}", std::process::id()));
        std::fs::create_dir_all(&scratch).unwrap();
        let fake = scratch.join("nvidia-smi");
        let set_gpu = |body: &str| std::fs::write(&fake, format!("#!/bin/sh\n{body}\n")).unwrap();
        set_gpu("echo Test-GPU");
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = format!("{}:{}", scratch.display(), std::env::var("PATH").unwrap());
        let mut r = TestRuntime::with_env(&[
            ("MSLOTD_CPU_COUNT", "4"),
            ("MSLOTD_MEMORY_MB", "4096"),
            ("PATH", &path),
        ]);
        let gpu = ["sbatch", "--parsable", "-t9", "-pgpu", "-G1"];
        let running = r.submit_batch(&[&gpu[..], &["--wrap=sleep 60"]].concat());
        r.wait_for_job_state(running, "RUNNING");
        let waiting = r.submit_batch(&[&gpu[..], &["--wrap=true"]].concat());

        set_gpu(failure);
        r.restart_daemon();
        let reason = r.run_checked(&["sinfo", "-R"]);
        assert!(
            reason.contains(message) && reason.contains("MSLOTD_GPU_COUNT"),
            "{reason}"
        );
        assert_eq!(
            r.run_checked(&["sinfo", "-h", "-pgpu", "-o", "%t|%c|%G"])
                .trim(),
            "drain|4|UNKNOWN"
        );
        assert!(!r.run_checked(&["sinfo", "-h", "-pcpu"]).contains("drain"));
        let cpu = r.submit_batch(&["sbatch", "--parsable", "-t1", "--wrap=true"]);
        r.wait_for_job_state(cpu, "COMPLETED");
        let denied = r.run_output(&[&gpu[..], &["--wrap=true"]].concat());
        assert!(!denied.status.success());
        assert!(
            String::from_utf8_lossy(&denied.stderr).contains(message),
            "{denied:?}"
        );
        r.wait_for_job_state(running, "RUNNING");
        r.run_checked(&["scancel", &running.to_string()]);
        r.wait_for_job_state(running, "CANCELLED");
        r.wait_for_job_state(waiting, "PENDING");
        assert!(r.scontrol_show_job(waiting).contains("ReqNodeNotAvail"));

        set_gpu("echo Test-GPU");
        r.restart_daemon();
        r.wait_for_job_state(waiting, "COMPLETED");
        std::fs::remove_dir_all(scratch).unwrap();
    }
}
