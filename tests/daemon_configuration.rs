mod helpers;
use helpers::TestRuntime;
use std::os::unix::fs::PermissionsExt;

#[test]
fn clients_and_attached_use_the_daemons_capacity_without_detection() {
    let scratch = std::env::temp_dir().join(format!("mslotd-owner-{}", std::process::id()));
    std::fs::create_dir_all(&scratch).unwrap();
    let calls = scratch.join("calls");
    let fake = scratch.join("nvidia-smi");
    std::fs::write(
        &fake,
        format!(
            "#!/bin/sh\necho called >> '{}'\necho Test-GPU\n",
            calls.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", scratch.display(), std::env::var("PATH").unwrap());
    let mut r = TestRuntime::with_env(&[
        ("MSLOTD_CPU_COUNT", "2"),
        ("MSLOTD_MEMORY_MB", "2048"),
        ("MSLOTD_GPU_COUNT", "0"),
        ("PATH", &path),
    ]);
    let config = r.root_dir().parent().unwrap().join("no-config");
    std::fs::write(&config, "MSLOTD_MEMORY_MB=1\nMSLOTD_CPU_COUNT=1\nMSLOTD_GPU_COUNT=3\nMSLOTD_CPU_PARTITIONS=changed\nMSLOTD_FEATURES=changed\nMSLOTD_NODE_NAME=changed\n").unwrap();
    for args in [
        vec!["squeue"],
        vec!["sinfo"],
        vec!["srun", "-t1", "--mem=1024M", "true"],
        vec![
            "salloc",
            "-t1",
            "--mem=1024M",
            "sh",
            "-c",
            "mslotd srun -n1 true",
        ],
    ] {
        let mut command = r.command();
        if args[0] == "salloc" {
            let bin = std::path::Path::new(env!("CARGO_BIN_EXE_mslotd"))
                .parent()
                .unwrap();
            command.env(
                "PATH",
                format!("{}:{}:{}", scratch.display(), bin.display(), path),
            );
        }
        let output = command
            .env("MSLOTD_MEMORY_MB", "1")
            .env("MSLOTD_CPU_COUNT", "1")
            .env("MSLOTD_CPU_PARTITIONS", "wrong")
            .args(&args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
    }
    let job = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--mem=1024M",
        "--begin=now+1hour",
        "--wrap=true",
    ]);
    assert_eq!(
        r.run_checked(&["sacct", "-nP", "-j", &job.to_string(), "-o", "ReqMem"]),
        "1024M"
    );
    assert!(!calls.exists(), "nvidia-smi was executed");
    r.run_checked(&["scancel", &job.to_string()]);
    r.restart_daemon();
    assert!(!calls.exists(), "restart re-detected configured capacity");
    std::fs::remove_dir_all(scratch).unwrap();
}

#[test]
fn default_runtime_and_os_hostname_do_not_depend_on_client_working_directory() {
    use std::process::Stdio;
    struct Daemon(std::process::Child);
    impl Drop for Daemon {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let r = TestRuntime::new();
    let home = r.root_dir().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let mut daemon = r.command();
    daemon
        .env_remove("MSLOTD_ROOT")
        .env_remove("HOSTNAME")
        .env("HOME", &home)
        .args(["daemon"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _guard = Daemon(daemon.spawn().unwrap());
    r.wait_for_condition(|| home.join(".local/share/mslotd/run/mslotd.sock").exists());
    let mut first = None;
    for cwd in [r.root_dir(), home.as_path()] {
        let output = r
            .command()
            .env_remove("MSLOTD_ROOT")
            .env_remove("HOSTNAME")
            .env("HOME", &home)
            .current_dir(cwd)
            .args(["sinfo", "-h", "-o", "%N"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        if let Some(first) = &first {
            assert_eq!(&output.stdout, first);
        } else {
            first = Some(output.stdout);
        }
    }
    let hostname = std::process::Command::new("hostname")
        .output()
        .unwrap()
        .stdout;
    assert!(
        String::from_utf8(first.unwrap())
            .unwrap()
            .lines()
            .all(|line| line == String::from_utf8_lossy(&hostname).trim())
    );
}

#[test]
fn pending_attached_jobs_receive_the_restarted_daemons_configuration_at_start() {
    use std::process::Stdio;
    let mut r = TestRuntime::with_env(&[
        ("MSLOTD_CPU_COUNT", "2"),
        ("MSLOTD_MEMORY_MB", "2048"),
        ("MSLOTD_GPU_COUNT", "0"),
    ]);
    let config = r.root_dir().parent().unwrap().join("no-config");
    std::fs::write(&config, "MSLOTD_NODE_NAME=before\n").unwrap();
    r.restart_daemon();
    let blocker = r.submit_batch(&["sbatch", "-t1", "-c2", "--parsable", "--wrap=sleep 1000"]);
    r.wait_for_job_state(blocker, "RUNNING");
    let child = r
        .command()
        .args([
            "srun",
            "-t1",
            "-Jpending-config",
            "sh",
            "-c",
            "printf '%s' \"$SLURM_JOB_NODELIST\"",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    r.wait_for_condition(|| {
        !r.run_checked(&["squeue", "-h", "--name=pending-config", "-o", "%i"])
            .is_empty()
    });
    std::fs::write(&config, "MSLOTD_NODE_NAME=after\n").unwrap();
    r.restart_daemon();
    r.run_checked(&["scancel", &blocker.to_string()]);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"after");
}
