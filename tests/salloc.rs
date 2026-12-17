mod helpers;

use std::fs;

use helpers::TestRuntime;

#[test]
fn salloc_launches_an_explicit_shell_command() {
    let shell_script = std::env::temp_dir().join(format!(
        "mslotd-salloc-shell-{}-{}.sh",
        std::process::id(),
        std::thread::current().name().unwrap_or("main")
    ));
    let marker_path = std::env::temp_dir().join(format!(
        "mslotd-salloc-shell-marker-{}-{}.txt",
        std::process::id(),
        std::thread::current().name().unwrap_or("main")
    ));
    fs::write(
        &shell_script,
        format!(
            "#!/usr/bin/env bash\nprintf 'shell:%s' \"$SLURM_JOB_ID\" > \"{}\"\n",
            marker_path.display()
        ),
    )
    .expect("write shell script");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = fs::metadata(&shell_script)
            .expect("shell metadata")
            .permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&shell_script, perms).expect("set shell permissions");
    }

    let runtime = TestRuntime::with_env(&[("SHELL", "/bin/false")]);

    let output = runtime.run_output(&[
        "salloc",
        "-t",
        "60",
        "-p",
        "cpu",
        shell_script.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "salloc failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    let allocation_job_id = stderr
        .lines()
        .find_map(|line| line.strip_prefix("salloc: Granted job allocation "))
        .expect("allocation id line")
        .parse::<i64>()
        .expect("parse allocation job id");

    let marker = fs::read_to_string(&marker_path).expect("read shell marker");
    assert_eq!(marker.trim(), format!("shell:{allocation_job_id}"));

    let final_state = runtime.wait_for_job_state(allocation_job_id, "COMPLETED");
    assert_eq!(final_state, "COMPLETED");

    let _ = fs::remove_file(&shell_script);
    let _ = fs::remove_file(&marker_path);
}

#[test]
fn salloc_resource_flags_are_visible_at_runtime() {
    let runtime = TestRuntime::with_env(&[
        ("MSLOTD_GPU_COUNT", "1"),
        ("MSLOTD_CPU_PARTITIONS", "cpu"),
        ("MSLOTD_GPU_PARTITIONS", "gpu"),
        ("MSLOTD_FEATURES", "gpu,accel"),
    ]);
    let workdir = runtime.root_dir().join("salloc-workdir");
    fs::create_dir_all(&workdir).expect("create salloc workdir");
    let task_dir = runtime.root_dir().join("salloc-task-env");
    fs::create_dir_all(&task_dir).expect("create salloc task dir");

    let output = runtime.run_output(&[
        "salloc",
        "-J",
        "alloc-check",
        "-p",
        "gpu",
        "-n",
        "2",
        "-c",
        "1",
        "--mem",
        "1G",
        "-G",
        "1",
        "-t",
        "00:00:05",
        "-D",
        workdir.to_str().expect("workdir"),
        "--constraint",
        "accel",
        "bash",
        "-lc",
        &format!(
            "pwd > \"{task_dir}/pwd-$SLURM_PROCID.txt\"; printf '%s|%s|%s|%s|%s|%s' \"$SLURM_JOB_ID\" \"$SLURM_JOB_NAME\" \"$SLURM_JOB_PARTITION\" \"$SLURM_NTASKS\" \"$SLURM_CPUS_PER_TASK\" \"$SLURM_PROCID\" > \"{task_dir}/env-$SLURM_PROCID.txt\"",
            task_dir = task_dir.display(),
        ),
    ]);
    assert!(
        output.status.success(),
        "salloc failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    let allocation_job_id = stderr
        .lines()
        .find_map(|line| line.strip_prefix("salloc: Granted job allocation "))
        .expect("allocation id line")
        .parse::<i64>()
        .expect("parse allocation job id");

    let pwd = fs::read_to_string(task_dir.join("pwd-.txt")).expect("read allocation pwd");
    assert_eq!(pwd.trim(), workdir.display().to_string());
    let env = fs::read_to_string(task_dir.join("env-.txt")).expect("read allocation environment");
    assert_eq!(
        env.trim(),
        format!("{allocation_job_id}|alloc-check|gpu|2|1|")
    );

    let final_state = runtime.wait_for_job_state(allocation_job_id, "COMPLETED");
    assert_eq!(final_state, "COMPLETED");

    let details = runtime.scontrol_show_job(allocation_job_id);
    assert!(
        details.contains("JobName=alloc-check"),
        "details:\n{details}"
    );
    assert!(details.contains("Partition=gpu"), "details:\n{details}");
    assert!(details.contains("NumTasks=2"), "details:\n{details}");
    assert!(details.contains("CPUs/Task=1"), "details:\n{details}");
    assert!(details.contains("ReqMem=1024MB"), "details:\n{details}");
    assert!(details.contains("ReqGRES=gpu:1"), "details:\n{details}");
    assert!(
        details.contains("TimeLimit=00:01:00"),
        "details:\n{details}"
    );
    assert!(
        details.contains(&format!("WorkDir={}", workdir.display())),
        "details:\n{details}"
    );
}
