mod helpers;

use helpers::TestRuntime;

#[test]
fn declared_resources_gate_jobs_and_allow_concurrency() {
    for resource in ["cpu", "memory", "gpu"] {
        let runtime = TestRuntime::with_env(&[
            ("MSLOTD_CPU_COUNT", "2"),
            ("MSLOTD_MEMORY_MB", "1024"),
            ("MSLOTD_GPU_COUNT", "2"),
            ("MSLOTD_GPU_MODEL", "Test-GPU"),
        ]);
        let (flag, full, half) = match resource {
            "cpu" => ("-c", "2", "1"),
            "memory" => ("--mem", "1024M", "512M"),
            _ => ("-G", "2", "1"),
        };
        let first = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "-p",
            if resource == "gpu" { "gpu" } else { "cpu" },
            flag,
            full,
            "--wrap",
            "while [ ! -e release-first ]; do sleep 0.05; done",
        ]);
        runtime.wait_for_job_state(first, "RUNNING");
        let second = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "-p",
            if resource == "gpu" { "gpu" } else { "cpu" },
            flag,
            half,
            "--wrap",
            "while [ ! -e release-second ]; do sleep 0.05; done",
        ]);
        runtime.wait_for_job_state(second, "PENDING");
        runtime.assert_job_details_contains(second, &["Reason=Resources"]);
        runtime.release("first");
        runtime.wait_for_job_state(first, "COMPLETED");
        runtime.wait_for_job_state(second, "RUNNING");
        runtime.release("second");
        runtime.wait_for_job_state(second, "COMPLETED");
        let a = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "-p",
            if resource == "gpu" { "gpu" } else { "cpu" },
            flag,
            half,
            "--wrap",
            "while [ ! -e release-concurrent ]; do sleep 0.05; done",
        ]);
        let b = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "-p",
            if resource == "gpu" { "gpu" } else { "cpu" },
            flag,
            half,
            "--wrap",
            "while [ ! -e release-concurrent ]; do sleep 0.05; done",
        ]);
        runtime.wait_for_job_state(a, "RUNNING");
        runtime.wait_for_job_state(b, "RUNNING");
        runtime.release("concurrent");
        runtime.wait_for_job_state(a, "COMPLETED");
        runtime.wait_for_job_state(b, "COMPLETED");
    }
}

#[test]
fn gpu_requests_are_explicit() {
    let runtime = TestRuntime::new();
    for (args, partition, gres) in [
        (vec![], "Partition=cpu", "ReqGRES=(null)"),
        (
            vec!["-p", "gpu", "-G", "1"],
            "Partition=gpu",
            "ReqGRES=gpu:1",
        ),
        (vec!["-p", "gpu"], "Partition=gpu", "ReqGRES=(null)"),
    ] {
        let mut command = vec![
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--begin",
            "now+3600seconds",
            "--wrap",
            "true",
        ];
        command.extend(args);
        let id = runtime.submit_batch(&command);
        runtime.assert_job_details_contains(id, &[partition, gres]);
    }
}

#[test]
fn scripts_use_shebang_and_submitter_environment() {
    let runtime = TestRuntime::new();
    for (name, script, expected) in [
        (
            "awk",
            "#!/usr/bin/awk -f\nBEGIN { print \"awk works\" }\n",
            "awk works",
        ),
        (
            "directive",
            "#!/usr/bin/env bash\n#SBATCH --export=NIL\nprintf '%s' \"${SUBMITTER_ONLY-unset}\"\n",
            "unset",
        ),
        (
            "env",
            "#!/usr/bin/env bash\nprintf '%s' \"$SUBMITTER_ONLY\"\n",
            "inherited",
        ),
    ] {
        let path = runtime.root_dir().join(name);
        let out = runtime.root_dir().join(format!("{name}.out"));
        std::fs::write(&path, script).unwrap();
        let output = runtime
            .command()
            .env("SUBMITTER_ONLY", "inherited")
            .args([
                "sbatch",
                "-t",
                "60",
                "--parsable",
                "-o",
                out.to_str().unwrap(),
                path.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let id = String::from_utf8(output.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        runtime.wait_for_job_state(id, "COMPLETED");
        assert_eq!(std::fs::read_to_string(out).unwrap().trim(), expected);
    }
}

#[test]
fn submissions_reject_impossible_resources() {
    let runtime = TestRuntime::with_env(&[
        ("MSLOTD_CPU_COUNT", "4"),
        ("MSLOTD_MEMORY_MB", "8192"),
        ("MSLOTD_GPU_COUNT", "1"),
    ]);
    for command in ["sbatch", "srun", "salloc"] {
        for (flags, resource, requested, total) in [
            (vec!["-c", "100"], "CPUs", "100", "4"),
            (vec!["-c", "3", "-n", "2"], "CPUs", "6", "4"),
            (vec!["--mem", "100G"], "memory (MB)", "102400", "8192"),
            (vec!["-p", "gpu", "-G", "5"], "GPUs", "5", "1"),
            (vec!["-p", "cpu", "-G", "1"], "GPUs", "1", "0"),
        ] {
            let mut args = vec![command, "-t", "60"];
            args.extend(flags);
            if command == "sbatch" {
                args.extend(["--wrap", "true"]);
            } else {
                args.push("true");
            }
            let output = runtime.run_output(&args);
            assert!(!output.status.success(), "{args:?}: {output:?}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains(&format!(
                    "requested {resource}: {requested}, available total: {total}"
                )),
                "{stderr}"
            );
        }
    }
    assert!(runtime.sacct_lines("JobID").is_empty());
}

#[test]
fn foreground_commands_preserve_submitter_path() {
    use std::os::unix::fs::PermissionsExt;
    let runtime = TestRuntime::new();
    let fake = runtime.root_dir().join("fake");
    std::fs::create_dir(&fake).unwrap();
    let python = fake.join("python3");
    std::fs::write(&python, "#!/bin/sh\necho FAKE_PY\n").unwrap();
    std::fs::set_permissions(&python, std::fs::Permissions::from_mode(0o755)).unwrap();
    for command in ["srun", "salloc"] {
        let output = runtime
            .command()
            .env(
                "PATH",
                format!("{}:{}", fake.display(), std::env::var("PATH").unwrap()),
            )
            .args([command, "-t", "60", "python3", "--version"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout)
                .lines()
                .any(|line| line == "FAKE_PY"),
            "{output:?}"
        );
    }
}
