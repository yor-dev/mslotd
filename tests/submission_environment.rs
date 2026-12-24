mod helpers;
use helpers::TestRuntime;

#[test]
fn exporting_named_variables_retains_the_submitters_home_path_and_user() {
    let r = TestRuntime::new();
    let home = r.root_dir().join("private-home");
    std::fs::create_dir(&home).unwrap();
    let path = std::env::var("PATH").unwrap();
    let output = r
        .command()
        .env("HOME", &home)
        .env("R32_VALUE", "selected")
        .env("R32_OMITTED", "private")
        .args([
            "sbatch",
            "-t1",
            "--parsable",
            "--export=R32_VALUE",
            "--wrap",
            "printf '%s\\n' \"$HOME\" \"$PATH\" \"$USER\" \"$R32_VALUE\" \"${R32_OMITTED-unset}\"",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let id = String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        std::fs::read_to_string(r.root_dir().join(format!("slurm-{id}.out"))).unwrap(),
        format!("{}\n{path}\nmslotd-test\nselected\nunset\n", home.display())
    );
}

#[test]
fn batch_exclusive_environment_reports_all_reserved_cpus_and_partition_gpus() {
    let r = TestRuntime::with_env(&[
        ("MSLOTD_CPU_COUNT", "4"),
        ("MSLOTD_MEMORY_MB", "4096"),
        ("MSLOTD_GPU_COUNT", "2"),
    ]);
    let id=r.submit_batch(&["sbatch","-t1","-pgpu","--exclusive","--parsable","--wrap","printf '%s:%s:%s:%s' \"$SLURM_CPUS_ON_NODE\" \"$SLURM_JOB_CPUS_PER_NODE\" \"${CUDA_VISIBLE_DEVICES-unset}\" \"${SLURM_JOB_GPUS-unset}\""]);
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        std::fs::read_to_string(r.root_dir().join(format!("slurm-{id}.out"))).unwrap(),
        "4:4:0,1:0,1"
    );
    assert!(
        r.scontrol_show_job(id)
            .contains("AllocTRES=cpu=4,mem=512M,node=1,gres/gpu=2")
    );
}

#[test]
fn named_exports_supply_passwd_identity_when_user_is_absent() {
    let r = TestRuntime::new();
    let user = helpers::user_name();
    for (export, expected) in [
        ("R33_VALUE", format!("{user}:{user}:selected")),
        ("ALL", format!("{user}:{user}:selected")),
        ("USER,LOGNAME,R33_VALUE", format!("{user}:{user}:selected")),
        (
            "USER=custom,LOGNAME=alias,R33_VALUE",
            "custom:alias:selected".into(),
        ),
    ] {
        let output = r
            .command()
            .env_remove("USER")
            .env_remove("LOGNAME")
            .env("R33_VALUE", "selected")
            .args([
                "sbatch",
                "-t1",
                "--parsable",
                "--export",
                export,
                "--wrap",
                "printf '%s:%s:%s' \"$USER\" \"$LOGNAME\" \"$R33_VALUE\"",
            ])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let id = String::from_utf8(output.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        r.wait_for_job_state(id, "COMPLETED");
        assert_eq!(
            std::fs::read_to_string(r.root_dir().join(format!("slurm-{id}.out"))).unwrap(),
            expected
        );
    }
}

#[test]
fn exclusive_gpu_reservations_survive_restart_and_release_all_slots() {
    let mut r = TestRuntime::with_env(&[("MSLOTD_GPU_COUNT", "2")]);
    for request in [None, Some("-G1")] {
        let mut args = vec![
            "sbatch",
            "-t1",
            "-pgpu",
            "--exclusive",
            "--parsable",
            "--wrap=sleep 1000",
        ];
        args.extend(request);
        let id = r.submit_batch(&args);
        r.wait_for_job_state(id, "RUNNING");
        for restart in [false, true] {
            if restart {
                r.restart_daemon();
            }
            assert!(
                r.run_checked(&["sacct", "-nPX", "-j", &id.to_string(), "-o", "AllocTRES"])
                    .contains("gres/gpu=2")
            );
            assert!(
                r.run_checked(&["sinfo", "-h", "-p", "gpu", "-O", "GresUsed"])
                    .contains("gpu:2(IDX:0,1)")
            );
        }
        r.run_checked(&["scancel", &id.to_string()]);
        r.wait_for_job_state(id, "CANCELLED");
        assert!(
            r.run_checked(&["sinfo", "-h", "-p", "gpu", "-O", "GresUsed"])
                .contains("gpu:0(IDX:N/A)")
        );
    }
}

#[test]
fn steps_inherit_the_exclusive_parents_allocated_gpus() {
    let r = TestRuntime::with_env(&[("MSLOTD_GPU_COUNT", "2")]);
    let body = format!(
        "{} srun sh -c 'printf \"%s:%s\\n\" \"$CUDA_VISIBLE_DEVICES\" \"$SLURM_JOB_GPUS\"'",
        env!("CARGO_BIN_EXE_mslotd")
    );
    let id = r.submit_batch(&[
        "sbatch",
        "-t1",
        "-pgpu",
        "--exclusive",
        "--parsable",
        "--wrap",
        &body,
    ]);
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        std::fs::read_to_string(r.root_dir().join(format!("slurm-{id}.out"))).unwrap(),
        "0,1:0,1\n"
    );
    assert!(
        r.run_checked(&["sacct", "-nP", "-j", &format!("{id}.0"), "-o", "AllocTRES"])
            .contains("gres/gpu=2")
    );
}

#[test]
fn cuda_devices_are_hidden_unless_the_job_requests_gpus() {
    let r = TestRuntime::with_env(&[("MSLOTD_GPU_COUNT", "2")]);
    let show = "printf '[%s]' \"${CUDA_VISIBLE_DEVICES-unset}\"";
    let run = |args: &[&str]| {
        let output = r
            .command()
            .env("CUDA_VISIBLE_DEVICES", "7")
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    for (gpu, expected) in [(&[][..], "[]"), (&["-pgpu", "-G1"][..], "[0]")] {
        for command in ["srun", "salloc"] {
            let args = [&[command, "-t1"], gpu, &["sh", "-c", show]].concat();
            assert_eq!(run(&args), expected, "{args:?}");
        }
        let args = [&["sbatch", "-t1", "--parsable"], gpu, &["--wrap", show]].concat();
        let id = run(&args).trim().parse().unwrap();
        r.wait_for_job_state(id, "COMPLETED");
        assert_eq!(
            std::fs::read_to_string(r.root_dir().join(format!("slurm-{id}.out"))).unwrap(),
            expected,
            "{args:?}"
        );
    }
}

#[test]
fn steps_keep_the_cuda_visibility_chosen_by_their_job() {
    let r = TestRuntime::with_env(&[("MSLOTD_GPU_COUNT", "2")]);
    let step = format!(
        "{} srun sh -c 'printf \"[%s]\" \"${{CUDA_VISIBLE_DEVICES-unset}}\"'",
        env!("CARGO_BIN_EXE_mslotd")
    );
    let body = format!("{step}; unset CUDA_VISIBLE_DEVICES; {step}");
    let id = r.submit_batch(&["sbatch", "-t1", "--parsable", "--wrap", &body]);
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        std::fs::read_to_string(r.root_dir().join(format!("slurm-{id}.out"))).unwrap(),
        "[][unset]"
    );
}
