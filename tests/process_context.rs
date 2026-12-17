mod helpers;
use helpers::TestRuntime;
use std::os::unix::{fs::PermissionsExt, process::CommandExt};

fn constrained(r: &TestRuntime) -> std::process::Command {
    let mut command = r.command();
    command.env_remove("SLURM_UMASK");
    unsafe {
        command.pre_exec(|| {
            for (resource, value) in [
                (nix::libc::RLIMIT_NOFILE, 128),
                (nix::libc::RLIMIT_FSIZE, 4 * 1024 * 1024),
            ] {
                let mut limit = std::mem::MaybeUninit::uninit();
                if nix::libc::getrlimit(resource, limit.as_mut_ptr()) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let mut limit = limit.assume_init();
                limit.rlim_cur = value;
                if nix::libc::setrlimit(resource, &limit) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            nix::libc::umask(0o077);
            Ok(())
        });
    }
    command
}

#[test]
fn submitted_jobs_inherit_soft_limits_umask_and_private_output_creation() {
    for kind in ["sbatch", "srun", "salloc"] {
        let mut r = TestRuntime::new();
        let body = "ulimit -Sn > nofile; python3 -c 'import resource; print(resource.getrlimit(resource.RLIMIT_FSIZE)[0])' > fsize; umask > mask; printf private > private; printf output; printf error >&2";
        let mut command = constrained(&r);
        command.args([kind, "-t1"]);
        if kind == "sbatch" {
            command.args([
                "--parsable",
                "--begin=now+2seconds",
                "-o",
                "stdout",
                "-e",
                "stderr",
                "--wrap",
                body,
            ]);
        } else {
            command.args(["sh", "-c", body]);
        }
        let output = command.output().unwrap();
        assert!(output.status.success(), "{kind}: {output:?}");
        if kind == "sbatch" {
            let id = String::from_utf8(output.stdout)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            r.restart_daemon();
            r.wait_for_job_state(id, "COMPLETED");
            for path in ["stdout", "stderr"] {
                assert_eq!(
                    std::fs::metadata(r.root_dir().join(path))
                        .unwrap()
                        .permissions()
                        .mode()
                        & 0o777,
                    0o600
                );
            }
        }
        assert_eq!(r.wait_for_file::<u32>("nofile"), 128, "{kind}");
        assert_eq!(r.wait_for_file::<u32>("fsize"), 4 * 1024 * 1024, "{kind}");
        let mask: String = r.wait_for_file("mask");
        assert_eq!(
            u32::from_str_radix(mask.trim(), 8).unwrap(),
            0o077,
            "{kind}"
        );
        assert_eq!(
            std::fs::metadata(r.root_dir().join("private"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "{kind}"
        );
    }
}

#[test]
fn step_context_comes_from_its_submitting_shell_and_explicit_umask_is_validated() {
    let r = TestRuntime::new();
    let bin = std::path::Path::new(env!("CARGO_BIN_EXE_mslotd"))
        .parent()
        .unwrap();
    let output=constrained(&r).env("PATH",format!("{}:{}",bin.display(),std::env::var("PATH").unwrap())).args(["salloc","-t1","sh","-c","umask 027; ulimit -Sn 96; mslotd srun sh -c 'ulimit -Sn > step-limit; umask > step-mask; printf private > step-private'"]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(r.wait_for_file::<u32>("step-limit"), 96);
    let mask: String = r.wait_for_file("step-mask");
    assert_eq!(u32::from_str_radix(mask.trim(), 8).unwrap(), 0o027);
    assert_eq!(
        std::fs::metadata(r.root_dir().join("step-private"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o640
    );
    let batch=constrained(&r).env("PATH",format!("{}:{}",bin.display(),std::env::var("PATH").unwrap())).args(["sbatch","-t1","--parsable","--wrap","umask 027; ulimit -Sn 96; mslotd srun sh -c 'ulimit -Sn > batch-step-limit; umask > batch-step-mask'"]).output().unwrap();
    assert!(batch.status.success(), "{batch:?}");
    let id = String::from_utf8(batch.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(r.wait_for_file::<u32>("batch-step-limit"), 96);
    let mask: String = r.wait_for_file("batch-step-mask");
    assert_eq!(u32::from_str_radix(mask.trim(), 8).unwrap(), 0o027);
    for kind in ["sbatch", "srun"] {
        let mut command = r.command();
        command.env("SLURM_UMASK", "bad").args([kind, "-t1"]);
        if kind == "sbatch" {
            command.arg("--wrap=true");
        } else {
            command.arg("true");
        }
        let output = command.output().unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("SLURM_UMASK"));
    }
    let output = r
        .command()
        .env("SLURM_UMASK", "0027")
        .args([
            "srun",
            "-t1",
            "sh",
            "-c",
            "umask > explicit-mask; printf data > explicit-private",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        std::fs::metadata(r.root_dir().join("explicit-private"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o640
    );
}
