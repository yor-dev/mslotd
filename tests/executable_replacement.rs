mod helpers;

use helpers::TestRuntime;
use std::{fs, process::Stdio};

#[test]
fn replacing_the_running_binary_preserves_current_and_following_jobs() {
    let root = std::env::temp_dir().join(format!("mslotd-replace-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    for mode in ["sbatch", "srun"] {
        let dir = root.join(mode);
        fs::create_dir_all(&dir).unwrap();
        let binary = dir.join("mslotd");
        fs::copy(env!("CARGO_BIN_EXE_mslotd"), &binary).unwrap();
        let runtime = TestRuntime::with_binary(&binary, &[("MSLOTD_CPU_COUNT", "1")]);
        let work = runtime.root_dir();
        for name in ["first", "next"] {
            assert!(
                std::process::Command::new("mkfifo")
                    .arg(work.join(name))
                    .status()
                    .unwrap()
                    .success()
            );
        }
        let body = "echo $SLURM_JOB_ID > job; touch ready; read reply < first";
        let mut client = None;
        let job = if mode == "sbatch" {
            runtime.submit_batch(&["sbatch", "-t", "1", "--parsable", "--wrap", body])
        } else {
            client = Some(
                runtime
                    .command()
                    .args(["srun", "-t", "1", "sh", "-c", body])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .unwrap(),
            );
            runtime.wait_for_file::<i64>("job")
        };
        runtime.wait_for_condition(|| work.join("ready").exists());
        let replacement = dir.join("new");
        fs::copy(env!("CARGO_BIN_EXE_mslotd"), &replacement).unwrap();
        fs::rename(replacement, &binary).unwrap();
        #[cfg(target_os = "linux")]
        assert!(
            fs::read_link(format!("/proc/{}/exe", runtime.daemon_pid()))
                .unwrap()
                .to_string_lossy()
                .ends_with(" (deleted)")
        );
        let next = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "1",
            "--parsable",
            "--wrap",
            "echo $PPID > worker; read reply < next",
        ]);
        fs::write(work.join("first"), b"done\n").unwrap();
        runtime.wait_for_job_state(job, "COMPLETED");
        let _worker: i32 = runtime.wait_for_file("worker");
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let daemon = fs::metadata(format!("/proc/{}/exe", runtime.daemon_pid())).unwrap();
            let keeper = fs::metadata(format!("/proc/{}/exe", _worker)).unwrap();
            assert_eq!((daemon.dev(), daemon.ino()), (keeper.dev(), keeper.ino()));
        }
        fs::write(work.join("next"), b"done\n").unwrap();
        runtime.wait_for_job_state(next, "COMPLETED");
        if let Some(mut child) = client {
            runtime.wait_for_condition(|| child.try_wait().unwrap().is_some());
        }
        assert!(
            runtime
                .run_output(&["srun", "-t", "1", "true"])
                .status
                .success()
        );
    }
    fs::remove_dir_all(root).unwrap();
}
