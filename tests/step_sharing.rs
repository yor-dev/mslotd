mod helpers;
use helpers::TestRuntime;
use std::fs;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::process::Stdio;

#[test]
fn steps_wait_or_share_the_parent_allocation_and_pending_steps_are_cancellable() {
    for (first_mode, second_mode, parallel) in [
        ("", "", false),
        ("--exact", "--exact", true),
        ("-c1", "-c1", true),
        ("--exact -c2", "--exact", false),
        ("", "--overlap", true),
        ("--overlap", "", true),
    ] {
        let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "2")]);
        let bin = env!("CARGO_BIN_EXE_mslotd");
        let gate = r.root_dir().join("gate");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&gate)
                .status()
                .unwrap()
                .success()
        );
        let mut gate = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(nix::libc::O_NONBLOCK)
            .open(gate)
            .unwrap();
        let body = format!(
            "echo $SLURM_JOB_ID > allocation; '{bin}' srun -n1 {first_mode} sh -c 'echo ready > first; read x < gate' & while [ ! -s first ]; do sleep 0.02; done; '{bin}' srun -n1 {second_mode} sh -c 'echo $SLURM_CPUS_PER_TASK > second' & wait"
        );
        let child = r
            .command()
            .args(["salloc", "-t1", "-n2", "sh", "-c", &body])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        r.wait_for_condition(|| r.root_dir().join("first").exists());
        let id: String = r.wait_for_file("allocation");
        if parallel {
            r.wait_for_condition(|| r.root_dir().join("second").exists());
        } else {
            r.wait_for_condition(|| {
                let output =
                    r.run_output(&["sacct", "-nP", "-j", &format!("{id}.1"), "-o", "State"]);
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).trim() == "PENDING"
            });
            assert!(!r.root_dir().join("second").exists());
        }
        gate.write_all(b"done\n").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{first_mode}/{second_mode}: {output:?}"
        );
        assert!(r.root_dir().join("second").exists());
        if !parallel {
            assert!(
                String::from_utf8_lossy(&output.stderr)
                    .contains("waiting for allocation resources")
            );
        }
        let reserved = r.run_checked(&["sinfo", "-h", "-o", "%t"]);
        assert!(reserved.lines().all(|line| line == "idle"), "{reserved}");
    }
}

#[test]
fn waiting_step_can_be_cancelled_without_ending_its_parent() {
    for interrupt in [false, true] {
        let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "2")]);
        let bin = env!("CARGO_BIN_EXE_mslotd");
        let body = format!(
            "echo $SLURM_JOB_ID > allocation; '{bin}' srun -n1 sh -c 'echo ready > first; sleep 60' & while [ ! -s first ]; do sleep 0.02; done; '{bin}' srun -n1 sh -c 'touch wrong' & pending=$!; echo $pending > pending-client; wait $pending; echo done > cancelled; wait"
        );
        let mut child = r
            .command()
            .args(["salloc", "-t1", "-n2", "sh", "-c", &body])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let id: String = r.wait_for_file("allocation");
        r.wait_for_condition(|| {
            let output = r.run_output(&["sacct", "-nP", "-j", &format!("{id}.1"), "-o", "State"]);
            output.status.success() && String::from_utf8_lossy(&output.stdout).trim() == "PENDING"
        });
        if interrupt {
            let pid: i32 = r.wait_for_file("pending-client");
            assert_eq!(unsafe { nix::libc::kill(pid, nix::libc::SIGINT) }, 0);
        } else {
            r.run_checked(&["scancel", &format!("{id}.1")]);
        }
        r.wait_for_condition(|| r.root_dir().join("cancelled").exists());
        assert!(!r.root_dir().join("wrong").exists());
        assert!(
            r.scontrol_show_job(id.parse().unwrap())
                .contains("JobState=RUNNING")
        );
        r.run_checked(&["scancel", &id]);
        child.wait().unwrap();
    }
}
