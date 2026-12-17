mod helpers;

use helpers::TestRuntime;
use std::{fs, process::Stdio, time::Duration};

#[test]
fn keeper_diagnostics_do_not_enter_job_output_after_daemon_restart() {
    for (mode, label, separate, merged) in [
        ("sbatch", false, false, false),
        ("srun", false, true, false),
        ("srun", false, false, false),
        ("srun", true, false, false),
        ("srun", true, true, false),
        ("srun", true, false, true),
    ] {
        let mut r = TestRuntime::new();
        assert!(
            std::process::Command::new("mkfifo")
                .arg(r.root_dir().join("gate"))
                .status()
                .unwrap()
                .success()
        );
        let body = format!(
            "{}printf 'out-before\\n'; printf 'err-before\\n' >&2; touch ready; read x < gate; printf 'out-after\\n'; printf 'err-after\\n' >&2",
            if merged { "exec 2>&1; " } else { "" }
        );
        let mut cmd = r.command();
        cmd.args([mode, "-t", "1"]);
        if label {
            cmd.arg("--label");
        }
        cmd.args(["-o", "out"]);
        if separate {
            cmd.args(["-e", "err"]);
        } else if mode == "srun" && !merged {
            cmd.args(["-e", "all"]);
        }
        let mut client = None;
        let id = if mode == "sbatch" {
            let out = cmd.args(["--parsable", "--wrap", &body]).output().unwrap();
            assert!(out.status.success());
            String::from_utf8(out.stdout)
                .unwrap()
                .trim()
                .parse::<i64>()
                .unwrap()
        } else {
            client = Some(
                cmd.args(["sh", "-c", &body])
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap(),
            );
            0
        };
        r.wait_for_condition(|| r.root_dir().join("ready").exists());
        r.stop_daemon();
        std::thread::sleep(Duration::from_millis(200));
        r.restart_daemon();
        fs::write(r.root_dir().join("gate"), "done\n").unwrap();
        if let Some(p) = client {
            let out = p.wait_with_output().unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            let stderr = String::from_utf8(out.stderr).unwrap();
            if !separate && !merged {
                let prefix = if label { "0: " } else { "" };
                assert_eq!(stderr, format!("{prefix}err-before\n{prefix}err-after\n"));
            } else {
                assert_eq!(stderr, "");
            }
        } else {
            r.wait_for_job_state(id, "COMPLETED");
        }
        let prefix = if label { "0: " } else { "" };
        let stdout = fs::read_to_string(r.root_dir().join("out")).unwrap();
        let expected = if separate || (mode == "srun" && !merged) {
            format!("{prefix}out-before\n{prefix}out-after\n")
        } else {
            format!(
                "{prefix}out-before\n{prefix}err-before\n{prefix}out-after\n{prefix}err-after\n"
            )
        };
        assert_eq!(stdout, expected);
        if separate {
            assert_eq!(
                fs::read_to_string(r.root_dir().join("err")).unwrap(),
                format!("{prefix}err-before\n{prefix}err-after\n")
            );
        }
        fn logs(p: &std::path::Path) -> String {
            let mut value = String::new();
            for entry in fs::read_dir(p).unwrap().flatten() {
                let p = entry.path();
                if p.is_dir() {
                    value.push_str(&logs(&p));
                } else if entry.file_name() == "keeper.log" {
                    value.push_str(&fs::read_to_string(p).unwrap());
                }
            }
            value
        }
        assert!(logs(&r.root_dir().join("lib/jobs")).contains("daemon disconnected"));
    }
    let r = TestRuntime::new();
    let output = r.run_output(&["srun", "-t", "1", "--label", "/no-such-mslotd-user-command"]);
    assert_eq!(output.status.code(), Some(nix::libc::ENOENT));
    assert!(String::from_utf8_lossy(&output.stderr).contains("0: exec failed:"));
}
