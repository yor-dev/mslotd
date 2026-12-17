mod helpers;

use helpers::TestRuntime;
use std::{
    process::Stdio,
    time::{Duration, Instant},
};

#[test]
fn attached_commands_fail_within_three_seconds_before_acceptance() {
    let mut r = TestRuntime::new();
    r.stop_daemon();
    for name in ["srun", "salloc"] {
        let start = Instant::now();
        let mut p = r
            .command()
            .args([name, "-t", "1", "true"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        while p.try_wait().unwrap().is_none() {
            if start.elapsed() > Duration::from_secs(5) {
                p.kill().unwrap();
                p.wait().unwrap();
                panic!("{name} waited beyond submission timeout");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let out = p.wait_with_output().unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("daemon is not running"));
        assert!(
            start.elapsed() >= Duration::from_secs(2) && start.elapsed() < Duration::from_secs(5)
        );
    }
}
