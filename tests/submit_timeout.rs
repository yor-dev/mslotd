mod helpers;

use helpers::TestRuntime;
use std::{
    io::{BufRead, BufReader, Write},
    os::unix::net::{UnixListener, UnixStream},
    process::Stdio,
    time::{Duration, Instant},
};

#[test]
fn attached_commands_use_the_configured_connection_timeout() {
    let mut r = TestRuntime::new();
    r.stop_daemon();
    std::fs::write(
        r.root_dir().parent().unwrap().join("no-config"),
        "MSLOTD_MESSAGE_TIMEOUT=1\n",
    )
    .unwrap();
    for name in ["srun", "salloc"] {
        let start = Instant::now();
        let out = r.run_output(&[name, "-t1", "true"]);
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("daemon is not running"));
        assert!(
            start.elapsed() >= Duration::from_secs(1) && start.elapsed() < Duration::from_secs(3)
        );
    }
}

#[test]
fn slow_responses_do_not_report_a_stopped_daemon() {
    let mut r = TestRuntime::new();
    let path = r.root_dir().join("run/mslotd.sock");
    let mut daemon = UnixStream::connect(&path).unwrap();
    writeln!(daemon, "\"Config\"").unwrap();
    let mut config = String::new();
    BufReader::new(daemon).read_line(&mut config).unwrap();
    r.stop_daemon();
    std::fs::remove_file(&path).unwrap();
    let listener = UnixListener::bind(path).unwrap();

    for (command, expected) in [
        ("sinfo", "timed out waiting for the daemon response"),
        ("srun", "timed out waiting for the daemon to accept"),
        ("salloc", "timed out waiting for the daemon to accept"),
    ] {
        let mut client = r.command();
        client.env("MSLOTD_MESSAGE_TIMEOUT", "1").arg(command);
        if command != "sinfo" {
            client.args(["-t1", "true"]);
        }
        let mut child = client.stderr(Stdio::piped()).spawn().unwrap();
        let (mut peer, _) = listener.accept().unwrap();
        if command != "sinfo" {
            let mut request = String::new();
            BufReader::new(&peer).read_line(&mut request).unwrap();
            peer.write_all(config.as_bytes()).unwrap();
            peer = listener.accept().unwrap().0;
        }
        let start = Instant::now();
        while child.try_wait().unwrap().is_none() && start.elapsed() < Duration::from_secs(4) {
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(peer);
        if child.try_wait().unwrap().is_none() {
            let _ = child.kill();
        }
        let output = child.wait_with_output().unwrap();
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(expected), "{command}: {error}");
    }
}

#[test]
fn accepted_jobs_can_wait_longer_than_the_message_timeout() {
    let r = TestRuntime::with_env(&[("MSLOTD_MESSAGE_TIMEOUT", "1"), ("MSLOTD_CPU_COUNT", "1")]);
    let blocker = r.submit_batch(&["sbatch", "-t1", "--parsable", "--wrap=sleep 3"]);
    r.wait_for_job_state(blocker, "RUNNING");
    let start = Instant::now();
    let output = r.run_checked(&["srun", "-t1", "echo", "ready"]);
    assert!(start.elapsed() > Duration::from_secs(1));
    assert_eq!(output, "ready");
}
