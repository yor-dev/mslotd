mod helpers;

use helpers::TestRuntime;
use std::fs;

#[test]
fn launch_failure_runs_follower_without_an_observer_connection() {
    let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    let bad = runtime.root_dir().join("removed");
    fs::create_dir(&bad).unwrap();
    let blocker = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--begin",
        "now+3600seconds",
        "-D",
        bad.to_str().unwrap(),
        "-o",
        bad.join("out").to_str().unwrap(),
        "--wrap",
        "true",
    ]);
    runtime.run_checked(&["scontrol", "hold", &blocker.to_string()]);
    let follower = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--dependency",
        &format!("afterany:{blocker}"),
        "--wrap",
        "printf GOOD > good",
    ]);
    fs::remove_dir(&bad).unwrap();
    let conn = rusqlite::Connection::open(runtime.root_dir().join("lib/state.db")).unwrap();
    conn.execute(
        "UPDATE jobs SET begin_time=unixepoch()+2 WHERE id=?1",
        [blocker],
    )
    .unwrap();
    runtime.run_checked(&["scontrol", "release", &blocker.to_string()]);
    runtime.wait_for_condition(|| {
        fs::read(runtime.root_dir().join("good")).is_ok_and(|s| s == b"GOOD")
    });
    runtime.wait_for_job_state(blocker, "FAILED");
    runtime.wait_for_job_state(follower, "COMPLETED");
}

#[cfg(target_os = "linux")]
#[test]
fn output_delivery_failure_is_failed_and_blocks_afterok() {
    let runtime = TestRuntime::new();
    for label in [false, true] {
        let mut command = runtime.command();
        command.args(["srun", "-t", "1", "-o", "/dev/full"]);
        if label {
            command.arg("--label");
        }
        let output = command.args(["echo", "hello"]).output().unwrap();
        assert!(!output.status.success());
        if label {
            assert!(String::from_utf8_lossy(&output.stderr).contains("No space left"));
        }
    }
    runtime.wait_for_job_state(1, "FAILED");
    let dependent = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--dependency",
        "afterok:1",
        "--wrap",
        "printf WRONG > wrong",
    ]);
    runtime.wait_for_job_state(dependent, "PENDING");
    runtime.run_checked(&["scancel", &dependent.to_string()]);
    assert!(!runtime.root_dir().join("wrong").exists());
}

#[test]
fn long_label_line_keeps_keeper_memory_bounded() {
    use std::process::{Command, Stdio};
    let runtime = TestRuntime::new();
    let mut client = runtime.command().args(["srun", "-t", "1", "--label", "python3", "-c", "import os,pathlib; v=memoryview(b'x'*67108864)\nwhile v: v=v[os.write(1,v):]\npathlib.Path('written').touch(); os.read(0,1)"])
        .stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap();
    runtime.wait_for_condition(|| runtime.root_dir().join("written").exists());
    let rows = Command::new("ps")
        .args(["-axo", "ppid=,rss=,command="])
        .output()
        .unwrap();
    assert!(rows.status.success());
    let rows = String::from_utf8(rows.stdout).unwrap();
    let keeper = rows
        .lines()
        .find(|line| {
            let mut fields = line.split_whitespace();
            fields.next() == Some(client.id().to_string().as_str()) && line.contains("__attached")
        })
        .expect("keeper process");
    let rss: u64 = keeper.split_whitespace().nth(1).unwrap().parse().unwrap();
    client.stdin.take();
    assert!(client.wait().unwrap().success());
    assert!(rss < 32768, "keeper RSS {rss} KiB for a 64 MiB line");
}
