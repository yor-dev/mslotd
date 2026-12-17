mod helpers;

use helpers::TestRuntime;
use nix::{
    errno::Errno,
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use std::fs;

struct Descendant(i32);
impl Drop for Descendant {
    fn drop(&mut self) {
        let _ = kill(Pid::from_raw(self.0), Signal::SIGKILL);
    }
}

#[test]
fn a_separate_session_is_gone_before_a_quiet_follower_uses_the_resources() {
    let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
    fs::write(
        runtime.root_dir().join("spawn.py"),
        r#"import os, signal, time
from pathlib import Path
if os.fork() == 0:
    os.setsid()
    Path('pid.tmp').write_text(str(os.getpid()))
    Path('pid.tmp').rename('pid')
    while True: signal.pause()
while not Path('pid').exists(): time.sleep(.01)
with open('gate') as gate: gate.read()
"#,
    )
    .unwrap();
    assert!(
        std::process::Command::new("mkfifo")
            .arg(runtime.root_dir().join("gate"))
            .status()
            .unwrap()
            .success()
    );
    let parent = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--wrap",
        "python3 spawn.py",
    ]);
    runtime.wait_for_condition(|| runtime.root_dir().join("pid").exists());
    let pid: i32 = fs::read_to_string(runtime.root_dir().join("pid"))
        .unwrap()
        .parse()
        .unwrap();
    let _descendant = Descendant(pid);
    let follower = runtime.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--wrap",
        "printf READY > follower",
    ]);
    fs::write(runtime.root_dir().join("gate"), b"end\n").unwrap();
    runtime.wait_for_condition(|| {
        fs::read(runtime.root_dir().join("follower")).is_ok_and(|v| v == b"READY")
    });
    runtime.wait_for_condition(|| kill(Pid::from_raw(pid), None) == Err(Errno::ESRCH));
    runtime.wait_for_job_state(parent, "COMPLETED");
    runtime.wait_for_job_state(follower, "COMPLETED");
}
