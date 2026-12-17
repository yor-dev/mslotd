mod helpers;

use helpers::TestRuntime;
use nix::libc;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};

#[test]
fn starting_a_job_cannot_orphan_a_stopped_peers_group() {
    if std::env::var_os("MSLOTDTEST_GROUP_ACTOR").is_none() {
        let mut actor = Command::new(std::env::current_exe().unwrap());
        actor
            .args([
                "--exact",
                "starting_a_job_cannot_orphan_a_stopped_peers_group",
                "--nocapture",
            ])
            .env("MSLOTDTEST_GROUP_ACTOR", "1");
        unsafe {
            actor.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        assert!(actor.status().unwrap().success());
        return;
    }
    let runtime = TestRuntime::new();
    let mut peer = Command::new("/bin/cat")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    assert_eq!(unsafe { libc::kill(peer.id() as i32, libc::SIGSTOP) }, 0);
    let mut status = 0;
    assert_eq!(
        unsafe { libc::waitpid(peer.id() as i32, &mut status, libc::WUNTRACED) },
        peer.id() as i32
    );
    assert!(libc::WIFSTOPPED(status));
    assert!(
        runtime
            .run_output(&["srun", "-t", "1", "true"])
            .status
            .success()
    );
    assert_eq!(unsafe { libc::kill(peer.id() as i32, libc::SIGCONT) }, 0);
    drop(peer.stdin.take());
    assert!(peer.wait().unwrap().success());
}
