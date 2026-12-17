mod helpers;

use helpers::TestRuntime;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::{net::UnixStream, process::CommandExt};
use std::process::Stdio;
use std::time::Duration;

#[test]
fn launch_errors_reach_accounting_and_attached_clients() {
    let r = TestRuntime::new();
    let cwd = r.root_dir().join("deleted");
    fs::create_dir(&cwd).unwrap();
    let output = r.root_dir().join("output");
    let job = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--begin",
        "now+2seconds",
        "-D",
        cwd.to_str().unwrap(),
        "-o",
        output.to_str().unwrap(),
        "--wrap",
        "touch ran",
    ]);
    fs::remove_dir(&cwd).unwrap();
    r.wait_for_job_state(job, "FAILED");
    for command in [
        vec!["scontrol", "show", "job", &job.to_string()],
        vec![
            "sacct",
            "-Pn",
            "-j",
            &job.to_string(),
            "-o",
            "JobID,State,Reason",
        ],
    ] {
        let text = r.run_checked(&command);
        assert!(
            text.contains("LaunchFailed")
                && text.contains("cannot start task")
                && text.contains(cwd.to_str().unwrap()),
            "{text}"
        );
        assert!(!text.contains("KeeperLost"));
    }
    for (index, command) in ["srun", "salloc"].into_iter().enumerate() {
        fs::create_dir(&cwd).unwrap();
        let (observer, hook) = UnixStream::pair().unwrap();
        observer
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let fd = hook.as_raw_fd();
        let mut launch = r.command();
        launch
            .args([command, "-t", "1", "-D", cwd.to_str().unwrap(), "true"])
            .env("MSLOTD_KEEPER_TEST_FD", fd.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        unsafe {
            launch.pre_exec(move || {
                if nix::libc::fcntl(fd, nix::libc::F_SETFD, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = launch.spawn().unwrap();
        drop(hook);
        let mut observer = BufReader::new(observer);
        let mut removed = false;
        loop {
            let mut phase = String::new();
            if observer.read_line(&mut phase).unwrap_or(0) == 0 {
                break;
            }
            if phase.trim() == "ready" {
                fs::rename(&cwd, r.root_dir().join(format!("moved-{command}"))).unwrap();
                removed = true;
            }
            if observer.get_mut().write_all(b"G").is_err() {
                break;
            }
        }
        assert!(removed);
        let result = child.wait_with_output().unwrap();
        assert!(!result.status.success());
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(
            error.contains("launch failed") && error.contains(cwd.to_str().unwrap()),
            "{error}"
        );
        r.wait_for_condition(|| {
            r.run_checked(&["sacct", "-Pn", "-o", "JobID,State,Reason"])
                .matches("LaunchFailed")
                .count()
                >= index + 2
        });
    }
    let db = rusqlite::Connection::open(r.root_dir().join("lib/state.db")).unwrap();
    let reserved: i64 = db
        .query_row("SELECT sum(reserved) FROM jobs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(reserved, 0);
    assert!(!cwd.exists());
}
