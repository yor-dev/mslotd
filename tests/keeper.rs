use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nix::libc;
use serde_json::json;

struct Managed(Child);

impl std::ops::Deref for Managed {
    type Target = Child;
    fn deref(&self) -> &Child {
        &self.0
    }
}

impl std::ops::DerefMut for Managed {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

impl Drop for Managed {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn attempt_lock(root: &std::path::Path, acquire: bool) -> fs::File {
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join("keeper.lock"))
        .unwrap();
    if acquire {
        assert_eq!(
            unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
            0
        );
    }
    file
}

fn inherit(command: &mut Command, fds: Vec<i32>) {
    unsafe {
        command.pre_exec(move || {
            for &fd in &fds {
                if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
}

#[test]
fn protocol_daemon_actor() {
    let Some(path) = std::env::var_os("KEEPER_PROTOCOL_SOCKET") else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    if path.exists() {
        fs::remove_file(&path).unwrap();
    }
    let listener = UnixListener::bind(path).unwrap();
    for stream in listener.incoming() {
        let stream = stream.unwrap();
        std::thread::spawn(move || {
            if std::panic::catch_unwind(|| {
                let mut stream = stream;
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap() == 0 {
                        break;
                    }
                    let request: serde_json::Value = serde_json::from_str(&line).unwrap();
                    if request.get("Registered").is_some() {
                        let reply = if std::env::var_os("KEEPER_PROTOCOL_REJECT").is_some() {
                            b"\"Rejected\"\n".as_slice()
                        } else {
                            b"\"Go\"\n".as_slice()
                        };
                        let _ = stream.write_all(reply);
                    } else {
                        assert!(
                            request.get("Finished").is_some() || request.get("Ending").is_some()
                        );
                        let _ = stream.write_all(b"\"Committed\"\n");
                    }
                }
            })
            .is_err()
            {
                std::process::exit(101);
            }
        });
    }
}

fn daemon_actor(path: &std::path::Path) -> Managed {
    if path.exists() {
        fs::remove_file(path).unwrap();
    }
    let child = Managed(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "protocol_daemon_actor", "--nocapture"])
            .env("KEEPER_PROTOCOL_SOCKET", path)
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !path.exists() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    child
}

fn actor(fd: i32) -> Managed {
    let mut command = Command::new("/bin/cat");
    command.stdin(Stdio::piped()).stdout(Stdio::null());
    inherit(&mut command, vec![fd]);
    Managed(command.spawn().unwrap())
}

fn kill(child: &mut Child) {
    child.kill().unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(child.wait().unwrap().signal(), Some(9));
}

fn live(group: i32) -> bool {
    let output = Command::new("ps")
        .args(["-axo", "pgid=,stat="])
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .any(|line| {
            let fields: Vec<_> = line.split_whitespace().collect();
            fields.len() == 2 && fields[0] == group.to_string() && !fields[1].starts_with('Z')
        })
}

#[test]
fn keeper_survives_actor_death_at_every_protocol_cut() {
    let cuts = [
        "started",
        "locked",
        "forked",
        "synced:1",
        "renamed:1",
        "registered",
        "go",
        "released",
        "exited",
        "empty",
        "reaped",
        "synced:2",
        "renamed:2",
    ];
    for victim in ["client", "daemon"] {
        for (index, cut) in cuts.iter().enumerate() {
            let root =
                std::env::temp_dir().join(format!("kc-{}-{victim}-{index}", std::process::id()));
            fs::create_dir_all(&root).unwrap();
            let marker = root.join("executed");
            let plan = root.join("plan.json");
            fs::write(&plan, serde_json::to_vec(&json!({
                "attempt": {"job": 41, "generation": 3},
                "directory": root, "cwd": root, "env": [], "tasks": 1, "daemon_socket": root.join("daemon.sock"), "label": false, "cancel_grace_ms": 200,
                "command": ["/bin/sh", "-c", format!("printf ran > {}; exit 23", marker.display())]
            })).unwrap()).unwrap();

            let (client, lease) = UnixStream::pair().unwrap();
            let (observer, hook) = UnixStream::pair().unwrap();
            observer
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut client_actor = actor(client.as_raw_fd());
            drop(client);
            let mut daemon_process = daemon_actor(&root.join("daemon.sock"));
            let lock = attempt_lock(&root, true);
            let mut command = Command::new(env!("CARGO_BIN_EXE_mslotd"));
            command
                .args([
                    "__keeper",
                    plan.to_str().unwrap(),
                    &lock.as_raw_fd().to_string(),
                    &lease.as_raw_fd().to_string(),
                ])
                .env("MSLOTD_KEEPER_TEST_FD", hook.as_raw_fd().to_string())
                .stdout(Stdio::null())
                .stderr(Stdio::piped());
            inherit(
                &mut command,
                vec![lock.as_raw_fd(), lease.as_raw_fd(), hook.as_raw_fd()],
            );
            let mut keeper = Managed(command.spawn().unwrap());
            drop(lock);
            drop(lease);
            drop(hook);
            let mut observer = BufReader::new(observer);
            let mut killed = false;
            let mut counts = std::collections::HashMap::new();
            loop {
                let mut phase = String::new();
                if observer.read_line(&mut phase).unwrap() == 0 {
                    break;
                }
                let phase = phase.trim();
                let count = counts.entry(phase.to_string()).or_insert(0);
                *count += 1;
                let name = if matches!(phase, "synced" | "renamed") {
                    format!("{phase}:{count}")
                } else {
                    phase.to_string()
                };
                if name == *cut {
                    if victim == "client" {
                        kill(&mut client_actor);
                    } else {
                        kill(&mut daemon_process);
                        daemon_process = daemon_actor(&root.join("daemon.sock"));
                    }
                    killed = true;
                }
                if phase == "locked" {
                    let duplicate_lock = attempt_lock(&root, false);
                    let mut duplicate = Command::new(env!("CARGO_BIN_EXE_mslotd"));
                    duplicate
                        .args([
                            "__keeper",
                            plan.to_str().unwrap(),
                            &duplicate_lock.as_raw_fd().to_string(),
                        ])
                        .stdout(Stdio::null())
                        .stderr(Stdio::null());
                    inherit(&mut duplicate, vec![duplicate_lock.as_raw_fd()]);
                    assert!(!duplicate.status().unwrap().success());
                }
                if phase == "exited" {
                    let group = serde_json::from_slice::<serde_json::Value>(
                        &fs::read(root.join("group.json")).unwrap(),
                    )
                    .unwrap()["pgid"]
                        .as_i64()
                        .unwrap() as i32;
                    let output = Command::new("ps")
                        .args(["-axo", "pgid=,stat="])
                        .output()
                        .unwrap();
                    assert!(output.status.success());
                    assert!(
                        String::from_utf8(output.stdout)
                            .unwrap()
                            .lines()
                            .any(|row| {
                                let fields: Vec<_> = row.split_whitespace().collect();
                                fields.len() == 2
                                    && fields[0] == group.to_string()
                                    && fields[1].starts_with('Z')
                            }),
                        "group anchor was reaped before draining"
                    );
                }
                observer.get_mut().write_all(b"A").unwrap();
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            let status = loop {
                if let Some(status) = keeper.try_wait().unwrap() {
                    break status;
                }
                assert!(Instant::now() < deadline, "keeper hung at {victim} {cut}");
                std::thread::yield_now();
            };
            if !status.success() {
                use std::io::Read;
                let mut error = String::new();
                keeper
                    .stderr
                    .take()
                    .unwrap()
                    .read_to_string(&mut error)
                    .unwrap();
                panic!("{victim} {cut}: {status}, {error}");
            }
            assert!(killed, "cut not reached: {victim} {cut}");
            let result: serde_json::Value =
                serde_json::from_slice(&fs::read(root.join("result.json")).unwrap()).unwrap();
            assert_eq!(result["attempt"], json!({"job": 41, "generation": 3}));
            if victim == "daemon" {
                assert_eq!(result["tasks"], json!([{"Exited": 23}]));
            } else if index <= 5 {
                assert!(!marker.exists(), "code ran after early client death");
            }
            let group = serde_json::from_slice::<serde_json::Value>(
                &fs::read(root.join("group.json")).unwrap(),
            )
            .unwrap()["pgid"]
                .as_i64()
                .unwrap() as i32;
            assert!(!live(group), "live task after result at {victim} {cut}");
            if victim != "client" {
                kill(&mut client_actor);
            }
            kill(&mut daemon_process);
            fs::remove_dir_all(root).unwrap();
        }
    }
}

#[test]
fn keeper_death_closes_gate_without_executing_user_code() {
    for cut in ["forked", "registered"] {
        let root = std::env::temp_dir().join(format!("kg-{}-{cut}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let marker = root.join("executed");
        let plan = root.join("plan.json");
        fs::write(
        &plan,
        serde_json::to_vec(&json!({
            "attempt": {"job": 42, "generation": 0}, "directory": root,
            "cwd": root, "env": [], "tasks": 2, "daemon_socket": root.join("daemon.sock"), "label": false, "cancel_grace_ms": 200,
            "command": ["/bin/sh", "-c", format!("printf ran > {}", marker.display())]
        }))
        .unwrap(),
    )
    .unwrap();
        let _server = daemon_actor(&root.join("daemon.sock"));
        let (_client, lease) = UnixStream::pair().unwrap();
        let (observer, hook) = UnixStream::pair().unwrap();
        observer
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let lock = attempt_lock(&root, true);
        let mut command = Command::new(env!("CARGO_BIN_EXE_mslotd"));
        command
            .args([
                "__keeper",
                plan.to_str().unwrap(),
                &lock.as_raw_fd().to_string(),
                &lease.as_raw_fd().to_string(),
            ])
            .env("MSLOTD_KEEPER_TEST_FD", hook.as_raw_fd().to_string());
        inherit(
            &mut command,
            vec![lock.as_raw_fd(), lease.as_raw_fd(), hook.as_raw_fd()],
        );
        let mut keeper = Managed(command.spawn().unwrap());
        drop(lock);
        drop(lease);
        drop(hook);
        let mut observer = BufReader::new(observer);
        loop {
            let mut phase = String::new();
            assert!(observer.read_line(&mut phase).unwrap() > 0);
            if phase.trim() == cut {
                break;
            }
            observer.get_mut().write_all(b"A").unwrap();
        }
        let output = Command::new("ps")
            .args(["-axo", "pid=,ppid=,command="])
            .output()
            .unwrap();
        let worker: i32 = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|row| {
                let f = row.split_whitespace().collect::<Vec<_>>();
                (f.len() > 3 && f[1] == keeper.id().to_string() && f[3] == "__job_worker")
                    .then(|| f[0].parse().unwrap())
            })
            .expect("execution worker");
        let group = if cut == "registered" {
            serde_json::from_slice::<serde_json::Value>(&fs::read(root.join("group.json")).unwrap())
                .unwrap()["pgid"]
                .as_i64()
                .unwrap() as i32
        } else {
            let output = Command::new("ps")
                .args(["-axo", "ppid=,pgid="])
                .output()
                .unwrap();
            String::from_utf8(output.stdout)
                .unwrap()
                .lines()
                .find_map(|line| {
                    let mut fields = line.split_whitespace();
                    (fields.next()?.parse::<i32>().ok()? == worker)
                        .then(|| fields.next().unwrap().parse::<i32>().unwrap())
                })
                .expect("gated child group")
        };
        kill(&mut keeper);
        let deadline = Instant::now() + Duration::from_secs(10);
        while live(group) || live(worker) {
            assert!(Instant::now() < deadline, "task survived gate EOF");
            std::thread::yield_now();
        }
        assert!(!marker.exists());
        assert!(!root.join("result.json").exists());
        let lock = attempt_lock(&root, true);
        assert!(
            !live(group),
            "lock released while gated children still live"
        );
        drop(lock);
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn rejected_registration_closes_the_gate_without_user_code() {
    let root = std::env::temp_dir().join(format!("kr-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let socket = root.join("daemon.sock");
    let mut server = Managed(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "protocol_daemon_actor", "--nocapture"])
            .env("KEEPER_PROTOCOL_SOCKET", &socket)
            .env("KEEPER_PROTOCOL_REJECT", "1")
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let end = Instant::now() + Duration::from_secs(10);
    while !socket.exists() {
        assert!(Instant::now() < end);
        std::thread::yield_now();
    }
    let plan = root.join("plan.json");
    fs::write(&plan,serde_json::to_vec(&json!({"attempt":{"job":43,"generation":0},"directory":root,"cwd":root,"env":[],"tasks":2,"daemon_socket":socket,"label":false,"cancel_grace_ms":200,"command":["/bin/sh","-c","printf wrong > executed"]})).unwrap()).unwrap();
    let lock = attempt_lock(&root, true);
    let (_client, lease) = UnixStream::pair().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_mslotd"));
    command.args([
        "__keeper",
        plan.to_str().unwrap(),
        &lock.as_raw_fd().to_string(),
        &lease.as_raw_fd().to_string(),
    ]);
    inherit(&mut command, vec![lock.as_raw_fd(), lease.as_raw_fd()]);
    let mut keeper = Managed(command.spawn().unwrap());
    drop(lock);
    drop(lease);
    let end = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = keeper.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < end);
        std::thread::yield_now();
    };
    assert!(status.success());
    assert!(!root.join("executed").exists());
    let result: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("result.json")).unwrap()).unwrap();
    assert_eq!(result["tasks"].as_array().unwrap().len(), 2);
    kill(&mut server);
    fs::remove_dir_all(root).unwrap();
}

fn keeper_output(
    root: &std::path::Path,
    plan: serde_json::Value,
    expected_success: bool,
) -> (std::process::ExitStatus, String) {
    fs::write(root.join("plan.json"), serde_json::to_vec(&plan).unwrap()).unwrap();
    let _server = daemon_actor(&root.join("daemon.sock"));
    let lock = attempt_lock(root, true);
    let mut command = Command::new(env!("CARGO_BIN_EXE_mslotd"));
    command
        .args([
            "__keeper",
            root.join("plan.json").to_str().unwrap(),
            &lock.as_raw_fd().to_string(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    inherit(&mut command, vec![lock.as_raw_fd()]);
    let mut keeper = Managed(command.spawn().unwrap());
    drop(lock);
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = keeper.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "keeper hung");
        std::thread::yield_now();
    };
    let mut error = String::new();
    use std::io::Read;
    keeper
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut error)
        .unwrap();
    assert_eq!(
        status.success(),
        expected_success,
        "keeper exited with {status}, stderr:\n{error}"
    );
    (status, error)
}

fn base_plan(root: &std::path::Path, job: i64, command: String) -> serde_json::Value {
    json!({
        "attempt": {"job": job, "generation": 0},
        "directory": root, "cwd": root, "env": [], "tasks": 1,
        "daemon_socket": root.join("daemon.sock"), "label": false, "cancel_grace_ms": 200,
        "command": ["/bin/sh", "-c", command]
    })
}

#[cfg(target_os = "linux")]
#[test]
fn an_unjoinable_cgroup_degrades_to_an_untracked_job() {
    let root = std::env::temp_dir().join(format!("ku-{}", std::process::id()));
    fs::create_dir_all(root.join("cgroup-job/cgroup.procs")).unwrap();
    let marker = root.join("executed");
    let mut plan = base_plan(
        &root,
        45,
        format!("printf ran > {}; exit 7", marker.display()),
    );
    plan["cgroup"] = root
        .join("cgroup-job")
        .to_string_lossy()
        .into_owned()
        .into();
    let (_, stderr) = keeper_output(&root, plan, true);
    assert!(
        stderr.contains("cannot join cgroup") && stderr.contains("unconfirmed"),
        "the client stderr must explain the degraded tracking: {stderr}"
    );
    assert!(marker.exists(), "the job itself must still run");
    let group: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("group.json")).unwrap()).unwrap();
    assert!(
        group["cgroup"].is_null(),
        "an unjoined job records no cgroup for recovery: {group}"
    );
    let result: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("result.json")).unwrap()).unwrap();
    assert_eq!(result["tasks"], json!([{"Exited": 7}]));
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_keeper_startup_failure_is_visible_to_its_client() {
    let root = std::env::temp_dir().join(format!("kv-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    // a directory where keeper.log is expected makes the anchor fail before
    // fd 2 is replaced
    fs::create_dir(root.join("keeper.log")).unwrap();
    let (_, stderr) = keeper_output(
        &root,
        base_plan(&root, 46, "printf wrong > executed".to_string()),
        false,
    );
    assert!(
        stderr.contains("Is a directory"),
        "the client stderr must carry the startup error: {stderr}"
    );
    let result_text = fs::read_to_string(root.join("result.json")).unwrap();
    assert!(
        result_text.contains("LaunchFailed")
            && result_text.contains("keeper startup failed")
            && result_text.contains("Is a directory"),
        "the recorded reason must explain the failure: {result_text}"
    );
    assert!(!root.join("executed").exists());
    fs::remove_dir_all(root).unwrap();
}
