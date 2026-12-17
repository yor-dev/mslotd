mod helpers;

use helpers::TestRuntime;
use nix::libc;
use std::{fs, process::Command};

struct Process(i32);
impl Drop for Process {
    fn drop(&mut self) {
        if self.0 > 0 {
            unsafe {
                libc::kill(self.0, libc::SIGKILL);
            }
        }
    }
}
fn pid(path: &std::path::Path) -> Option<i32> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}
fn live(pid: i32) -> bool {
    let output = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "stat="])
        .output()
        .unwrap();
    let state = String::from_utf8(output.stdout).unwrap();
    !state.trim().is_empty() && !state.trim().starts_with('Z')
}
#[test]
fn opaque_descendants_end_before_quiet_capacity_reuse_and_unrelated_orphans_survive() {
    let mut cases = vec![
        "system",
        "setsid",
        "python_session",
        "double_fork",
        "setpgid",
        "nohup",
        "sh_background",
        "ssh_agent",
        "cleared_env",
    ];
    if cfg!(target_os = "linux") {
        cases.extend(["nondumpable", "owner_loss"]);
    }
    for case in cases {
        let runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "1")]);
        let root = runtime.root_dir();
        assert!(
            Command::new("mkfifo")
                .arg(root.join("gate"))
                .status()
                .unwrap()
                .success()
        );
        fs::write(root.join("spawn.py"), r#"import os,sys,subprocess as s,signal,ctypes,re
from pathlib import Path
def mark(name,value):
 p=Path(name+'.tmp');p.write_text(str(value));p.rename(name)
mode=sys.argv[1]
mark('worker',os.getppid())
if mode=='double_fork':
 if os.fork()==0:
  os.setsid()
  if os.fork():os._exit(0)
  mark('child',os.getpid());signal.pause();os._exit(0)
 os.wait()
elif mode=='ssh_agent':
 text=s.check_output(['ssh-agent','-s'],text=True)
 mark('child',re.search(r'SSH_AGENT_PID=(\d+)',text).group(1))
else:
 args=['/bin/sleep','100'];kw={}
 if mode in ['setsid','python_session','owner_loss']:kw['start_new_session']=True
 if mode=='setpgid':kw['preexec_fn']=lambda:os.setpgid(0,0)
 if mode=='nohup':args=['nohup','/bin/sleep','100']
 if mode=='sh_background':args=['/bin/sh','-c','/bin/sleep 100 & echo $! > child.tmp; mv child.tmp child; wait']
 if mode in ['nondumpable','cleared_env']:
  args=[sys.executable,'-c',"import ctypes,os,signal;"+('assert ctypes.CDLL(None).prctl(4,0,0,0,0)==0;' if mode=='nondumpable' else 'os.environ.clear();')+"from pathlib import Path;p=Path('child.tmp');p.write_text(str(os.getpid()));p.rename('child');signal.pause()"]
 p=s.Popen(args,stdin=s.DEVNULL,stdout=s.DEVNULL,stderr=s.DEVNULL,**kw)
 if mode not in ['sh_background','nondumpable','cleared_env']:mark('child',p.pid)
with open('gate') as f:f.read()
"#).unwrap();
        let id = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "1",
            "--parsable",
            "--wrap",
            &format!("python3 spawn.py {case}"),
        ]);
        runtime.wait_for_condition(|| pid(&root.join("child")).is_some());
        let mut child = Process(pid(&root.join("child")).unwrap());
        let mut orphan = Command::new("python3").args(["-c", "import os,sys,signal,ctypes;from pathlib import Path\nif os.fork():os._exit(0)\nif sys.platform=='linux':assert ctypes.CDLL(None).prctl(4,0,0,0,0)==0\np=Path('other.tmp');p.write_text(str(os.getpid()));p.rename('other');signal.pause()"])
            .current_dir(root).spawn().unwrap();
        assert!(orphan.wait().unwrap().success());
        runtime.wait_for_condition(|| pid(&root.join("other")).is_some());
        let other = Process(pid(&root.join("other")).unwrap());
        if case == "owner_loss" {
            let mut ancestor = pid(&root.join("worker")).unwrap();
            let owner = loop {
                let output = Command::new("ps")
                    .args(["-p", &ancestor.to_string(), "-o", "ppid=,args="])
                    .output()
                    .unwrap();
                let line = String::from_utf8(output.stdout).unwrap();
                let parent = line
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .parse::<i32>()
                    .unwrap();
                if line.contains(" __job_worker ") {
                    break parent;
                }
                assert!(parent > 1, "worker ancestor missing");
                ancestor = parent;
            };
            assert_eq!(unsafe { libc::kill(owner, libc::SIGKILL) }, 0);
        }
        let follower = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "1",
            "--parsable",
            "--wrap",
            "touch follower",
        ]);
        fs::write(root.join("gate"), b"end\n").unwrap();
        runtime.wait_for_condition(|| root.join("follower").exists());
        assert!(!live(child.0), "{case}: descendant survived capacity reuse");
        child.0 = 0;
        assert!(live(other.0), "{case}: unrelated orphan was killed");
        runtime.wait_for_job_state(id, "COMPLETED");
        runtime.wait_for_job_state(follower, "COMPLETED");
    }
}

#[cfg(target_os = "macos")]
#[test]
fn lost_anchors_are_recovered_before_terminal_and_capacity_reuse() {
    use std::process::Stdio;
    for (batch, both, restart) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, true, true),
    ] {
        let mut runtime = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "2")]);
        let root = runtime.root_dir().to_path_buf();
        fs::write(root.join("spawn.py"), r#"import os,sys,json,subprocess as s
from pathlib import Path
name=sys.argv[1]
p=s.Popen(['/usr/bin/env','-i','/bin/sleep','100'],start_new_session=True,close_fds=True,stdin=s.DEVNULL,stdout=s.DEVNULL,stderr=s.DEVNULL)
g=s.Popen(['/bin/sleep','100'],stdin=s.DEVNULL,stdout=s.DEVNULL,stderr=s.DEVNULL)
v=dict(task=os.getpid(),parent=os.getppid(),child=p.pid,grouped=g.pid,job=int(os.environ['SLURM_JOB_ID']))
f=Path(name+'.tmp');f.write_text(json.dumps(v));f.rename(name+'.json')
with open(name+'.gate') as f:f.read()
"#).unwrap();
        for name in ["live", "victim"] {
            assert!(
                Command::new("mkfifo")
                    .arg(root.join(format!("{name}.gate")))
                    .status()
                    .unwrap()
                    .success()
            );
        }
        let live_job = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "1",
            "--parsable",
            "--wrap",
            "python3 spawn.py live",
        ]);
        let mut client = None;
        if batch {
            runtime.submit_batch(&[
                "sbatch",
                "-t",
                "1",
                "--parsable",
                "--wrap",
                "python3 spawn.py victim",
            ]);
        } else {
            client = Some(
                runtime
                    .command()
                    .args(["srun", "-t", "1", "python3", "spawn.py", "victim"])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .unwrap(),
            );
        }
        runtime.wait_for_condition(|| {
            root.join("victim.json").exists() && root.join("live.json").exists()
        });
        let data = |name: &str| -> serde_json::Value {
            serde_json::from_slice(&fs::read(root.join(format!("{name}.json"))).unwrap()).unwrap()
        };
        let victim = data("victim");
        let survivor = data("live");
        let child = Process(victim["child"].as_i64().unwrap() as i32);
        let live_child = Process(survivor["child"].as_i64().unwrap() as i32);
        let mut parent = victim["parent"].as_i64().unwrap() as i32;
        let (worker, anchor) = loop {
            let out = Command::new("ps")
                .args(["-p", &parent.to_string(), "-o", "ppid=,args="])
                .output()
                .unwrap();
            let line = String::from_utf8(out.stdout).unwrap();
            let next = line
                .split_whitespace()
                .next()
                .unwrap()
                .parse::<i32>()
                .unwrap();
            if line.contains(" __job_worker ") {
                break (parent, next);
            }
            assert!(next > 1);
            parent = next;
        };
        let mut live_parent = survivor["parent"].as_i64().unwrap() as i32;
        let (live_worker, live_anchor) = loop {
            let out = Command::new("ps")
                .args(["-p", &live_parent.to_string(), "-o", "ppid=,args="])
                .output()
                .unwrap();
            let line = String::from_utf8(out.stdout).unwrap();
            let next = line
                .split_whitespace()
                .next()
                .unwrap()
                .parse::<i32>()
                .unwrap();
            if line.contains(" __job_worker ") {
                break (live_parent, next);
            }
            assert!(next > 1);
            live_parent = next;
        };
        let mut orphan = Command::new("sh")
            .args([
                "-c",
                "/bin/sleep 100 </dev/null >/dev/null 2>&1 & echo $! > other",
            ])
            .current_dir(&root)
            .spawn()
            .unwrap();
        assert!(orphan.wait().unwrap().success());
        let other = Process(pid(&root.join("other")).unwrap());
        let follower = runtime.submit_batch(&[
            "sbatch",
            "-t",
            "1",
            "--parsable",
            "--wrap",
            "touch follower",
        ]);
        if restart {
            runtime.stop_daemon();
        }
        if both {
            assert_eq!(unsafe { libc::kill(worker, libc::SIGSTOP) }, 0);
        }
        assert_eq!(unsafe { libc::kill(anchor, libc::SIGKILL) }, 0);
        if both {
            assert_eq!(unsafe { libc::kill(worker, libc::SIGKILL) }, 0);
        }
        if restart {
            runtime.restart_daemon();
        }
        let job = victim["job"].as_i64().unwrap();
        let mut grouped = Process(victim["grouped"].as_i64().unwrap() as i32);
        runtime.wait_for_job_state(job, "FAILED");
        runtime.wait_for_condition(|| {
            runtime
                .scontrol_show_job(job)
                .contains("Reason=KeeperLostOrphansUnconfirmed")
        });
        assert!(!live(grouped.0), "grouped child survived Terminal");
        grouped.0 = 0;
        assert!(
            live(child.0),
            "an orphan whose ownership is unproven must not be killed"
        );
        assert!(
            runtime
                .sacct_lines("JobID,Reason")
                .iter()
                .any(|line| line.contains(&job.to_string())
                    && line.contains("KeeperLostOrphansUnconfirmed")),
            "sacct must show that descendants may remain"
        );
        runtime.wait_for_condition(|| root.join("follower").exists());
        runtime.wait_for_job_state(follower, "COMPLETED");
        assert!(live(survivor["task"].as_i64().unwrap() as i32));
        assert!(live(live_child.0));
        assert!(live(live_worker), "another job's worker was killed");
        assert!(live(live_anchor), "another job's anchor was killed");
        assert!(live(other.0));
        if let Some(mut client) = client {
            runtime.wait_for_condition(|| client.try_wait().unwrap().is_some());
        }
        runtime.run_checked(&["scancel", &live_job.to_string()]);
        runtime.wait_for_job_state(live_job, "CANCELLED");
        let conn = rusqlite::Connection::open(root.join("lib/state.db")).unwrap();
        let reserved: i64 = conn
            .query_row("SELECT sum(reserved) FROM jobs", [], |row| row.get(0))
            .unwrap();
        assert_eq!(reserved, 0);
    }
}
