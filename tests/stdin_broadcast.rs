mod helpers;

use helpers::TestRuntime;
use std::fs::{self, File};
use std::io::Write;
use std::process::Stdio;

const COPY: &str = "cat > input-$SLURM_PROCID";

#[test]
fn default_and_all_broadcast_pipe_file_and_null_bytes_to_every_task() {
    let r = TestRuntime::new();
    let payload: Vec<u8> = (0..300_000).map(|n| (n % 251) as u8).collect();
    for mode in [None, Some("all")] {
        for source in ["pipe", "file", "null"] {
            let mut cmd = r.command();
            cmd.args(["srun", "-t1", "-n2"]);
            if let Some(mode) = mode {
                cmd.arg(format!("--input={mode}"));
            }
            cmd.args(["sh", "-c", COPY])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            match source {
                "file" => {
                    fs::write(r.root_dir().join("payload"), &payload).unwrap();
                    cmd.stdin(File::open(r.root_dir().join("payload")).unwrap());
                }
                "null" => {
                    cmd.stdin(Stdio::null());
                }
                _ => {
                    cmd.stdin(Stdio::piped());
                }
            }
            let mut child = cmd.spawn().unwrap();
            if source == "pipe" {
                child.stdin.take().unwrap().write_all(&payload).unwrap();
            }
            let output = child.wait_with_output().unwrap();
            assert!(output.status.success(), "{mode:?} {source}: {output:?}");
            for rank in 0..2 {
                assert_eq!(
                    fs::read(r.root_dir().join(format!("input-{rank}"))).unwrap(),
                    if source == "null" { &[][..] } else { &payload }
                );
            }
        }
    }
}

#[test]
fn terminal_input_broadcasts_bytes_and_early_reader_exit_does_not_block_the_others() {
    let r = TestRuntime::new();
    let script = r#"
import os, subprocess as s, termios, tty, time, select, sys
master, slave = os.openpty()
tty.setraw(slave)
def setup():
 os.setsid()
 import fcntl
 fcntl.ioctl(0, termios.TIOCSCTTY, 0)
 os.tcsetpgrp(0, os.getpgrp())
body = 'head -c 65536 > input-$SLURM_PROCID'
p = s.Popen([sys.argv[1], 'srun', '-t1', '-n2', 'sh', '-c', body], stdin=slave, stdout=s.PIPE, stderr=s.PIPE, preexec_fn=setup)
os.close(slave)
data=bytes(x%251 for x in range(65536))
pos=0
while pos<len(data): pos+=os.write(master,data[pos:])
out,err=p.communicate(timeout=30)
os.close(master)
assert p.returncode==0,(p.returncode,out,err)
for rank in range(2): assert open('input-'+str(rank),'rb').read()==data
"#;
    let output = std::process::Command::new("python3")
        .arg("-c")
        .arg(script)
        .arg(env!("CARGO_BIN_EXE_mslotd"))
        .env("MSLOTD_ROOT", r.root_dir())
        .env("MSLOTD_CONFIG", r.root_dir().join("none"))
        .current_dir(r.root_dir())
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let mut child = r
        .command()
        .args([
            "srun",
            "-t1",
            "-n2",
            "sh",
            "-c",
            "if [ $SLURM_PROCID = 0 ]; then exit 0; else cat > remaining; fi",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let bytes = vec![b'x'; 300_000];
    child.stdin.take().unwrap().write_all(&bytes).unwrap();
    assert!(child.wait_with_output().unwrap().status.success());
    assert_eq!(fs::read(r.root_dir().join("remaining")).unwrap(), bytes);
}
