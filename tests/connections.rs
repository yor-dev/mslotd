mod helpers;

use helpers::TestRuntime;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::time::Duration;

#[test]
fn bad_and_stalled_clients_do_not_kill_daemon() {
    let runtime = TestRuntime::new();
    let socket = runtime.root_dir().join("run/mslotd.sock");
    let mut stream = UnixStream::connect(&socket).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    runtime.run_checked(&["sinfo"]);
    stream.write_all(b"\"NodeInfo\"\n").unwrap();
    let mut response = String::new();
    BufReader::new(stream).read_line(&mut response).unwrap();
    assert!(response.contains("NodeInfo"), "{response}");
    runtime.run_checked(&["sinfo"]);
    drop(UnixStream::connect(&socket).unwrap());
    runtime.run_checked(&["sinfo"]);
    UnixStream::connect(&socket)
        .unwrap()
        .write_all(b"garbage\n")
        .unwrap();
    runtime.run_checked(&["sinfo"]);
    let _stalled = UnixStream::connect(&socket).unwrap();
    runtime.run_checked(&["sinfo"]);
}
