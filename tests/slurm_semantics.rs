mod helpers;

use helpers::TestRuntime;
use std::fs;

#[test]
fn batch_and_allocation_launch_once_and_inner_srun_uses_the_allocation() {
    let r = TestRuntime::new();
    let bin = env!("CARGO_BIN_EXE_mslotd");
    for command in ["sbatch", "salloc"] {
        let marker = format!("{command}-once");
        let ranks = format!("{command}-ranks");
        let body =
            format!("echo once >> {marker}; '{bin}' srun sh -c 'echo $SLURM_PROCID' > {ranks}");
        if command == "sbatch" {
            let id =
                r.submit_batch(&[command, "-t", "1", "-n", "2", "--parsable", "--wrap", &body]);
            r.wait_for_job_state(id, "COMPLETED");
        } else {
            r.run_checked(&[command, "-t", "1", "-n", "2", "sh", "-c", &body]);
        }
        assert_eq!(
            fs::read_to_string(r.root_dir().join(marker)).unwrap(),
            "once\n"
        );
        let mut output = fs::read_to_string(r.root_dir().join(ranks))
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        output.sort();
        assert_eq!(output, ["0", "1"]);
    }
}

#[test]
fn batch_arguments_preserve_words_and_shebang_is_required() {
    let r = TestRuntime::new();
    let script = r.root_dir().join("args.sh");
    fs::write(
        &script,
        "#!/bin/sh\nprintf '%s|%s' \"$1\" \"$2\" > arguments\n",
    )
    .unwrap();
    let id = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        script.to_str().unwrap(),
        "a b",
        "-x",
    ]);
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        fs::read_to_string(r.root_dir().join("arguments")).unwrap(),
        "a b|-x"
    );
    fs::write(&script, "echo invalid\n").unwrap();
    let output = r.run_output(&["sbatch", "-t", "1", script.to_str().unwrap()]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("shebang"));
}

#[test]
fn begin_offsets_use_seconds_and_explicit_units() {
    let r = TestRuntime::new();
    for (offset, seconds) in [
        ("now+60", 60),
        ("now+1hour", 3600),
        ("now+2minutes", 120),
        ("now+1day", 86400),
        ("now+1week", 604800),
    ] {
        let id = r.submit_batch(&[
            "sbatch",
            "-t",
            "1",
            "--parsable",
            "--begin",
            offset,
            "--wrap",
            "true",
        ]);
        let db = rusqlite::Connection::open(r.root_dir().join("lib/state.db")).unwrap();
        let delta: i64 = db
            .query_row(
                "SELECT begin_time-submit_time FROM jobs WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            (seconds - 1..=seconds + 1).contains(&delta),
            "{offset}: {delta}"
        );
        r.run_checked(&["scancel", &id.to_string()]);
    }
}

#[test]
fn slurm_control_forms_and_multiple_cancel_ids_work() {
    let r = TestRuntime::new();
    let one = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--begin",
        "now+1hour",
        "--wrap",
        "true",
    ]);
    let two = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--begin",
        "now+1hour",
        "--wrap",
        "true",
    ]);
    r.run_checked(&["scontrol", "hold", &one.to_string()]);
    r.run_checked(&["scontrol", "update", &format!("JobId={one}"), "TimeLimit=5"]);
    assert!(r.scontrol_show_job(one).contains("TimeLimit=00:05:00"));
    r.run_checked(&["scontrol", "release", &one.to_string()]);
    let output = r.run_output(&["scontrol", "update", &format!("JobId={one}"), "Priority=-1"]);
    assert!(!output.status.success(), "{output:?}");
    assert!(
        !r.run_output(&["scontrol", "hold", "job", &one.to_string()])
            .status
            .success()
    );
    r.run_checked(&["scancel", &one.to_string(), &two.to_string()]);
    for id in [one, two] {
        r.wait_for_job_state(id, "CANCELLED");
    }
}

#[test]
fn query_short_flags_and_gpu_partition_do_not_change_resource_requests() {
    let r = TestRuntime::new();
    let id = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "-p",
        "gpu",
        "--wrap",
        "true",
    ]);
    r.wait_for_job_state(id, "COMPLETED");
    assert!(r.scontrol_show_job(id).contains("ReqGRES=(null)"));
    assert!(r.run_checked(&["squeue", "-h", "--all"]).is_empty());
    assert!(!r.run_checked(&["sinfo", "-h"]).contains("PARTITION"));
    assert!(
        r.run_checked(&["sacct", "-j", &id.to_string(), "-pn", "-o", "JobID"])
            .ends_with('|')
    );
    let output = r.run_checked(&[
        "srun",
        "-t",
        "1",
        "-n",
        "2",
        "-l",
        "sh",
        "-c",
        "echo rank-$SLURM_PROCID",
    ]);
    assert!(
        output.contains("0: rank-0") && output.contains("1: rank-1"),
        "{output}"
    );
}

#[test]
fn srun_returns_the_highest_task_exit_status() {
    let r = TestRuntime::new();
    let output = r.run_output(&[
        "srun",
        "-t",
        "1",
        "-n",
        "3",
        "sh",
        "-c",
        "exit $((SLURM_PROCID+1))",
    ]);
    assert_eq!(output.status.code(), Some(3));
}

#[test]
fn environment_options_and_percent_formats_use_the_documented_meanings() {
    let r = TestRuntime::new();
    let output = r
        .command()
        .args([
            "sbatch",
            "--parsable",
            "--begin=now+1hour",
            "--wrap",
            "true",
        ])
        .env("SBATCH_TIMELIMIT", "2")
        .env("SBATCH_MEM_PER_NODE", "1024")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let id: i64 = String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let info = r.scontrol_show_job(id);
    assert!(
        info.contains("TimeLimit=00:02:00") && info.contains("ReqMem=1024MB"),
        "{info}"
    );
    let output = r
        .command()
        .args(["squeue", "-h", "-j", &id.to_string()])
        .env("SQUEUE_FORMAT", "%i|%T")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        format!("{id}|PENDING")
    );
    let output = r
        .command()
        .args([
            "srun",
            "-t",
            "1",
            "-l",
            "sh",
            "-c",
            "echo rank-$SLURM_PROCID",
        ])
        .env("SLURM_NTASKS", "2")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains("0: rank-0") && text.contains("1: rank-1"),
        "{text}"
    );
    for (command, key, value) in [
        ("srun", "SLURM_CPU_BIND", "cores"),
        ("sbatch", "SBATCH_ACCOUNT", "unsupported"),
        ("squeue", "SQUEUE_SORT", "-unsupported"),
    ] {
        let args = match command {
            "srun" => vec![command, "-t", "1", "true"],
            "sbatch" => vec![command, "-t", "1", "--wrap", "true"],
            _ => vec![command],
        };
        let output = r.command().args(args).env(key, value).output().unwrap();
        assert!(!output.status.success(), "{key}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(if key == "SQUEUE_SORT" {
                "sort"
            } else {
                key
            }),
            "{output:?}"
        );
    }
    assert!(!r.run_output(&["squeue", "-o", "%.10i"]).status.success());
    let literal = r.run_checked(&["squeue", "-h", "-j", &id.to_string(), "-o", "literal %% %T"]);
    assert_eq!(literal, "literal % PENDING");
    r.run_checked(&["scancel", &id.to_string()]);
}

#[test]
fn day_time_formats_and_exclusive_allocations_keep_their_meaning() {
    let r = TestRuntime::with_env(&[
        ("MSLOTD_CPU_COUNT", "4"),
        ("MSLOTD_GPU_COUNT", "2"),
        ("MSLOTD_GPU_MODEL", "Probe-GPU"),
    ]);
    for (time, expected) in [("1-2", "1-02:00:00"), ("1-2:03", "1-02:03:00")] {
        let id = r.submit_batch(&[
            "sbatch",
            "-t",
            time,
            "--parsable",
            "--begin=now+1hour",
            "--wrap",
            "true",
        ]);
        assert!(
            r.scontrol_show_job(id)
                .contains(&format!("TimeLimit={expected}"))
        );
        r.run_checked(&["scancel", &id.to_string()]);
    }
    let id = r.submit_batch(&[
        "sbatch",
        "-t",
        "1",
        "--parsable",
        "--exclusive",
        "--wrap",
        "sleep 60",
    ]);
    r.wait_for_job_state(id, "RUNNING");
    let tres = r.run_checked(&[
        "sacct",
        "-j",
        &id.to_string(),
        "-Pn",
        "-o",
        "AllocCPUS,AllocTRES",
    ]);
    assert!(tres.contains("4|cpu=4,mem=512M,node=1"), "{tres}");
    assert!(
        r.run_checked(&["sinfo", "-p", "gpu", "-h", "-o", "%G"])
            .contains("gpu:Probe-GPU:2")
    );
    assert!(
        r.run_checked(&["sinfo", "-p", "gpu", "-h", "-O", "GresUsed"])
            .contains("gpu:Probe-GPU:0(IDX:")
    );
    r.run_checked(&["scancel", &id.to_string()]);
    r.wait_for_job_state(id, "CANCELLED");
    let output = r
        .command()
        .args([
            "sacct",
            "-j",
            &id.to_string(),
            "-Pn",
            "-o",
            "AllocCPUS,AllocTRES",
        ])
        .env("MSLOTD_CPU_COUNT", "8")
        .env("MSLOTD_GPU_COUNT", "4")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("4|cpu=4,mem=512M,node=1"),
        "{output:?}"
    );
}

#[test]
fn rank_zero_input_is_an_explicit_supported_route() {
    use std::io::Write;
    use std::process::Stdio;
    let r = TestRuntime::new();
    let mut child = r
        .command()
        .args([
            "srun",
            "-t",
            "1",
            "-n",
            "2",
            "--input=0",
            "sh",
            "-c",
            "if [ $SLURM_PROCID = 0 ]; then read x; echo input-$x; else echo other; fi",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"hello\n").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains("input-hello") && text.contains("other"),
        "{text}"
    );
}

#[test]
fn allocation_steps_use_the_callers_directory_and_nested_salloc_is_independent() {
    let r = TestRuntime::with_env(&[("MSLOTD_CPU_COUNT", "4")]);
    let bin = env!("CARGO_BIN_EXE_mslotd");
    let command = format!(
        "set -e; mkdir inner; cd inner; '{bin}' srun -n1 pwd > ../pwd; '{bin}' salloc -t 1 sh -c 'echo nested > ../nested'"
    );
    r.run_checked(&["salloc", "-t", "1", "-n", "2", "sh", "-c", &command]);
    assert_eq!(
        fs::read_to_string(r.root_dir().join("pwd")).unwrap().trim(),
        r.root_dir().join("inner").to_str().unwrap()
    );
    assert_eq!(
        fs::read_to_string(r.root_dir().join("nested")).unwrap(),
        "nested\n"
    );
    let db = rusqlite::Connection::open(r.root_dir().join("lib/state.db")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM jobs WHERE parent_job_id IS NULL",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
    // The daemon records the allocation's end a few milliseconds after the
    // salloc client returns (cgroup collection happens before the final row
    // update), so wait bounded for the release instead of reading instantly.
    r.wait_for_condition(|| {
        db.query_row("SELECT count(*) FROM jobs WHERE reserved=1", [], |row| {
            row.get::<_, i64>(0)
        })
        .is_ok_and(|reserved| reserved == 0)
    });
}

#[test]
fn user_identity_and_salloc_exit_codes_come_from_their_actual_context() {
    let r = TestRuntime::new();
    let output = r
        .command()
        .args(["srun", "-t", "1", "true"])
        .env("SLURM_JOB_ID", "999999")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("allocation 999999 is not running"));
    let id = r.submit_batch(&["sbatch", "-t", "1", "--parsable", "--wrap", "true"]);
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        r.run_checked(&["sacct", "-j", &id.to_string(), "-Pn", "-o", "User"]),
        helpers::user_name()
    );
    for (command, code) in [("srun", 130), ("salloc", 0)] {
        let output = r.run_output(&[command, "-t", "1", "sh", "-c", "kill -INT $$"]);
        assert_eq!(output.status.code(), Some(code), "{command}: {output:?}");
    }
    let output = r.run_output(&["salloc", "-t", "1", "sh", "-c", "exit 7"]);
    assert_eq!(output.status.code(), Some(7));
}

#[test]
fn srun_output_also_redirects_stderr_unless_error_is_explicit() {
    let r = TestRuntime::new();
    let output = r.run_output(&[
        "srun",
        "-t1",
        "-o",
        "both-%j",
        "sh",
        "-c",
        "echo out; echo err >&2",
    ]);
    assert!(output.status.success(), "{output:?}");
    assert!(
        output.stdout.is_empty() && output.stderr.is_empty(),
        "{output:?}"
    );
    assert_eq!(
        fs::read_to_string(r.root_dir().join("both-1")).unwrap(),
        "out\nerr\n"
    );
    let output = r.run_output(&[
        "srun",
        "-t1",
        "-o",
        "stdout-only",
        "-e",
        "all",
        "sh",
        "-c",
        "echo out; echo err >&2",
    ]);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        fs::read_to_string(r.root_dir().join("stdout-only")).unwrap(),
        "out\n"
    );
    assert_eq!(output.stderr, b"err\n");
}

#[test]
fn batch_script_lookup_uses_chdir_then_path() {
    let r = TestRuntime::new();
    fs::create_dir(r.root_dir().join("batchdir")).unwrap();
    fs::write(
        r.root_dir().join("job.sh"),
        "#!/bin/sh\necho WRONG > selected\n",
    )
    .unwrap();
    fs::write(
        r.root_dir().join("batchdir/job.sh"),
        "#!/bin/sh\necho correct > selected\n",
    )
    .unwrap();
    let id = r.submit_batch(&["sbatch", "-t1", "--parsable", "-D", "batchdir", "job.sh"]);
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        fs::read_to_string(r.root_dir().join("batchdir/selected")).unwrap(),
        "correct\n"
    );
    assert!(!r.root_dir().join("selected").exists());
    fs::write(
        r.root_dir().join("batchdir/path-job.sh"),
        "#!/bin/sh\necho path > from-path\n",
    )
    .unwrap();
    let output = r
        .command()
        .args(["sbatch", "-t1", "--parsable", "path-job.sh"])
        .env(
            "PATH",
            format!(
                "{}:{}",
                r.root_dir().join("batchdir").display(),
                std::env::var("PATH").unwrap()
            ),
        )
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let id = String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse::<i64>()
        .unwrap();
    r.wait_for_job_state(id, "COMPLETED");
    assert_eq!(
        fs::read_to_string(r.root_dir().join("from-path")).unwrap(),
        "path\n"
    );
}

#[test]
fn execution_errors_and_time_rounding_follow_slurm() {
    let r = TestRuntime::new();
    for (command, code) in [("srun", 2), ("salloc", 1)] {
        let output = r.run_output(&[command, "-t1", "/nonexistent-mslotd-r27-command"]);
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("exec failed"));
    }
    let id = r.submit_batch(&[
        "sbatch",
        "-t",
        "00:00:01",
        "--parsable",
        "--begin=now+1hour",
        "--wrap",
        "true",
    ]);
    assert!(r.scontrol_show_job(id).contains("TimeLimit=00:01:00"));
    r.run_checked(&["scancel", &id.to_string()]);
}

#[test]
fn unsupported_output_patterns_are_rejected_after_header_merge() {
    let r = TestRuntime::new();
    let script = r.root_dir().join("pattern.sh");
    fs::write(&script, "#!/bin/sh\n#SBATCH --output=task-%t.out\ntrue\n").unwrap();
    let output = r.run_output(&["sbatch", "-t1", script.to_str().unwrap()]);
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unsupported output filename pattern")
    );
}

#[test]
fn salloc_defaults_use_the_registered_shell_and_interactive_name() {
    use std::io::Write;
    use std::process::Stdio;
    let r = TestRuntime::new();
    let shell = unsafe {
        let entry = nix::libc::getpwuid(nix::libc::geteuid());
        std::ffi::CStr::from_ptr((*entry).pw_shell)
            .to_string_lossy()
            .into_owned()
    };
    let mut child = r
        .command()
        .args(["salloc", "-t1"])
        .env("SHELL", "/bin/false")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"printf '%s|%s' \"$0\" \"$SLURM_JOB_NAME\"; exit 7\n")
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(7), "{output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("{shell}|interactive")
    );
    let output = r.run_checked(&["salloc", "-t1", "sh", "-c", "echo $SLURM_JOB_NAME"]);
    assert_eq!(output, "interactive");
}
