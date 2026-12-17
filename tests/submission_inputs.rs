mod helpers;

use helpers::TestRuntime;
use std::fs;

#[test]
fn quoted_directives_preserve_values_and_cli_precedence() {
    let r = TestRuntime::new();
    let script = r.root_dir().join("script.sh");
    fs::write(&script, "#!/bin/sh\n#SBATCH -t 1\n#SBATCH -J \"日本 語\"\n#SBATCH -c 2\n#SBATCH -o \"file with spaces\"\n#SBATCH -e 'error path'\nprintf OK; printf ERR >&2\n").unwrap();
    let job = r.submit_batch(&["sbatch", "--parsable", script.to_str().unwrap()]);
    r.wait_for_job_state(job, "COMPLETED");
    assert!(
        r.run_checked(&["scontrol", "show", "job", &job.to_string()])
            .contains("JobName=日本 語")
    );
    assert_eq!(
        fs::read_to_string(r.root_dir().join("file with spaces")).unwrap(),
        "OK"
    );
    assert_eq!(
        fs::read_to_string(r.root_dir().join("error path")).unwrap(),
        "ERR"
    );
    let job = r.submit_batch(&[
        "sbatch",
        "--parsable",
        "-J",
        "CLI 名",
        "-c",
        "1",
        script.to_str().unwrap(),
    ]);
    r.wait_for_job_state(job, "COMPLETED");
    let info = r.run_checked(&["scontrol", "show", "job", &job.to_string()]);
    assert!(info.contains("JobName=CLI 名"), "{info}");
    assert!(info.contains("CPUs/Task=1"), "{info}");
}

#[test]
fn malformed_directives_and_zero_resources_are_rejected_before_submission() {
    let r = TestRuntime::new();
    for command in ["sbatch", "srun", "salloc"] {
        for flag in ["-n", "-c", "--mem"] {
            let mut args = vec![command, "-t", "1", flag, "0"];
            if command == "sbatch" {
                args.push("--wrap");
            }
            args.push("true");
            let output = r.run_output(&args);
            assert!(!output.status.success(), "{args:?}");
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("must be positive"),
                "{output:?}"
            );
            assert!(output.stdout.is_empty(), "{output:?}");
        }
    }
    let script = r.root_dir().join("bad.sh");
    for directive in [
        "-J \"unclosed",
        "-J name surplus",
        "--exclusive surplus",
        "--unknown=value",
        "-n 0",
        "-c 0",
        "--mem 0",
        "--array 1-2%0",
    ] {
        fs::write(
            &script,
            format!("#!/bin/sh\n#SBATCH -t 1\n#SBATCH {directive}\ntrue\n"),
        )
        .unwrap();
        let output = r.run_output(&["sbatch", script.to_str().unwrap()]);
        assert!(!output.status.success(), "{directive}: {output:?}");
        assert!(output.stdout.is_empty());
    }
    let output = r.run_output(&["sbatch", "-t", "1", "--array", "1-2%0", "--wrap", "true"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("array limit must be positive"));
    assert!(
        r.run_checked(&["squeue", "--states=all", "--noheader"])
            .is_empty()
    );
}

#[test]
fn headers_share_cli_options_and_preserve_explicit_precedence() {
    let r = TestRuntime::new();
    let script = r.root_dir().join("header.sh");
    fs::write(&script, "#!/bin/sh\n#SBATCH -t1\n#SBATCH -n2 -c2 -Jtrain\n#SBATCH --open-mode=append\n#SBATCH --parsable --wait\n#SBATCH --exclusive\n#SBATCH -o results\necho $SLURM_PROCID\n").unwrap();
    fs::write(r.root_dir().join("results"), "before\n").unwrap();
    let output = r
        .command()
        .args(["sbatch", script.to_str().unwrap()])
        .env("SBATCH_JOB_NAME", "from-env")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let id = String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse::<i64>()
        .unwrap();
    let info = r.run_checked(&["scontrol", "show", "job", &id.to_string()]);
    for expected in [
        "JobName=from-env",
        "NumTasks=2",
        "CPUs/Task=2",
        "Exclusive=Yes",
        "TimeLimit=00:01:00",
    ] {
        assert!(info.contains(expected), "{info}");
    }
    let text = fs::read_to_string(r.root_dir().join("results")).unwrap();
    assert!(
        text.starts_with("before\n") && text.contains("0\n") && !text.contains("1\n"),
        "{text}"
    );
    let output = r
        .command()
        .args([
            "sbatch",
            "-Jcli",
            "-n1",
            "-c1",
            "--open-mode=truncate",
            script.to_str().unwrap(),
        ])
        .env("SBATCH_JOB_NAME", "from-env")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let id = String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse::<i64>()
        .unwrap();
    let info = r.run_checked(&["scontrol", "show", "job", &id.to_string()]);
    for expected in ["JobName=cli", "NumTasks=1", "CPUs/Task=1", "Exclusive=Yes"] {
        assert!(info.contains(expected), "{info}");
    }
    assert_eq!(
        fs::read_to_string(r.root_dir().join("results")).unwrap(),
        "0\n"
    );
}

#[test]
fn directive_errors_include_script_line_and_option() {
    let r = TestRuntime::new();
    let script = r.root_dir().join("invalid.sh");
    for option in [
        "--nodes=1",
        "--mail-type=END",
        "--account=lab",
        "--wrap=true",
        "-cwrong",
        "-c abc",
        "-Jname surplus",
        "-J \"unclosed",
    ] {
        fs::write(
            &script,
            format!("#!/bin/sh\n#SBATCH -t1\n#SBATCH {option}\ntrue\n"),
        )
        .unwrap();
        let output = r.run_output(&["sbatch", script.to_str().unwrap()]);
        assert!(!output.status.success(), "{option}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains(&format!("{}:3:", script.display())) && error.contains(option),
            "{error}"
        );
        assert_eq!(error.lines().count(), 1, "{error}");
        for advice in ["tip:", "Usage:", "For more information"] {
            assert!(!error.contains(advice), "{error}");
        }
        if ["--nodes=1", "--mail-type=END", "--account=lab"].contains(&option) {
            assert_eq!(
                error.trim(),
                format!(
                    "error: {}:3: unsupported #SBATCH option {option}",
                    script.display()
                )
            );
        }
        if ["-cwrong", "-c abc"].contains(&option) {
            assert!(error.contains("invalid digit found in string"), "{error}");
        }
    }
}

#[test]
fn explicit_false_environment_cancels_header_requeue_but_cli_can_enable_it() {
    let r = TestRuntime::new();
    let script = r.root_dir().join("requeue.sh");
    for cli in [false, true] {
        let attempts = if cli { "cli-attempts" } else { "env-attempts" };
        fs::write(
            &script,
            format!("#!/bin/sh\n#SBATCH -t1 --requeue\necho ATTEMPT >> {attempts}; exit 7\n"),
        )
        .unwrap();
        let mut command = r.command();
        command
            .args(["sbatch", "--parsable"])
            .env("SBATCH_REQUEUE", "false");
        if cli {
            command.arg("--requeue");
        }
        let output = command.arg(&script).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        let id: i64 = String::from_utf8(output.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        r.wait_for_job_state(id, "FAILED");
        let db = rusqlite::Connection::open(r.root_dir().join("lib/state.db")).unwrap();
        let row: (bool, u32) = db
            .query_row(
                "SELECT requeue,requeue_count FROM jobs WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, (cli, 0));
        assert_eq!(
            fs::read_to_string(r.root_dir().join(attempts))
                .unwrap()
                .lines()
                .count(),
            1
        );
    }
}

#[test]
fn exclusive_environment_accepts_the_empty_flag_value_and_rejects_boolean_strings() {
    let r = TestRuntime::new();
    for value in ["0", "false", "yes"] {
        let out = r
            .command()
            .args(["sbatch", "-t1", "--wrap=true"])
            .env("SBATCH_EXCLUSIVE", value)
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("requires an empty value"),
            "{out:?}"
        );
    }
    let out = r
        .command()
        .args([
            "sbatch",
            "-t1",
            "--parsable",
            "--begin=now+1hour",
            "--wrap=true",
        ])
        .env("SBATCH_EXCLUSIVE", "")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let id = String::from_utf8(out.stdout).unwrap();
    assert!(
        r.run_checked(&["scontrol", "show", "job", id.trim()])
            .contains("Exclusive=Yes")
    );
    r.run_checked(&["scancel", id.trim()]);
}
