mod helpers;
use helpers::TestRuntime;
use std::fs;

fn job_dir_count(r: &TestRuntime) -> usize {
    fs::read_dir(r.root_dir().join("lib/jobs"))
        .map(|entries| entries.count())
        .unwrap_or(0)
}

#[test]
fn missing_chdir_is_rejected_for_every_submission_command() {
    let r = TestRuntime::new();
    let missing = r.root_dir().join("missing-workdir");
    let output = r.root_dir().join("output");
    let missing_text = missing.to_str().unwrap();
    let output_text = output.to_str().unwrap();
    for args in [
        vec!["sbatch", "-t1", "--wrap", "true", "-D", missing_text],
        vec![
            "sbatch",
            "-t1",
            "--wrap",
            "true",
            "-D",
            missing_text,
            "-o",
            output_text,
        ],
        vec!["srun", "-t1", "-D", missing_text, "true"],
        vec!["salloc", "-t1", "-D", missing_text, "true"],
    ] {
        let result = r.run_output(&args);
        assert!(!result.status.success(), "{args:?}: {result:?}");
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains("-D/--chdir"), "{error}");
        assert!(
            error.contains("working directory does not exist"),
            "{error}"
        );
        assert!(error.contains(missing_text), "{error}");
        assert!(!missing.exists(), "{args:?}");
    }
    assert!(r.sacct_lines("JobID").is_empty());
}

#[test]
fn missing_output_directory_is_rejected_without_creating_it() {
    let r = TestRuntime::new();
    let missing = r.root_dir().join("missing-output");
    let output = missing.join("job.out");
    let missing_text = missing.to_str().unwrap();
    let output_text = output.to_str().unwrap();
    let before = job_dir_count(&r);
    for (option, args) in [
        (
            "-o/--output",
            vec![
                "sbatch",
                "-t1",
                "--parsable",
                "-o",
                output_text,
                "--wrap",
                "true",
            ],
        ),
        (
            "-e/--error",
            vec![
                "sbatch",
                "-t1",
                "--parsable",
                "-e",
                output_text,
                "--wrap",
                "true",
            ],
        ),
        (
            "-o/--output",
            vec!["srun", "-t1", "-o", output_text, "true"],
        ),
    ] {
        let result = r.run_output(&args);
        assert!(!result.status.success(), "{args:?}: {result:?}");
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains(option), "{error}");
        assert!(error.contains("output directory does not exist"), "{error}");
        assert!(error.contains(missing_text), "{error}");
        assert!(!missing.exists(), "{args:?}");
    }
    assert_eq!(job_dir_count(&r), before);
    assert!(r.sacct_lines("JobID").is_empty());
}

#[test]
fn srun_rejects_missing_substituted_output_parents() {
    let r = TestRuntime::new();
    let pattern = r.root_dir().join("missing-%j");
    let pattern_text = pattern.to_str().unwrap();
    let before = job_dir_count(&r);
    for (option, args) in [
        (
            "-o/--output",
            vec!["srun", "-t1", "-o", &format!("{pattern_text}/out"), "true"],
        ),
        (
            "-e/--error",
            vec!["srun", "-t1", "-e", &format!("{pattern_text}/err"), "true"],
        ),
    ] {
        let result = r.run_output(&args);
        assert!(!result.status.success(), "{args:?}: {result:?}");
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains(option), "{error}");
        assert!(error.contains("output directory does not exist"), "{error}");
        assert!(error.contains("missing-"), "{error}");
    }
    assert_eq!(job_dir_count(&r), before);
    assert!(r.sacct_lines("JobID").is_empty());
}

#[test]
fn array_output_parents_are_checked_per_task_and_leave_no_job_dirs() {
    let r = TestRuntime::new();
    let root = r.root_dir();
    fs::create_dir(root.join("arr-0")).unwrap();
    let before = job_dir_count(&r);
    let result = r.run_output(&[
        "sbatch",
        "-t1",
        "--parsable",
        "--array",
        "0-1",
        "-o",
        root.join("arr-%a/out").to_str().unwrap(),
        "--wrap",
        "true",
    ]);
    assert!(!result.status.success(), "{result:?}");
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(error.contains("-o/--output"), "{error}");
    assert!(error.contains("output directory does not exist"), "{error}");
    assert!(!root.join("arr-1").exists());
    assert_eq!(job_dir_count(&r), before);
    assert!(r.sacct_lines("JobID").is_empty());
}

#[test]
fn step_output_parents_are_checked_before_the_step_is_created() {
    let r = TestRuntime::new();
    let pattern = r.root_dir().join("step-missing-%j");
    let bin = std::path::Path::new(env!("CARGO_BIN_EXE_mslotd"))
        .parent()
        .unwrap();
    let output = r
        .command()
        .env(
            "PATH",
            format!("{}:{}", bin.display(), std::env::var("PATH").unwrap()),
        )
        .args([
            "salloc",
            "-t1",
            "sh",
            "-c",
            &format!("mslotd srun -o '{}' true", pattern.join("out").display()),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success(), "{output:?}");
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("-o/--output"), "{error}");
    assert!(error.contains("output directory does not exist"), "{error}");
    assert!(error.contains("step-missing-"), "{error}");
}
