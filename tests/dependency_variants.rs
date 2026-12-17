mod helpers;

use std::collections::HashSet;

use helpers::TestRuntime;

#[test]
fn after_dependency_releases_once_prerequisite_has_started() {
    let runtime = TestRuntime::new();

    let blocker_job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            "cpu",
            "--wrap",
            "while [ ! -e release-blocker ]; do sleep 0.05; done",
        ])
        .parse::<i64>()
        .expect("parse blocker job id");
    let blocker_state = runtime.wait_for_job_state(blocker_job_id, "RUNNING");
    assert_eq!(blocker_state, "RUNNING");

    let dependency = format!("after:{blocker_job_id}");
    let dependent_job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            "gpu",
            "--dependency",
            &dependency,
            "--wrap",
            "true",
        ])
        .parse::<i64>()
        .expect("parse dependent job id");

    let dependent_state = runtime.wait_for_job_state(dependent_job_id, "COMPLETED");
    assert_eq!(dependent_state, "COMPLETED");

    runtime.release("blocker");
    let blocker_final = runtime.wait_for_job_state(blocker_job_id, "COMPLETED");
    assert_eq!(blocker_final, "COMPLETED");
}

#[test]
fn afterany_dependency_releases_after_failure() {
    let runtime = TestRuntime::new();

    let failed_job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            "cpu",
            "--wrap",
            "exit 1",
        ])
        .parse::<i64>()
        .expect("parse failed job id");
    let dependency = format!("afterany:{failed_job_id}");
    let dependent_job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            "cpu",
            "--dependency",
            &dependency,
            "--wrap",
            "true",
        ])
        .parse::<i64>()
        .expect("parse dependent job id");

    let failed_state = runtime.wait_for_job_state(failed_job_id, "FAILED");
    assert_eq!(failed_state, "FAILED");
    let dependent_state = runtime.wait_for_job_state(dependent_job_id, "COMPLETED");
    assert_eq!(dependent_state, "COMPLETED");
}

#[test]
fn afternotok_dependency_requires_unsuccessful_prerequisite() {
    let runtime = TestRuntime::new();

    let failed_job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            "cpu",
            "--wrap",
            "exit 1",
        ])
        .parse::<i64>()
        .expect("parse failed job id");
    let dependency = format!("afternotok:{failed_job_id}");
    let dependent_job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            "cpu",
            "--dependency",
            &dependency,
            "--wrap",
            "true",
        ])
        .parse::<i64>()
        .expect("parse dependent job id");

    let failed_state = runtime.wait_for_job_state(failed_job_id, "FAILED");
    assert_eq!(failed_state, "FAILED");
    let dependent_state = runtime.wait_for_job_state(dependent_job_id, "COMPLETED");
    assert_eq!(dependent_state, "COMPLETED");
}

#[test]
fn singleton_dependency_waits_for_active_job_with_same_name() {
    let runtime = TestRuntime::new();

    let first_job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            "cpu",
            "--job-name",
            "singleton-case",
            "--wrap",
            "while [ ! -e release-blocker ]; do sleep 0.05; done",
        ])
        .parse::<i64>()
        .expect("parse first job id");
    let first_state = runtime.wait_for_job_state(first_job_id, "RUNNING");
    assert_eq!(first_state, "RUNNING");

    let second_job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            "gpu",
            "--job-name",
            "singleton-case",
            "--dependency",
            "singleton",
            "--wrap",
            "true",
        ])
        .parse::<i64>()
        .expect("parse second job id");

    let pending_state = runtime.wait_for_job_state(second_job_id, "PENDING");
    assert_eq!(pending_state, "PENDING");
    runtime.assert_job_state_stable(second_job_id, "PENDING");

    runtime.release("blocker");
    let first_final = runtime.wait_for_job_state(first_job_id, "COMPLETED");
    assert_eq!(first_final, "COMPLETED");
    let second_final = runtime.wait_for_job_state(second_job_id, "COMPLETED");
    assert_eq!(second_final, "COMPLETED");
}

#[test]
fn array_spec_supports_steps_and_mixed_segments() {
    let runtime = TestRuntime::new();

    let array_job_id = runtime
        .run_checked(&[
            "sbatch",
            "-t",
            "60",
            "--parsable",
            "--partition",
            "cpu",
            "--array",
            "1-5:2,8",
            "--wrap",
            "true",
        ])
        .parse::<i64>()
        .expect("parse array job id");

    runtime.wait_for_condition(|| {
        let tasks = array_task_ids(&runtime, array_job_id);
        tasks.len() == 4
            && tasks
                == HashSet::from([
                    format!("{array_job_id}_1"),
                    format!("{array_job_id}_3"),
                    format!("{array_job_id}_5"),
                    format!("{array_job_id}_8"),
                ])
    });
}

fn array_task_ids(runtime: &TestRuntime, array_job_id: i64) -> HashSet<String> {
    runtime
        .sacct_lines("JobID,State")
        .into_iter()
        .filter_map(|line| {
            let (job_id, _) = line.split_once('|')?;
            if !job_id.starts_with(&format!("{array_job_id}_")) {
                return None;
            }
            Some(job_id.to_string())
        })
        .collect()
}

#[test]
fn singleton_waits_only_for_earlier_jobs() {
    let r = TestRuntime::new();
    let first = r.submit_batch(&[
        "sbatch",
        "-t1",
        "--parsable",
        "-Jserial",
        "--dependency=singleton",
        "--begin=now+2seconds",
        "--wrap",
        "echo $SLURM_JOB_ID >> order",
    ]);
    let mut ids = vec![first];
    for _ in 0..2 {
        ids.push(r.submit_batch(&[
            "sbatch",
            "-t1",
            "--parsable",
            "-Jserial",
            "--dependency=singleton",
            "--wrap",
            "echo $SLURM_JOB_ID >> order",
        ]));
    }
    for &id in &ids {
        r.wait_for_job_state(id, "COMPLETED");
    }
    assert_eq!(
        std::fs::read_to_string(r.root_dir().join("order")).unwrap(),
        ids.iter().map(|id| format!("{id}\n")).collect::<String>()
    );
}
