mod helpers;
use helpers::TestRuntime;

fn runtime(gpus: &str) -> TestRuntime {
    TestRuntime::with_env(&[
        ("MSLOTD_CPU_COUNT", "8"),
        ("MSLOTD_MEMORY_MB", "8192"),
        ("MSLOTD_GPU_COUNT", gpus),
        ("MSLOTD_GPU_MODEL", "Test-GPU"),
        ("MSLOTD_SHARDS_PER_GPU", "12"),
    ])
}

fn submit(r: &TestRuntime, gres: &str, command: &str) -> i64 {
    let wrap = format!("--wrap={command}");
    r.submit_batch(&["sbatch", "-t9", "-pgpu", gres, "--parsable", &wrap])
}

fn failure(r: &TestRuntime, args: &[&str]) -> String {
    let out = r.run_output(args);
    assert!(!out.status.success(), "accepted {args:?}");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn shard_jobs_share_a_gpu_and_whole_gpu_jobs_wait() {
    let r = runtime("1");
    let jobs = [0; 3].map(|_| submit(&r, "--gres=shard:4", "sleep 60"));
    for id in jobs {
        r.wait_for_job_state(id, "RUNNING");
        r.assert_job_details_contains(id, &["ReqGRES=shard:4", "gres/shard=4"]);
    }
    let fourth = submit(&r, "--gres=shard:1", "true");
    let whole = submit(&r, "--gres=gpu:1", "true");
    r.wait_for_job_state(fourth, "PENDING");
    r.wait_for_job_state(whole, "PENDING");
    let sinfo = |field| r.run_checked(&["sinfo", "-h", "-pgpu", "-O", field]);
    assert_eq!(
        sinfo("GresUsed").trim(),
        "gpu:Test-GPU:0(IDX:N/A),shard:12(12/12)"
    );
    assert_eq!(sinfo("Gres").trim(), "gpu:Test-GPU:1,shard:12");

    r.run_checked(&["scancel", &jobs[0].to_string()]);
    r.wait_for_job_state(fourth, "COMPLETED");
    r.wait_for_job_state(whole, "PENDING");
    for id in &jobs[1..] {
        r.run_checked(&["scancel", &id.to_string()]);
    }
    r.wait_for_job_state(whole, "COMPLETED");
}

#[test]
fn shard_reservations_survive_a_daemon_restart() {
    let mut r = runtime("1");
    let running = submit(&r, "--gres=shard:8", "sleep 60");
    r.wait_for_job_state(running, "RUNNING");
    r.restart_daemon();
    let waiting = submit(&r, "--gres=shard:5", "true");
    let fitting = submit(&r, "--gres=shard:4", "true");
    r.wait_for_job_state(fitting, "COMPLETED");
    r.wait_for_job_state(waiting, "PENDING");
    r.run_checked(&["scancel", &running.to_string()]);
    r.wait_for_job_state(waiting, "COMPLETED");
}

#[test]
fn shard_jobs_and_their_steps_see_the_shared_gpu() {
    let r = runtime("2");
    let blocker = submit(&r, "-G1", "sleep 60");
    r.wait_for_job_state(blocker, "RUNNING");
    let script = "echo $CUDA_VISIBLE_DEVICES/$SLURM_SHARDS_ON_NODE";
    let bin = env!("CARGO_BIN_EXE_mslotd");
    let nested = format!("{script}; {bin} srun sh -c '{script}'");
    let out = r.run_checked(&[
        "salloc",
        "-t1",
        "-pgpu",
        "--gres=shard:3",
        "sh",
        "-c",
        &nested,
    ]);
    assert_eq!(out.matches("1/3").count(), 2, "{out}");
    let out = r.run_checked(&[
        "srun",
        "-t1",
        "-pgpu",
        "--gres=shard:Test-GPU:2",
        "sh",
        "-c",
        script,
    ]);
    assert!(out.contains("1/2"), "{out}");
}

#[test]
fn gres_requests_are_validated() {
    let r = runtime("2");
    let sbatch = |gres: &[&str]| {
        let mut args = vec!["sbatch", "-t1", "-pgpu", "--wrap=true"];
        args.extend(gres);
        failure(&r, &args)
    };
    assert!(sbatch(&["--gres=shard:13"]).contains("available per GPU: 12"));
    assert!(sbatch(&["--gres=gpu:3"]).contains("requested GPUs: 3"));
    assert!(sbatch(&["--gres=gpu:H100:1"]).contains("does not match"));
    assert!(sbatch(&["--gres=shard:1", "-G1"]).contains("cannot be used with"));
    for gres in ["--gres=gpu:1,shard:1", "--gres=tpu:1", "--gres=shard:0.5"] {
        assert!(!sbatch(&[gres]).is_empty());
    }
    let cpu = failure(&r, &["sbatch", "-t1", "--gres=shard:1", "--wrap=true"]);
    assert!(cpu.contains("available per GPU: 0"), "{cpu}");
    let whole = submit(&r, "--gres=gpu:test-gpu:2", "true");
    r.assert_job_details_contains(whole, &["ReqGRES=gpu:2"]);
}

#[test]
fn shards_are_unavailable_until_their_count_is_known() {
    let r = TestRuntime::new();
    let error = failure(
        &r,
        &["sbatch", "-t1", "-pgpu", "--gres=shard:1", "--wrap=true"],
    );
    assert!(error.contains("MSLOTD_SHARDS_PER_GPU"), "{error}");
}
