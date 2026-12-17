mod helpers;

use helpers::TestRuntime;
use std::path::Path;

const HOLDER: &str = r#"my $n = 100 * 1024 * 1024;
my $s = "s" x $n;
substr($s, 0, 1) = "t";
my $deadline = time + ($ARGV[0] // 4);
while (time < $deadline) {
  for (my $i = 0; $i + 4096 <= $n; $i += 4096) { substr($s, $i, 1) = "x" }
  select(undef, undef, undef, 0.2);
}
"#;
const DAEMONIZE: &str = r#"use POSIX qw(setsid);
my $pid = fork();
die "fork: $!" unless defined $pid;
if (!$pid) {
  setsid() or die "setsid: $!";
  my $inner = fork();
  die "fork: $!" unless defined $inner;
  if (!$inner) { exec @ARGV }
  exit 0;
}
waitpid($pid, 0);
"#;

// A 1-second sampling peak means the fixture must keep its pages resident:
// macOS compresses untouched memory, so the holder rewrites each page.
fn fixtures(runtime: &TestRuntime) -> (String, String) {
    let root = runtime.root_dir();
    let holder = root.join("holder.pl");
    std::fs::write(&holder, HOLDER).unwrap();
    let daemonize = root.join("daemonize.pl");
    std::fs::write(&daemonize, DAEMONIZE).unwrap();
    (
        holder.display().to_string(),
        daemonize.display().to_string(),
    )
}

fn peak_rss_kb(runtime: &TestRuntime, job: i64) -> u64 {
    parse_peak_rss(&runtime.sacct_lines("JobID,MaxRSS"), job)
        .unwrap_or_else(|| panic!("job {job} has no MaxRSS row"))
}

fn parse_peak_rss(lines: &[String], job: i64) -> Option<u64> {
    let row = lines.iter().find(|line| {
        line.split_once('|')
            .is_some_and(|(id, _)| id.parse::<i64>() == Ok(job))
    })?;
    row.rsplit_once('|')?.1.strip_suffix('K')?.parse().ok()
}

const HOLDER_KB: u64 = 100 * 1024;

#[test]
fn two_concurrent_process_peaks_sum_into_max_rss() {
    let runtime = TestRuntime::new();
    let (holder, _) = fixtures(&runtime);
    let script = format!("perl {holder} 4 & perl {holder} 4 & wait");
    let id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", &script]);
    runtime.wait_for_job_state(id, "COMPLETED");
    let peak = peak_rss_kb(&runtime, id);
    assert!(
        peak >= 2 * HOLDER_KB * 9 / 10,
        "MaxRSS {peak}K must cover both ~100MiB processes, not one"
    );
}

#[test]
fn a_detached_orphan_that_outlives_its_parent_counts_toward_max_rss() {
    let runtime = TestRuntime::new();
    let (holder, daemonize) = fixtures(&runtime);
    let script = format!("perl {daemonize} perl {holder} 4; sleep 4");
    let id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", &script]);
    runtime.wait_for_job_state(id, "COMPLETED");
    let peak = peak_rss_kb(&runtime, id);
    assert!(
        peak >= HOLDER_KB * 9 / 10,
        "MaxRSS {peak}K must include the memory of the detached descendant"
    );
}

#[test]
fn a_short_job_still_records_max_rss_and_scontrol_shows_it() {
    let runtime = TestRuntime::new();
    let id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", "true"]);
    runtime.wait_for_job_state(id, "COMPLETED");
    let peak = peak_rss_kb(&runtime, id);
    assert!(peak > 0, "a job under one second still needs a MaxRSS");
    let details = runtime.scontrol_show_job(id);
    let shown = details
        .split_whitespace()
        .find_map(|word| word.strip_prefix("MaxRSS="))
        .unwrap_or_default();
    assert!(
        shown
            .strip_suffix('K')
            .is_some_and(|kb| kb.parse::<u64>() == Ok(peak)),
        "scontrol must mirror the recorded {peak}K, saw {shown:?}:\n{details}"
    );
}

#[test]
fn a_step_records_its_own_peak_without_the_parent_absorbing_it() {
    let runtime = TestRuntime::new();
    let bin = Path::new(env!("CARGO_BIN_EXE_mslotd"))
        .display()
        .to_string();
    let (holder, _) = fixtures(&runtime);
    let script = format!("'{bin}' srun perl {holder} 4");
    let id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", &script]);
    runtime.wait_for_job_state(id, "COMPLETED");
    let lines = runtime.sacct_lines("JobID,State,MaxRSS");
    let step = lines
        .iter()
        .find(|line| line.starts_with(&format!("{id}.")))
        .unwrap_or_else(|| panic!("no step row for job {id}: {lines:?}"));
    let step_peak: u64 = step
        .rsplit_once('|')
        .and_then(|(_, value)| value.strip_suffix('K')?.parse().ok())
        .unwrap_or_else(|| panic!("step row lacks a MaxRSS value: {step}"));
    let parent_peak = peak_rss_kb(&runtime, id);
    assert!(
        step_peak >= HOLDER_KB * 9 / 10,
        "the step's own ~100MiB process must land on the step row: {step}"
    );
    assert!(
        parent_peak > 0 && parent_peak < HOLDER_KB * 9 / 10,
        "the parent must keep its own small peak, not the step's: {parent_peak}K"
    );
}

// `top` is setuid root: reading its task info fails with EPERM, and it also
// reports no responsible process, so the scan drops it. A workload that
// execs a setuid binary between the scan and the read still meets the
// unreadable read, which must be skipped like a vanished process instead of
// discarding the whole sample. Either way the job's MaxRSS has to keep
// summing the readable holders.
#[cfg(target_os = "macos")]
#[test]
fn an_unreadable_setuid_process_does_not_sink_the_sample() {
    let runtime = TestRuntime::new();
    let (holder, _) = fixtures(&runtime);
    let script = format!(
        "top -l 0 >/dev/null 2>&1 & T=$!; perl {holder} 5 & P1=$!; perl {holder} 5 & P2=$!; wait $P1; wait $P2; kill $T; wait"
    );
    let id = runtime.submit_batch(&["sbatch", "-t", "60", "--parsable", "--wrap", &script]);
    runtime.wait_for_job_state(id, "COMPLETED");
    let peak = peak_rss_kb(&runtime, id);
    assert!(
        peak >= 2 * HOLDER_KB * 9 / 10,
        "MaxRSS {peak}K must sum both ~100MiB processes: an unreadable process in \
         the job must not discard the samples"
    );
}
