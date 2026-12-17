# Supported commands and inputs

mslotd supports the subset below. Other command options, field names, format
codes, and unsupported combinations return an error. It does not implement the
whole Slurm command set. Top-level `-t` is required and is a scheduling estimate;
it never kills a job. Actual CPU, memory, and GPU usage is not enforced.

## Commands

| Command | Accepted options |
| --- | --- |
| `mslotd sbatch`, `mslotd srun`, `mslotd salloc` | `-J/--job-name`, `-p/--partition`, `-c/--cpus-per-task`, `-n/--ntasks`, `--mem`, `-t/--time`, `-G/--gpus`, `-D/--chdir`, `-C/--constraint` |
| `mslotd sbatch` | Script and arguments, `--wrap`, `-o/--output`, `-e/--error`, `--open-mode`, `--export`, `--export-file`, `--begin`, `--exclusive`, `--requeue`, `--no-requeue`, `-d/--dependency`, `-a/--array`, `--parsable`, `-W/--wait` |
| `mslotd srun` | Command and arguments, `--exact`, `--overlap`, `-i/--input=all\|0\|none`, `-o/--output`, `-e/--error`, `--pty`, `-l/--label`, `-u/--unbuffered` |
| `mslotd salloc` | Command and arguments, or the registered interactive shell |
| `mslotd squeue` | `-n/--name`, `-a/--all`, `-t/--states`, `-j/--jobs`, `-u/--user`, `-p/--partition`, `-o/--format`, `-O/--Format`, `-S/--sort`, `-l/--long`, `--start`, `-r/--array`, `-h/--noheader` |
| `mslotd sacct` | `-X/--allocations`, `-j/--jobs`, `-s/--state`, `-S/--starttime`, `-E/--endtime`, `-u/--user`, `-r/--partition`, `-o/--format`, `-p/--parsable`, `-P/--parsable2`, `-n/--noheader` |
| `mslotd sinfo` | `-p/--partition`, `-N/--Node`, `-l/--long`, `-o/--format`, `-O/--Format`, `-h/--noheader`, `-R/--list-reasons` |
| `mslotd scancel` | One or more job IDs, `-s/--signal`, `-b/--batch`, `-f/--full` |
| `mslotd scontrol` | `show job ID`, `hold ID`, `release ID`, `update JobId=ID JobName=...\|Partition=...\|TimeLimit=...\|Priority=...` |

All commands accept `--help`. `mslotd squeue -h` and `mslotd sinfo -h` suppress headings.
Batch headers use the same option definitions as the CLI. A script operand is
required unless `--wrap` is supplied. Width and alignment modifiers are rejected.

## Values and formats

- `-c` accepts positive CPU counts with up to three decimal places. This is an
  mslotd extension. For example, `-n 3 -c 0.5` reserves 1.5 CPUs and exports
  `SLURM_CPUS_PER_TASK=0.5`. CPU totals in reports and job environment
  variables can also be fractional. Machine capacity remains a whole number.
- Task count and total memory must be positive integers. GPUs
  are a nonnegative integer. Memory accepts K, M, G, and T units. GPUs require a
  configured GPU partition. `mslotd sbatch --exclusive` reserves all CPUs and, in a GPU partition, all GPUs.
- `-t` accepts minutes, `minutes:seconds`, `hours:minutes:seconds`, and
  `days-hours[:minutes[:seconds]]`. Seconds round up to whole minutes.
- `--begin` accepts local `YYYY-MM-DD`, `YYYY-MM-DDTHH:MM:SS`,
  `YYYY-MM-DD HH:MM:SS`, `now`, and `now+N` with optional second, minute, hour,
  day, or week units. Bare N means seconds. Accounting time filters accept the
  same date and timestamp forms and `now`.
  `SLURM_TIME_FORMAT` accepts `standard` only.
- Dependencies accept `after`, `afterok`, `afterany`, `afternotok`, and
  `singleton`. Bare array IDs cover all elements. `array_index` selects one
  element; `parent.step` selects an execution step.
- Output patterns accept `%%`, `%j`, `%A`, `%a`, `%x`, `%u`, and `%N`.
- `--export` accepts ALL, NIL, names, and assignments. Names retain HOME and PATH. USER and LOGNAME are supplied from passwd when absent.
  NONE, numeric export-file descriptors, and filename stdin are rejected.
- Steps inherit memory and GPUs. Explicit step `--mem` and `-G` overrides are
  rejected. `--exact` or explicit `-c` reserves N × C CPUs inside the allocation;
  `--overlap` permits sharing. Default steps wait for all allocation CPUs.
- `--pty` and `--unbuffered` require one task and an inherited terminal. Output
  pipes and files do not gain a new PTY. `--label` remains available with pipes.
- Queue percent codes are `%i %P %j %u %t %T %M %l %D %C %m %r %S %N %R`.
  Named fields are JobID, Partition, Name, UserName, StateCompact, TimeUsed,
  TimeLimit, NumTasks, NumCPUs, MinMemory, StartTime, State, NumNodes, Reason,
  and NodeList.
- Node percent codes are `%P %N %t %T %a %s %r %h %g %i %l %D %f %G %c %m`.
  Named fields are Partition, NodeHost, NodeList, StateCompact, StateLong, Features, Available, Size,
  Root, OverSubscribe, Groups, Reservation, Time, Nodes, CPUs, Memory, AllocMem,
  GresUsed, and Gres.
- Accounting fields are JobID, ArrayJobID, ArrayTaskID, JobName, Partition, User,
  Account, State, Reason, ExitCode, Elapsed, AllocCPUS, ReqMem, ReqTRES, AllocTRES,
  NodeList, Submit, Start, End, WorkDir, BatchFlag, and MaxRSS.
- MaxRSS is the maximum over one-second samples of the summed resident set size
  of the job's processes. A job that ends before the first sample instead
  records the peak of its direct task children, which on macOS includes the
  descendants that child reaped. Peaks shorter than the one-second sampling may
  be missed, and processes running as another user (under `sudo`, such as
  `top`) are not counted. Shared pages such as libraries are counted once per
  process that maps them, so the value leans slightly high.

Supported command-prefixed environment inputs use the same parsers and values.
Documented inputs for unsupported options are rejected. Unknown environment names
are ignored. `SQUEUE_FORMAT`, `SQUEUE_FORMAT2`, `SINFO_FORMAT`, and `SACCT_FORMAT`
accept the corresponding supported field forms above.
