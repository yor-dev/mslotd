# mslotd

A personal job scheduler for one macOS or Linux machine, based on
[slotd](https://github.com/ymgaq/slotd).

Scheduling is by declaration: each job declares the CPUs, memory, and GPUs it
needs, and starts only when the declared amounts of running jobs plus its own
fit within the machine totals. Scheduling never looks at actual use, and
mslotd does not limit it; a job that declares one CPU and uses eight still
runs. There is no CPU affinity or memory enforcement. mslotd records each
job's peak memory, shown by `mslotd sacct -o MaxRSS`, so you can check your
declarations. Jobs inherit the submitting shell's umask and soft resource
limits; these existing limits can still restrict the program.

Invoke commands only as `mslotd <subcommand>`, including inside jobs. Options,
value formats, and job environment variables follow Slurm's meanings.
Unsupported options and combinations return errors.
Top-level jobs require `-t` as a scheduling estimate. It never kills a job.
As an extension to Slurm, `-c` accepts fractional CPU reservations. See the [supported commands](docs/slurm-compatibility.md) for the supported subset.

Defaults are one task, one CPU per task, 512 MiB, and zero GPUs. Task count,
CPUs per task, and memory must be positive. Requests larger than the machine
are rejected. `--mem=0` is currently unsupported.

For example, `mslotd sbatch -t 30 -c 0.5 train.sh` reserves half a CPU.
Two such jobs fit in one CPU slot. The job receives `SLURM_CPUS_PER_TASK=0.5`,
which an inner `mslotd srun` inherits. If a program requires an integer thread
count, set that separately. The reservation does not throttle CPU usage.

## Install

Requires Rust 1.91 or newer and Unix sockets.

```sh
cargo install --git https://github.com/yor-dev/mslotd --locked
mslotd service start
```

`mslotd service start` registers the installed binary as a login service and starts it. Running it again re-registers it; running jobs keep going.

## Update

```sh
mslotd update
```

`mslotd update` builds the latest version first, then replaces the installed binary and restarts the service. A failed build leaves everything unchanged, and running jobs keep going.

## Service

```sh
mslotd service stop
```

`mslotd service stop` stops the daemon and removes the login registration. On Linux, registration enables user linger when allowed; removing the service does not disable it.

Without systemd, as in most containers, the same commands work: `mslotd service start` runs the daemon in the background and restarts it if it exits. Its log is `daemon.log` in `MSLOTD_ROOT`. Nothing starts it after the container restarts, so add `mslotd service start` to the container's startup script. If the daemon should be the container's main process, run `mslotd daemon` instead.

## Use

```sh
mslotd sbatch -t 30 -c 2 --mem 4G train.sh
mslotd sbatch -t 30 --wrap 'python train.py --seed 4'
mslotd srun -t 5 -l -n 2 sh -c 'echo rank=$SLURM_PROCID'
mslotd salloc -t 30 -n 2
# Inside the allocation:
mslotd srun -n 1 hostname
exit
```

Provide your own scripts and programs. Batch scripts must start with a shebang,
such as `#!/bin/sh`. `mslotd sbatch job.sh arg1 'arg 2'` passes arguments to the script.
`--wrap` runs a command through `/bin/sh`.

For `mslotd sbatch` and `mslotd salloc`, `-n` reserves a task count. The batch script, command,
or allocation shell runs once. An inner `mslotd srun` uses the allocation's task count
unless `-n` selects another count that fits. Standalone `mslotd srun -n N` runs N tasks.
Standard input is broadcast to every `mslotd srun` task by default (`--input=all`).
Use `--input=none` for no input, or `--input=0` for rank zero only. Background
clients wait for foreground ownership before reading terminal input.

`#SBATCH` header lines use the same options and parser as `mslotd sbatch`, including
`-c2`, `-n2`, `-t1`, `-Jtrain`, and `--open-mode=append`. For example,
`#SBATCH -J "日本 語"` and `#SBATCH -o "file with spaces"` preserve quoted values.
Shell word quoting and escaping apply, without variable or command expansion.
Header syntax errors identify the script, line, and option; value validation errors name the option. Unknown Slurm options are rejected.
`--parsable` and `--wait` also work in headers; `--wrap` requires the CLI and
cannot be combined with a script. Use `--help` on the CLI.
CLI options override `SBATCH_*` environment
values, which override headers. Repeated header options use the last value.
For flag environment inputs, an empty value, `yes`, or a nonzero number enables
the flag. `SBATCH_EXCLUSIVE` accepts an empty value; policy strings and boolean
strings are rejected.

Every top-level `mslotd sbatch`, `mslotd srun`, and `mslotd salloc` needs a positive `-t` planned
duration. It helps scheduling and start estimates; **it does not terminate the
job when time expires**. Seconds in `-t` round up to whole minutes, as in Slurm.
Use `mslotd scancel` to stop a job. Steps inside an allocation
may omit `-t`. Inner `mslotd srun -n K` starts K tasks when their CPU request fits the allocation;
without `-n`, it uses the allocation's task count. `-c` selects CPUs per task.
By default, a step uses all allocation CPUs, and another step waits for them.
`--exact` (also implied by `-c`) uses only N × C CPUs, allowing steps to run
concurrently when they fit. `--overlap` shares resources with other steps.
Waiting steps can be interrupted or cancelled. Step `--mem` and `-G` overrides
remain unsupported; memory and GPUs otherwise inherit from the allocation.

```sh
mslotd squeue
mslotd squeue --start
mslotd sacct -j 42
mslotd sinfo
mslotd scontrol show job 42
mslotd scontrol hold 42
mslotd scontrol release 42
mslotd scontrol update JobId=42 TimeLimit=00:30:00
mslotd scancel 42
```

Task process creation errors, such as a vanished working directory, appear as
`LaunchFailed` with the cause in `mslotd scontrol show job` and the `mslotd sacct` Reason field. Interactive clients also print the cause to stderr.
`KeeperLost` identifies supervisor loss instead. A client stopped with `SIGSTOP` while its job is
starting is cancelled as `ClientStopped` and exits with that message after `SIGCONT`; Ctrl-Z keeps
its existing suspend/resume behavior. `KeeperLostOrphansUnconfirmed` means the job
lost both supervisors and recovery could not prove that every descendant is gone. The job's
reason in `mslotd scontrol show job`, `mslotd sacct -o Reason`, and `mslotd squeue -O Reason` (or `-o '%r'`)
shows it; the surviving processes are reported but never killed by identity guesswork.

Interactive commands support Ctrl-C, Ctrl-Z, `bg`, and `fg`. `mslotd salloc` starts
the user's registered default shell when no command is supplied. Exit that shell to release the allocation
and collect its remaining children. Clients allow 10 seconds to connect and
10 seconds for a response, separately for configuration lookup and submission.
After acceptance, waiting for resources has no such deadline. An accepted job
can reconnect after a daemon restart.

### Arrays and job IDs

```sh
array=$(mslotd sbatch -t 5 --parsable --array 0-9%2 --wrap 'echo task=$SLURM_ARRAY_TASK_ID')
mslotd sbatch -t 1 --dependency=afterok:$array --wrap 'echo array complete'
mslotd scontrol show job 460_5
mslotd scontrol hold 460
mslotd scontrol release 460
mslotd scontrol update JobId=460 TimeLimit=10
mslotd sacct -j 460_5
mslotd scancel 460_5
mslotd scancel 460
```

Replace example IDs with your submission's ID. `<array>_<index>` selects one
array element. The bare array ID selects the whole array in `mslotd scancel`,
`mslotd scontrol show|hold|release|update`, `mslotd sacct -j`, and `mslotd squeue -j`.
`mslotd squeue` shows active jobs by default. `--all` includes all partitions, not
finished jobs. `--states=all` adds jobs that finished within the last five minutes, like
Slurm's default `MinJobAge`; use `mslotd sacct` for older history. Without `-j`, `mslotd sacct` defaults to jobs in today's time window. `mslotd scontrol show` also includes finished elements.
`<parent>.<step>` identifies an allocation step.

Array concurrency limits such as `%2` must be positive; `%0` is rejected.
Dependencies on a bare array ID cover every element. `afterok` requires all to
succeed, `afterany` all to finish, `afternotok` all to finish with a failure,
and `after` all to start (cancellation also satisfies `after`). A reference such
as `afterok:460_5` selects one element.

Whole-array control operations report how many elements they skip.
If hold, release, or a pending-only update skips elements, the command returns
an error after changing the eligible elements. Hold, release, and updates to JobName, Partition, or Priority apply
only to pending elements. Cancellation and TimeLimit updates apply to unfinished
elements. If none qualify, the command fails. A single job or explicit element
keeps the usual error behavior. Whole-array cancellation starts with unstarted
elements, in reverse ID order. All changes finish before output is written, so a
closed output pipe does not interrupt the operation.

### Begin times

`--begin` accepts `YYYY-MM-DD`, `YYYY-MM-DDTHH:MM:SS`, or
`YYYY-MM-DD HH:MM:SS`, interpreted in the client's local timezone. Displays use
local time too; `TZ` can override the timezone for a client. Daylight-saving
ambiguities follow the system's `mktime` behavior.

`--begin=now+N` uses seconds by default. Units are `seconds`, `minutes`,
`hours`, `days`, and `weeks`; singular names also work. For example,
`--begin=now+60` delays one minute and `--begin=now+1hour` delays one hour.
Other Slurm time expressions that are not implemented return errors.

## Options

Shared resource options for `mslotd sbatch`, `mslotd srun`, and `mslotd salloc`:

| Option | Meaning |
| --- | --- |
| `-J`, `--job-name` | Job name |
| `-p`, `--partition` | Configured partition |
| `-c`, `--cpus-per-task` | Declared CPUs per task, in increments of 0.001 |
| `-n`, `--ntasks` | Task count for the allocation or `mslotd srun` step |
| `--mem` | Total declared memory, such as `512M` or `8G` |
| `-t`, `--time` | Planned duration; not an execution deadline |
| `-G`, `--gpus` | Total GPU slots; does not select a partition |
| `--gres` | `gpu:N` is the same as `-G N`; `shard:N` reserves N shards of one GPU that other jobs may share |
| `-D`, `--chdir` | Working directory |
| `-C`, `--constraint` | Required configured features |

Selecting `-p gpu` does not request a GPU. Use `-p gpu -G 1` to request one.
`-G` does not change the configured default partition. GPU slots select
`CUDA_VISIBLE_DEVICES`; they do not cap device memory or computation.
Without a GPU slot the variable is empty, which hides GPUs from CUDA programs.
Run `unset CUDA_VISIBLE_DEVICES` inside the job to use a GPU without reserving it.

`--gres=shard:N` lets jobs share a GPU, as in Slurm. By default each GPU has one
shard per GB of its memory, so `-p gpu --gres=shard:4` reads as "4 GB of a GPU" and
three such jobs fit on a 12 GB GPU. Set `MSLOTD_SHARDS_PER_GPU` to divide GPUs
differently. The shards of a job always come from one GPU, and a GPU is never shared
with a job that reserved it whole. Shards only limit how many jobs run together: a
job can still use more memory than it reserved, and all shards together can exceed
what is really free because the driver and display use some memory too.

Batch options:

| Option | Meaning |
| --- | --- |
| `--wrap COMMAND` | Inline shell command instead of a script file |
| `-o`, `--output` | Output file pattern; default `slurm-%j.out` |
| `-e`, `--error` | Separate stderr file; otherwise shares the output file |
| `--open-mode append\|truncate` | Output file mode |
| `-a`, `--array` | Index set or range, with optional `%K` concurrency limit |
| `-d`, `--dependency` | Dependency expression, such as `afterok:42` or `afterok:460_5` |
| `--nice[=N]` | Lower queue priority by N (0–2147483645). Bare `--nice` subtracts 100 |
| `--begin` | Earliest eligibility time in local time or relative to now |
| `--exclusive` | Reserve all CPUs and, in a GPU partition, all GPUs |
| `--requeue`, `--no-requeue` | Enable or disable requeue after execution is lost (KeeperLost); nonzero exits are not retried |
| `--export` | Environment selection or assignments; named lists retain HOME/PATH and supply missing USER/LOGNAME from passwd |
| `--export-file` | Read environment assignments from a file |
| `--parsable` | Print only the submission ID |
| `-W`, `--wait` | Wait for the submission to finish |

Foreground options:

| Option | Commands | Meaning |
| --- | --- | --- |
| `-i`, `--input` | `mslotd srun` | `all` (default), `0` (rank zero), or `none` |
| `-o`, `--output` | `mslotd srun` | Redirect stdout |
| `-e`, `--error` | `mslotd srun` | Redirect stderr |
| `-l`, `--label` | `mslotd srun` | Prefix each output line with its rank |
| `-u`, `--unbuffered` | `mslotd srun` | Requires one task on an inherited terminal |
| `--exact`, `--overlap` | `mslotd srun` | Use the requested CPU share, or share resources without waiting for other steps |
| `--pty` | `mslotd srun` | Runs task zero on an inherited terminal; one task only |

Query and control options:

| Command | Options |
| --- | --- |
| `mslotd squeue` | `--all`, `-t` states, `-j` jobs, `-u` user, `-p` partition, `-o` percent format, `-O` named fields, `-S` sort, `-l`, `--start`, `--array`, `-h`/`--noheader` |
| `mslotd sacct` | `-j` jobs, `-s` states, `-S` start time, `-E` end time, `-u` user, `-r` partition, `-o` fields, `-p`/`-P` pipe-delimited output, `-X` allocations only, `-n` no header |
| `mslotd sinfo` | `-p` partition, `-N` node view, `-l`, `-o` percent format, `-O` named fields, `-h`/`--noheader`, `-R` failure reasons |
| `mslotd scancel` | Multiple IDs; `-s SIGNAL` signals tasks/steps, `-b` selects only the batch shell, `-f` includes the shell and children |
| `mslotd scontrol update JobId=ID` | `JobName=...`, `Partition=...`, `TimeLimit=...`, `Priority=...`, `Nice=...` |

`JobName` and `Partition` updates require pending jobs. `TimeLimit` can change
before a job is terminal. The scheduler uses priority order with EASY backfill;
`--start` gives an estimate when one is available.

Use `mslotd sbatch -t 30 --nice=100 train.sh` for background work.
By default, mslotd gives more points to jobs that have waited longer or
requested more CPUs. Nice subtracts points. On a four-CPU host, a new one-CPU
job scores 1250, or 1150 with `--nice=100`. A new four-CPU job scores 2000.
When a job leaves the queue, mslotd saves its priority. Configuration changes
affect pending and requeued jobs. Running jobs keep their resources, and OS
process priorities are unchanged.

Check `Priority` and `Nice` with `mslotd scontrol show job ID`. Use
`mslotd scontrol update JobId=ID Nice=0` to remove the adjustment.
For pending jobs, `Priority=0` holds the job and a positive `Priority` releases
it and clears Nice. An explicit priority overrides subsequent Nice updates.
`Priority=100` is an absolute value and usually ranks below ordinary jobs.

On Linux, `mslotd service start` installs the daemon under a delegated cgroup. A job's
cgroup is killed during recovery even when both supervisors are lost, so detached
descendants are collected. An interactive `srun` or `salloc` from a login session moves
its keeper into the job cgroup through the user manager; when neither a direct move nor
that is possible, the job still runs, its client prints a warning, and a supervisor loss
reports `KeeperLostOrphansUnconfirmed` instead. A manually started daemon has no
delegation and reports `KeeperLostOrphansUnconfirmed` as well. The cgroup is used only to
track processes; no CPU, memory, or GPU limit is written.

`--requeue` defaults off. It requeues only after KeeperLost cleanup,
including recovery of lost execution after a restart. After five automatic
requeues, a further loss holds the job with `JobHeldAdmin`. Inspect the cause,
then use `mslotd scontrol release ID` to allow another attempt. `--no-requeue` disables
this behavior; the last explicit choice wins. Normal command failure is terminal.

For explicit signals, a batch without `mslotd srun` steps receives nothing by default.
Use `mslotd scancel -b -s USR1 ID` for its script shell or `-f` for its children too.
An explicit `ID.step` signals that step. `mslotd scancel -s KILL ID` signals active
steps; use `mslotd scancel ID` to cancel and release the whole allocation.

## Configuration

Optional settings live in `~/.config/mslotd/mslotd.env`; no configuration file is required.

```sh
mslotd config
mslotd config set MSLOTD_CPU_COUNT=8
mslotd config unset MSLOTD_CPU_COUNT
```

`mslotd config` shows the file and the running daemon's settings. Environment
variables inherited by the daemon override the file. Both `set` and `unset`
edit that file and restart a registered service. If the restart fails, mslotd
restores the previous file and tries to start the service again. Restart a
manually launched daemon yourself. Edit `MSLOTD_ROOT` only in the file.

Set `MSLOTD_MESSAGE_TIMEOUT` to a positive number of whole seconds to change
the communication timeout (Slurm's `MessageTimeout`). For example, use
`mslotd config set MSLOTD_MESSAGE_TIMEOUT=30` or override it for one command
with `MSLOTD_MESSAGE_TIMEOUT=30 mslotd srun -t 1 hostname`.

The machine totals are a scheduling budget, not a limit. By default the daemon
uses this machine's CPU count, memory, and NVIDIA GPU count, and it does not
count what your other programs use. To keep room for your own work, set smaller
totals.

On Linux with cgroup v2, automatic detection uses the tightest visible limits
on the daemon and its parent groups. It rounds the CPU quota up to whole slots
(1.8 CPUs gives two slots) and caps them at the number of CPUs allowed by affinity.
Memory is the smaller of `MemTotal` and the cgroup memory limit, in whole MiB.
Explicit CPU and memory settings override detection independently.
If `nvidia-smi` exists but fails or finds no GPU, only the GPU partitions stop
accepting and starting jobs; `sinfo -R` shows why. On a machine without a GPU,
run `mslotd config set MSLOTD_GPU_COUNT=0`.

| Variable | Meaning |
| --- | --- |
| `MSLOTD_ROOT` | Private runtime directory; default `~/.local/share/mslotd` |
| `MSLOTD_CPU_COUNT` | CPUs that running jobs may declare in total; default: this machine's CPU count |
| `MSLOTD_MEMORY_MB` | Memory in MiB that running jobs may declare in total; default: this machine's memory |
| `MSLOTD_GPU_COUNT`, `MSLOTD_GPU_MODEL` | GPU slots and optional model name; default: GPUs that `nvidia-smi` reports |
| `MSLOTD_SHARDS_PER_GPU` | Shards of each GPU for `--gres=shard:N`, 0 to disable; default: GB of memory of the smallest GPU that `nvidia-smi` reports, or 0 when `MSLOTD_GPU_COUNT` is set |
| `MSLOTD_NODE_NAME` | Node name; defaults to the OS hostname |
| `MSLOTD_CPU_PARTITIONS`, `MSLOTD_GPU_PARTITIONS` | Comma-separated partition names |
| `MSLOTD_FEATURES` | Additional features available in every partition |
| `MSLOTD_NOTIFY_CMD` | Shell command invoked when a top-level job finishes |

### Queue priority

Use `mslotd config set MSLOTD_PRIORITY_TYPE=basic` for submission order
adjusted by Nice. Run `mslotd config unset MSLOTD_PRIORITY_TYPE` to restore
the default. These are the defaults in `~/.config/mslotd/mslotd.env`:

```ini
MSLOTD_PRIORITY_TYPE=multifactor
MSLOTD_PRIORITY_MAX_AGE=14-0
MSLOTD_PRIORITY_WEIGHT_AGE=1000
MSLOTD_PRIORITY_WEIGHT_FAIRSHARE=0
MSLOTD_PRIORITY_WEIGHT_JOB_SIZE=1000
MSLOTD_PRIORITY_WEIGHT_PARTITION=1000
MSLOTD_PRIORITY_WEIGHT_QOS=0
```

In `multifactor` mode, age points increase linearly from submission or
`--begin`, whichever is later, up to the age weight after 14 days. Set the
maximum age using the same duration syntax as `-t`. Job size is the share of
host CPUs requested across all tasks, including fractional CPUs. Set
`MSLOTD_PRIORITY_WEIGHT_JOB_SIZE=0` to give small and large jobs equal weight.

All partitions have equal rank. There is one owner and one service class.
The partition, fair-share and QoS weights therefore add the same number of
points to every automatically scored job. mslotd does not track historical
usage or assign QoS classes. Weights are nonnegative integers. The minimum
automatic priority is 1. In `basic` mode the weights and maximum age are ignored.

## Uninstall

```sh
mslotd uninstall
```

`mslotd uninstall` asks before cancelling unfinished jobs (`--yes` skips the question), removes the login registration, and deletes the binary. Job history and configuration are kept; add `--purge` to delete them too:

```sh
mslotd uninstall --purge
```

## Known bugs

See [the issue list](https://github.com/yor-dev/mslotd/issues).
