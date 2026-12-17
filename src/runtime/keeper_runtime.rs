use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};

use super::engine::{Attempt, EndReason, Engine, Phase, Reservation};
use super::keeper::{self, AttemptId, Drained, Execution};
use crate::app::error::Result;
use crate::model::job::{JobRecord, OpenMode};
use crate::store::Store;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::mpsc;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Worker {
    Recovery(i64),
    Notify(u64),
}
pub(crate) enum Registration {
    Accepted { changed: bool },
    Rejected,
}

pub(crate) struct KeeperRuntime {
    pub engine: Engine,
    cgroup: Option<keeper::cgroup::Owner>,
    cgroups: BTreeMap<AttemptId, std::path::PathBuf>,
    pending_cgroups: BTreeSet<std::path::PathBuf>,
    children: BTreeMap<AttemptId, Child>,
    waiters: BTreeMap<i64, Child>,
    cleanup: BTreeMap<Worker, std::thread::JoinHandle<()>>,
    next_worker: u64,
    results: BTreeMap<i64, Drained>,
    worker_reader: UnixStream,
    worker_writer: UnixStream,
    sender: mpsc::Sender<(Worker, Result<bool>)>,
    receiver: mpsc::Receiver<(Worker, Result<bool>)>,
}

impl KeeperRuntime {
    pub fn new(key: &str) -> Result<Self> {
        let (worker_reader, worker_writer) = crate::util::wake::notification()?;
        let (sender, receiver) = mpsc::channel();
        let cgroup = keeper::cgroup::Owner::detect(key)?;
        #[cfg(target_os = "linux")]
        if cgroup.is_none() {
            eprintln!(
                "cgroup ownership unavailable; detached descendants of a lost keeper stay unconfirmed"
            );
        }
        Ok(Self {
            engine: Engine::default(),
            cgroup,
            cgroups: BTreeMap::new(),
            pending_cgroups: BTreeSet::new(),
            children: BTreeMap::new(),
            waiters: BTreeMap::new(),
            cleanup: BTreeMap::new(),
            next_worker: 0,
            results: BTreeMap::new(),
            worker_reader,
            worker_writer,
            sender,
            receiver,
        })
    }
    pub fn restore(&mut self, store: &Store) -> Result<()> {
        for mut attempt in store.load_attempts()? {
            if attempt.requeue
                && store.config().unavailable_reason.is_none()
                && matches!(
                    attempt.phase,
                    Phase::Terminal {
                        reason: EndReason::NodeDown,
                        ..
                    }
                )
            {
                let job = store.get_job(attempt.id.job)?.ok_or("job missing")?;
                if store.config().has_partition(&job.partition) {
                    attempt.id.generation = attempt
                        .id
                        .generation
                        .checked_add(1)
                        .ok_or("attempt generation overflow")?;
                    attempt.phase = Phase::Pending;
                    let id = attempt.id;
                    self.engine.insert(attempt)?;
                    self.save(store, id.job)?;
                    continue;
                }
            }
            if !attempt.phase.terminal() {
                self.engine.insert(attempt)?;
            }
        }
        if let Some(owner) = &self.cgroup {
            let keep = self
                .engine
                .attempts
                .values()
                .flat_map(|attempt| {
                    keeper::saved_cgroup(&Self::directory(store, attempt.id))
                        .into_iter()
                        .chain(Some(owner.path(attempt.id)))
                })
                .collect();
            if let Err(error) = owner.cleanup(&keep) {
                eprintln!("cgroup cleanup: {error}");
            }
        }
        Ok(())
    }

    pub fn directory_config(config: &crate::app::config::AppConfig, id: AttemptId) -> PathBuf {
        config
            .jobs_dir
            .join(id.job.to_string())
            .join(format!("attempt-{}", id.generation))
    }

    pub fn directory(store: &Store, id: AttemptId) -> PathBuf {
        store
            .config()
            .jobs_dir
            .join(id.job.to_string())
            .join(format!("attempt-{}", id.generation))
    }

    pub fn cgroups(&self) -> &BTreeMap<AttemptId, std::path::PathBuf> {
        &self.cgroups
    }

    fn create_cgroup(&mut self, id: AttemptId) -> Result<()> {
        if let Some(owner) = &self.cgroup {
            let path = owner.create(id)?;
            self.cgroups.insert(id, path);
        }
        Ok(())
    }

    fn remove_cgroup(&mut self, store: &Store, id: AttemptId) {
        let path = self
            .cgroups
            .remove(&id)
            .or_else(|| keeper::saved_cgroup(&Self::directory(store, id)));
        if let Some(path) = path {
            match keeper::cgroup::kill(&path) {
                Ok(true) => {}
                Ok(false) => {
                    self.pending_cgroups.insert(path);
                }
                Err(error) => {
                    eprintln!("cgroup cleanup: {error}");
                    self.pending_cgroups.insert(path);
                }
            }
        }
    }

    fn retry_pending(&mut self) {
        let paths = std::mem::take(&mut self.pending_cgroups);
        for path in paths {
            match keeper::cgroup::kill(&path) {
                Ok(true) => {}
                Ok(false) => {
                    self.pending_cgroups.insert(path);
                }
                Err(error) => {
                    eprintln!("cgroup cleanup: {error}");
                    self.pending_cgroups.insert(path);
                }
            }
        }
    }

    pub fn launch(&mut self, store: &Store, job: &JobRecord) -> Result<()> {
        let id = AttemptId {
            job: job.id,
            generation: job.requeue_count,
        };
        if !self.engine.attempts.contains_key(&job.id) {
            self.engine.insert(Attempt {
                id,
                parent: job.parent_job_id,
                phase: Phase::Pending,
                requeue: job.requeue,
            })?;
        }
        let config = store.config();
        let gpu_ids = store.allocate_gpu_ids(job.allocation(config)[2] as u32)?;
        self.engine.start(
            id,
            Some(Reservation {
                declared: job.allocation(config),
                gpu_ids: gpu_ids.clone(),
            }),
            [
                config.total_cpus.into(),
                config.total_memory_mb,
                config.total_gpus.into(),
            ],
        )?;
        self.save(store, job.id)?;
        if let Err(error) = self.create_cgroup(id) {
            self.launch_failed(store, job.id, error.to_string())?;
            return Ok(());
        }
        let directory = Self::directory(store, id);
        fs::create_dir_all(&directory)?;
        let mut environment = super::slurm_env::build(config, job, job.export_env.iter().cloned());
        environment.insert("SLURM_STEP_ID".into(), "batch".into());
        if !gpu_ids.is_empty() {
            environment.insert(
                "SLURM_JOB_GPUS".into(),
                crate::store::support::join_gpu_ids(&gpu_ids),
            );
            environment.insert(
                "CUDA_VISIBLE_DEVICES".into(),
                crate::store::support::join_gpu_ids(&gpu_ids),
            );
        }
        let env = environment.into_iter().collect();
        let script_path = fs::canonicalize(&job.script_path)?;
        let mut command = vec![script_path.to_string_lossy().into_owned()];
        command.extend(
            shlex::split(&job.command)
                .ok_or("invalid saved batch command")?
                .into_iter()
                .skip(1),
        );
        let spec = Execution {
            process_context: job.process_context.clone(),
            attempt: id,
            directory: directory.clone(),
            command,
            cwd: job.cwd.clone().into(),
            env,
            tasks: 1,
            daemon_socket: config.socket_path.clone(),
            label: false,
            input_fd: None,
            cancel_grace_ms: config.cancel_grace_secs.saturating_mul(1000),
            cgroup: self
                .cgroups
                .get(&id)
                .map(|path| path.to_string_lossy().into_owned()),
        };
        let path = directory.join("execution.json");
        serde_json::to_writer(File::create(&path)?, &spec)?;
        let open_outputs = || -> Result<_> {
            let stdout = output(&job.stdout_path, job.open_mode)?;
            let stderr = if job.stdout_path == job.stderr_path {
                stdout.try_clone()?
            } else {
                output(&job.stderr_path, job.open_mode)?
            };
            Ok((stdout, stderr))
        };
        let (stdout, stderr) = match &job.process_context {
            Some(context) => context.files(open_outputs),
            None => open_outputs(),
        }?;
        let lock = keeper::attempt_lock(&directory)?.ok_or("attempt already has a keeper")?;
        let lock_fd = lock.as_raw_fd();
        let mut command = crate::runtime::executable::command()?;
        command
            .arg("__keeper")
            .arg(path)
            .arg(lock_fd.to_string())
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr);
        command.env(
            "MSLOTD_ROOT",
            config
                .jobs_dir
                .parent()
                .and_then(|p| p.parent())
                .ok_or("invalid jobs directory")?,
        );
        detached(&mut command);
        let hook = std::env::var("MSLOTD_KEEPER_TEST_FD")
            .ok()
            .and_then(|v| v.parse::<i32>().ok());
        let inherited_fds = crate::util::fd::open_descriptors()?;
        unsafe {
            command.pre_exec(move || {
                for &fd in &inherited_fds {
                    if fd > 2 && fd != lock_fd && Some(fd) != hook {
                        nix::libc::close(fd);
                    }
                }
                if nix::libc::fcntl(lock_fd, nix::libc::F_SETFD, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if let Some(fd) = hook {
                    let mut ack = [0u8];
                    if nix::libc::write(fd, b"spawned\n".as_ptr().cast(), 8) != 8
                        || nix::libc::read(fd, ack.as_mut_ptr().cast(), 1) != 1
                    {
                        return Err(std::io::Error::from_raw_os_error(nix::libc::EPIPE));
                    }
                }
                Ok(())
            });
        }

        match command.spawn() {
            Ok(child) => {
                self.children.insert(id, child);
            }
            Err(error) => {
                self.engine
                    .drain(id, EndReason::LaunchFailed(error.to_string()))?;
                self.engine.drained(&Drained {
                    reason: crate::runtime::engine::EndReason::Natural,
                    max_rss_kb: None,
                    attempt: id,
                    tasks: vec![],
                    output_error: None,
                })?;
                self.save(store, job.id)?;
            }
        }
        Ok(())
    }

    pub fn launch_failed(&mut self, store: &Store, job: i64, error: String) -> Result<()> {
        let id = self.engine.attempts.get(&job).ok_or("attempt missing")?.id;
        self.engine.drain(id, EndReason::LaunchFailed(error))?;
        self.engine.drained(&Drained {
            reason: crate::runtime::engine::EndReason::Natural,
            max_rss_kb: None,
            attempt: id,
            tasks: vec![],
            output_error: None,
        })?;
        self.remove_cgroup(store, id);
        self.save(store, job)
    }

    pub fn track(&mut self, store: &Store, job: &JobRecord) -> Result<()> {
        if !self.engine.attempts.contains_key(&job.id) {
            self.engine.insert(Attempt {
                id: AttemptId {
                    job: job.id,
                    generation: job.requeue_count,
                },
                parent: job.parent_job_id,
                phase: Phase::Pending,
                requeue: job.requeue,
            })?;
            self.save(store, job.id)?;
        }
        Ok(())
    }

    pub fn start_attached(&mut self, store: &Store, job: &JobRecord) -> Result<()> {
        let a = self
            .engine
            .attempts
            .get(&job.id)
            .ok_or("keeper not ready")?;
        let id = a.id;
        let config = store.config();
        let reservation = if job.parent_job_id.is_some() {
            None
        } else {
            Some(Reservation {
                declared: job.allocation(config),
                gpu_ids: store.allocate_gpu_ids(job.allocation(config)[2] as u32)?,
            })
        };
        self.engine.start(
            id,
            reservation,
            [
                config.total_cpus.into(),
                config.total_memory_mb,
                config.total_gpus.into(),
            ],
        )?;
        if let Err(error) = self.create_cgroup(id) {
            self.launch_failed(store, job.id, error.to_string())?;
            return Ok(());
        }
        self.save(store, job.id)
    }

    pub fn keeper_lost(&mut self, store: &Store, id: AttemptId) -> Result<bool> {
        let Some(a) = self.engine.attempts.get(&id.job) else {
            return Ok(false);
        };
        if a.id != id || a.phase.terminal() {
            return Ok(false);
        }
        if Self::directory(store, id).join("result.json").exists() {
            return self.finished(store, id);
        }
        self.engine.drain(id, EndReason::KeeperLost)?;
        self.stop_steps(store, id.job)?;
        self.save(store, id.job)?;
        Ok(true)
    }

    pub fn registered(&mut self, store: &Store, id: AttemptId, pgid: i32) -> Result<Registration> {
        let Some(attempt) = self.engine.attempts.get(&id.job).filter(|a| a.id == id) else {
            return Ok(Registration::Rejected);
        };
        let changed = match attempt.phase {
            Phase::Starting { .. } if pgid > 0 => true,
            Phase::Running { pgid: old, .. } if old == pgid => false,
            _ => return Ok(Registration::Rejected),
        };
        self.engine.register(id, pgid)?;
        self.save(store, id.job)?;
        self.resumed(id.job);
        Ok(Registration::Accepted { changed })
    }

    pub fn cancel(&mut self, store: &Store, job: i64) -> Result<bool> {
        if !self.contains(job) {
            let Some(record) = store.get_job(job)? else {
                return Ok(false);
            };
            if record.state.is_terminal() {
                return Ok(false);
            }
            self.engine.insert(Attempt {
                id: AttemptId {
                    job,
                    generation: record.requeue_count,
                },
                parent: record.parent_job_id,
                phase: Phase::Pending,
                requeue: record.requeue,
            })?;
        }
        let a = &self.engine.attempts[&job];
        if a.phase.terminal() || matches!(a.phase, Phase::Draining { .. }) {
            return Ok(false);
        }
        let id = a.id;
        let pending = a.phase == Phase::Pending;
        self.engine.drain(id, EndReason::Cancelled)?;
        self.save(store, job)?;
        self.stop_steps(store, job)?;
        if pending {
            self.engine.drained(&Drained {
                reason: crate::runtime::engine::EndReason::Natural,
                max_rss_kb: None,
                attempt: id,
                tasks: vec![],
                output_error: None,
            })?;
        }
        self.save(store, job)?;
        Ok(true)
    }

    pub fn awaiting_steps(&self, job: i64) -> bool {
        self.results.contains_key(&job)
    }

    pub fn contains(&self, job: i64) -> bool {
        self.engine.attempts.contains_key(&job)
    }

    pub fn stop_steps(&mut self, store: &Store, parent: i64) -> Result<()> {
        let children: Vec<_> = self
            .engine
            .attempts
            .values()
            .filter(|a| a.parent == Some(parent) && !a.phase.terminal())
            .map(|a| a.id)
            .collect();
        for id in children {
            let unstarted = matches!(
                self.engine.attempts[&id.job].phase,
                Phase::Pending | Phase::Starting { .. }
            );
            self.engine.drain(id, EndReason::ParentEnded)?;
            if unstarted {
                self.engine.drained(&Drained {
                    attempt: id,
                    tasks: vec![],
                    reason: EndReason::ParentEnded,
                    output_error: None,
                    max_rss_kb: None,
                })?;
            }
            self.save(store, id.job)?;
        }

        Ok(())
    }

    pub fn end_unstarted(&mut self, store: &Store, job: i64, reason: EndReason) -> Result<bool> {
        let Some(attempt) = self.engine.attempts.get(&job) else {
            return Ok(false);
        };
        if !matches!(attempt.phase, Phase::Pending | Phase::Starting { .. }) {
            return Ok(false);
        }
        let id = attempt.id;
        self.engine.drain(id, reason.clone())?;
        self.engine.drained(&Drained {
            attempt: id,
            tasks: vec![],
            reason,
            output_error: None,
            max_rss_kb: None,
        })?;
        self.remove_cgroup(store, id);
        self.save(store, job)?;
        Ok(true)
    }

    pub fn finished(&mut self, store: &Store, id: AttemptId) -> Result<bool> {
        let Some(attempt) = self.engine.attempts.get(&id.job) else {
            return Ok(false);
        };
        if attempt.id != id || attempt.phase.terminal() || self.results.contains_key(&id.job) {
            return Ok(false);
        }
        let result = Self::read_result(store, id)?.ok_or("missing keeper result")?;
        if result.reason == EndReason::KeeperLost
            || matches!(
                attempt.phase,
                Phase::Draining {
                    reason: EndReason::KeeperLost,
                    ..
                }
            )
        {
            return self.recover(store, id.job);
        }
        self.accept_result(store, result)
    }

    fn read_result(store: &Store, id: AttemptId) -> Result<Option<Drained>> {
        let file = match File::open(Self::directory(store, id).join("result.json")) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let result: Drained = serde_json::from_reader(file)?;
        if result.attempt != id {
            return Err("result attempt mismatch".into());
        }
        Ok(Some(result))
    }

    fn accept_result(&mut self, store: &Store, result: Drained) -> Result<bool> {
        let id = result.attempt;
        self.engine.drain(id, result.reason.clone())?;
        self.stop_steps(store, id.job)?;
        self.save(store, id.job)?;
        if let Some(rss) = result.max_rss_kb {
            store.record_peak_rss(id.job, rss)?;
        }
        self.results.insert(id.job, result);
        self.commit_result(store, id.job)?;
        Ok(true)
    }

    fn commit_result(&mut self, store: &Store, job: i64) -> Result<()> {
        let Some(result) = self.results.get(&job) else {
            return Ok(());
        };
        let id = result.attempt;
        if !self.engine.drained(result)? {
            return Ok(());
        }
        self.results.remove(&job);
        self.remove_cgroup(store, id);
        self.save(store, job)?;
        let record = store.get_job(job)?.ok_or("job missing")?;
        if let Some(mut child) =
            super::notify::spawn(store.config(), &record).unwrap_or_else(|error| {
                eprintln!("notification spawn failed: {error}");
                None
            })
        {
            self.next_worker += 1;
            let worker = Worker::Notify(self.next_worker);
            let sender = self.sender.clone();
            let mut writer = self.worker_writer.try_clone()?;
            self.cleanup.insert(
                worker,
                std::thread::spawn(move || {
                    let result = child.wait().map_err(Into::into).and_then(|status| {
                        if status.success() {
                            Ok(())
                        } else {
                            Err(format!("notification failed: {status}").into())
                        }
                    });
                    let _ = sender.send((worker, result.map(|()| true)));
                    let _ = writer.write_all(b"N");
                }),
            );
        }
        if let Some(parent) = self.engine.attempts[&job].parent {
            self.commit_result(store, parent)?;
        }
        Ok(())
    }

    pub fn recover(&mut self, store: &Store, job: i64) -> Result<bool> {
        let Some(attempt) = self.engine.attempts.get(&job) else {
            return Ok(false);
        };
        if attempt.phase.terminal()
            || self.results.contains_key(&job)
            || self.cleanup.contains_key(&Worker::Recovery(job))
        {
            return Ok(false);
        }
        let id = attempt.id;
        let parent = attempt.parent;
        let lost = matches!(
            attempt.phase,
            Phase::Draining {
                reason: EndReason::KeeperLost,
                ..
            }
        );
        let directory = Self::directory(store, id);
        if let Some(result) = Self::read_result(store, id)?
            && result.reason != EndReason::KeeperLost
            && !lost
        {
            return self.accept_result(store, result);
        }
        let Some(lock) = keeper::attempt_lock(&directory)? else {
            return Ok(false);
        };
        // No group.json means no keeper ever crossed its fork: the daemon
        // died between committing this attempt and its anchor taking over,
        // so no task ever ran and there is nothing to drain. Relaunch the
        // attempt instead of billing the job for the daemon's crash - a
        // user's --no-requeue guards against rerunning work that already
        // produced output, never work that never started.
        if parent.is_none()
            && !directory.join("group.json").exists()
            && store
                .get_job(job)?
                .is_some_and(|record| !record.allocation_only)
        {
            drop(lock);
            let Some(attempt) = self.engine.attempts.get(&job) else {
                return Ok(false);
            };
            let mut relaunch = attempt.clone();
            relaunch.id.generation = relaunch
                .id
                .generation
                .checked_add(1)
                .ok_or("attempt generation overflow")?;
            relaunch.phase = Phase::Pending;
            self.engine.attempts.remove(&job);
            self.engine.insert(relaunch)?;
            self.save(store, job)?;
            return Ok(true);
        }
        let live = self.live_processes(store)?;
        let sender = self.sender.clone();
        let mut writer = self.worker_writer.try_clone()?;
        self.cleanup.insert(
            Worker::Recovery(job),
            std::thread::spawn(move || {
                let result = keeper::recovery::drain(&directory, lock, &live);
                let _ = sender.send((Worker::Recovery(job), result));
                let _ = writer.write_all(b"W");
            }),
        );
        Ok(false)
    }

    fn live_processes(&self, store: &Store) -> Result<Vec<keeper::ProcessIdentity>> {
        let mut live = Vec::new();
        if let Some(own) = keeper::process_identity(unsafe { nix::libc::getpid() })? {
            live.push(own);
        }
        for attempt in self
            .engine
            .attempts
            .values()
            .filter(|a| !a.phase.terminal())
        {
            live.extend(keeper::saved_owners(&Self::directory(store, attempt.id))?);
        }
        Ok(live)
    }

    pub fn worker_descriptor(&self) -> nix::libc::pollfd {
        nix::libc::pollfd {
            fd: self.worker_reader.as_raw_fd(),
            events: nix::libc::POLLIN,
            revents: 0,
        }
    }
    pub fn complete_workers(&mut self, store: &Store) -> Result<bool> {
        let mut bytes = [0; 256];
        while self.worker_reader.read(&mut bytes).is_ok_and(|n| n > 0) {}
        let events = self.receiver.try_iter().collect::<Vec<_>>();
        let mut changed = false;
        for (worker, result) in events {
            if let Some(handle) = self.cleanup.remove(&worker) {
                handle.join().map_err(|_| "worker panicked")?;
            }
            if let Worker::Recovery(job) = worker {
                let confirmed = match result {
                    Ok(confirmed) => confirmed,
                    Err(error) => {
                        eprintln!("recovery failed for job {job}: {error}");
                        continue;
                    }
                };
                if !confirmed {
                    eprintln!("orphan recovery unconfirmed for job {job}: descendants may remain");
                }
                changed = true;
                let Some(a) = self.engine.attempts.get(&job) else {
                    continue;
                };
                let id = a.id;
                let mut result = Self::read_result(store, id)?.unwrap_or(Drained {
                    attempt: id,
                    tasks: vec![],
                    reason: EndReason::KeeperLost,
                    output_error: None,
                    max_rss_kb: None,
                });
                if !confirmed {
                    if result.reason == EndReason::KeeperLost {
                        result.reason = EndReason::KeeperLostOrphansUnconfirmed;
                    }
                    self.engine.orphans_unconfirmed(id)?;
                }
                self.accept_result(store, result)?;
            } else if let Err(error) = result {
                eprintln!("{error}");
            }
        }
        Ok(changed)
    }

    pub fn wait_lock(&mut self, store: &Store, job: i64, ticket: Option<&str>) -> Result<()> {
        if self.waiters.contains_key(&job) {
            return Ok(());
        }
        let directory = if let Some(ticket) = ticket {
            store.config().run_dir.join(ticket)
        } else {
            Self::directory(store, self.engine.attempts[&job].id)
        };
        let mut command = crate::runtime::executable::command()?;
        command
            .arg("__wait-lock")
            .arg(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        detached(&mut command);
        self.waiters.insert(job, command.spawn()?);
        Ok(())
    }
    pub fn resumed(&mut self, job: i64) {
        if let Some(mut child) = self.waiters.remove(&job) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
    pub fn reap(&mut self) -> Result<Vec<AttemptId>> {
        let mut ended = Vec::new();
        for (&id, child) in &mut self.children {
            if child.try_wait()?.is_some() {
                ended.push(id);
            }
        }
        for id in &ended {
            self.children.remove(id);
        }
        let mut owners = Vec::new();
        for (&job, child) in &mut self.waiters {
            if child.try_wait()?.is_some() {
                owners.push(job);
            }
        }
        for job in owners {
            self.waiters.remove(&job);
            if let Some(a) = self.engine.attempts.get(&job) {
                ended.push(a.id);
            }
        }
        Ok(ended)
    }
    pub fn retire(&mut self) {
        self.engine.attempts.retain(|_, a| !a.phase.terminal());
        self.retry_pending();
    }
    pub fn shutdown(&mut self) {
        let jobs = self.waiters.keys().copied().collect::<Vec<_>>();
        for job in jobs {
            self.resumed(job);
        }
    }

    pub fn reconcile(&mut self, store: &Store) -> Result<()> {
        let jobs = self.engine.attempts.keys().copied().collect::<Vec<_>>();
        for job in jobs {
            self.commit_result(store, job)?;
            self.save(store, job)?;
        }
        Ok(())
    }
    fn save(&self, store: &Store, job: i64) -> Result<()> {
        store.save_attempt(&self.engine.attempts[&job])
    }
}

fn output(path: &str, mode: OpenMode) -> Result<File> {
    Ok(OpenOptions::new()
        .create(true)
        .write(true)
        .append(mode == OpenMode::Append)
        .truncate(mode == OpenMode::Truncate)
        .open(path)?)
}

fn detached(command: &mut Command) {
    unsafe {
        command.pre_exec(|| {
            for signal in [
                nix::libc::SIGINT,
                nix::libc::SIGQUIT,
                nix::libc::SIGTERM,
                nix::libc::SIGHUP,
            ] {
                nix::libc::signal(signal, nix::libc::SIG_DFL);
            }
            nix::unistd::setsid().map_err(std::io::Error::other)?;
            Ok(())
        });
    }
}
