use super::deadlines::{Deadline, DeadlineBook, ScheduleCause, next_wake};
use super::engine::Phase;
use super::job_connections::{Connection, JobConnections, Kind};
#[cfg(test)]
use super::keeper::AttemptId;
use super::keeper_runtime::{KeeperRuntime, Registration};
use crate::app::config::AppConfig;
use crate::app::error::Result;
use crate::model::cpu::Cpu;
use crate::model::job::{JobState, SubmitRequest};
use crate::proto::channel::Channel;
use crate::proto::ipc::{Request, Response};
use crate::store::Store;
use nix::libc;

use std::fs;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixListener;
use std::time::{Duration, Instant};

struct Server {
    store: Store,
    runtime: KeeperRuntime,
    peers: JobConnections,
    deadlines: DeadlineBook,
    accepting: bool,
}

pub fn run(config: AppConfig) -> Result<()> {
    if let Some(reason) = &config.unavailable_reason {
        eprintln!("node drained: {reason}");
    }
    if let Some(reason) = &config.gpu_error {
        eprintln!("GPU partitions drained: {reason}");
    }
    config.ensure_dirs()?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(config.run_dir.join("daemon.lock"))?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } < 0 {
        return Err("daemon already running".into());
    }
    raise_limit()?;
    if config.socket_path.exists() {
        fs::remove_file(&config.socket_path)?;
    }
    let listener = UnixListener::bind(&config.socket_path)?;
    listener.set_nonblocking(true)?;
    let cgroup_key = config.socket_path.to_string_lossy().into_owned();
    let store = Store::open(config)?;
    let mut runtime = KeeperRuntime::new(&cgroup_key)?;
    runtime.restore(&store)?;
    let mut server = Server::new(store, runtime)?;
    let mut wake =
        crate::util::wake::Wake::new(&[libc::SIGCHLD, libc::SIGINT, libc::SIGTERM, libc::SIGHUP])?;
    let mut timer = super::wall_timer::WallTimer::new()?;
    if let Err(error) = server.reconcile() {
        server.incident(error);
    }
    server.deadlines.changed(ScheduleCause::CapacityChanged);
    loop {
        let due = server
            .deadlines
            .consume(crate::util::time::now_ts(), Instant::now());
        for deadline in due {
            match deadline {
                Deadline::ResumeGraceEnded(job) => {
                    let result = (|| -> Result<()> {
                        let connected = if server.client_owned(job) {
                            server.peers.client(job).is_some()
                        } else {
                            server.peers.keeper(job).is_some()
                        };
                        if !connected && !server.unconnected(job)? {
                            let ticket = server
                                .client_owned(job)
                                .then(|| server.peers.ticket(job))
                                .flatten();
                            server.deadlines.cancel(Deadline::ResumeGraceEnded(job));
                            server.runtime.wait_lock(
                                &server.store,
                                job,
                                ticket.map(String::as_str),
                            )?;
                        }
                        Ok(())
                    })();
                    if let Err(error) = result {
                        server.incident(error);
                    }
                }
                Deadline::StartingStalled(job) => {
                    let result = (|| -> Result<()> {
                        if !server
                            .runtime
                            .engine
                            .attempts
                            .get(&job)
                            .is_some_and(|a| matches!(a.phase, Phase::Starting { .. }))
                        {
                            return Ok(());
                        }
                        if server.store.client_suspended(job)? {
                            return Ok(());
                        }
                        let Some(identity) = server.peers.client_identity(job) else {
                            return Ok(());
                        };
                        let Some(current) = super::keeper::process_identity(identity.pid)? else {
                            return Ok(());
                        };
                        if current.started != identity.started {
                            return Ok(());
                        }
                        match super::client_state::stopped(identity.pid)? {
                            Some(true) => {
                                if server.runtime.end_unstarted(
                                    &server.store,
                                    job,
                                    super::engine::EndReason::ClientStopped,
                                )? {
                                    server.deadlines.changed(ScheduleCause::StateChanged);
                                }
                            }
                            _ => {
                                server.deadlines.monotonic(
                                    Deadline::StartingStalled(job),
                                    Instant::now() + Duration::from_secs(2),
                                );
                            }
                        }
                        Ok(())
                    })();
                    if let Err(error) = result {
                        server.incident(error);
                    }
                }
                Deadline::AcceptRetryAt => server.accepting = true,
                Deadline::ReconcileAt => match server.reconcile() {
                    Ok(()) => server.deadlines.changed(ScheduleCause::StateChanged),
                    Err(error) => server.incident(error),
                },
                _ => {}
            }
        }
        loop {
            match server.apply_ready() {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    server.incident(error);
                    break;
                }
            }
        }
        let next = next_wake(&server.deadlines);
        timer.arm(next.wall)?;
        let keys = server.peers.live.keys().copied().collect::<Vec<_>>();
        let mut fds = vec![
            libc::pollfd {
                fd: if server.accepting {
                    listener.as_raw_fd()
                } else {
                    -1
                },
                events: libc::POLLIN,
                revents: 0,
            },
            wake.descriptor(),
            timer.descriptor(),
            server.runtime.worker_descriptor(),
        ];
        fds.extend(keys.iter().map(|key| server.peers.live[key].descriptor()));
        crate::util::wake::poll(&mut fds, next.monotonic)?;
        let signals = wake.take();
        if signals & ((1 << libc::SIGTERM) | (1 << libc::SIGINT) | (1 << libc::SIGHUP)) != 0 {
            server.runtime.shutdown();
            return Ok(());
        }
        if fds[2].revents != 0 {
            timer.consume()?;
        }
        if fds[3].revents != 0 {
            match server.runtime.complete_workers(&server.store) {
                Ok(true) => server.deadlines.changed(ScheduleCause::CapacityChanged),
                Ok(false) => {}
                Err(error) => server.incident(error),
            }
        }
        if fds[0].revents != 0 {
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let channel = match Channel::new(stream) {
                            Ok(channel) => channel,
                            Err(error) => {
                                server.incident(error);
                                continue;
                            }
                        };
                        server.peers.insert(channel);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) if matches!(e.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) => {
                        eprintln!("accept descriptor limit: {e}");
                        server.accepting = false;
                        server.deadlines.monotonic(
                            Deadline::AcceptRetryAt,
                            Instant::now() + Duration::from_secs(1),
                        );
                        break;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        eprintln!("accept: {e}");
                        server.accepting = false;
                        server.deadlines.monotonic(
                            Deadline::AcceptRetryAt,
                            Instant::now() + Duration::from_secs(1),
                        );
                        break;
                    }
                }
            }
        }
        for (key, fd) in keys.into_iter().zip(&fds[4..]) {
            if fd.revents == 0 {
                continue;
            }
            let Some(mut connection) = server.peers.live.remove(&key) else {
                continue;
            };
            let result = connection.serve(fd.revents, |connection, request| {
                server
                    .dispatch(key, connection, request)
                    .unwrap_or_else(|error| {
                        let message = error.to_string();
                        server.incident(error);
                        connection.close = true;
                        Response::Error { message }
                    })
            });
            if result.is_err() || (connection.close && !connection.channel.pending()) {
                if let Err(error) = server.closed(key, connection.kind) {
                    server.incident(error);
                }
            } else {
                server.peers.live.insert(key, connection);
            }
        }
        if signals & (1 << libc::SIGCHLD) != 0 {
            let reaped = match server.runtime.reap() {
                Ok(ids) => ids,
                Err(error) => {
                    server.incident(error);
                    Vec::new()
                }
            };
            for id in reaped {
                if server
                    .runtime
                    .engine
                    .attempts
                    .get(&id.job)
                    .is_some_and(|a| a.id == id)
                    && let Err(error) = server.unconnected(id.job)
                {
                    server.incident(error);
                }
            }
        }
    }
}

impl Server {
    fn new(store: Store, mut runtime: KeeperRuntime) -> Result<Self> {
        if store.config().unavailable_reason.is_none() {
            for row in store.view().next_pending_jobs()? {
                if !store.config().has_partition(&row.partition) {
                    let job = store.get_job(row.id)?.ok_or("pending job missing")?;
                    runtime.track(&store, &job)?;
                    runtime.end_unstarted(&store, row.id, super::engine::EndReason::NodeDown)?;
                }
            }
        }
        let peers = JobConnections::restored(
            store
                .attached_tickets()?
                .into_iter()
                .map(|(ticket, id)| (id, ticket)),
        );
        Ok(Self {
            store,
            runtime,
            peers,
            deadlines: DeadlineBook::default(),
            accepting: true,
        })
    }
    fn reconcile(&mut self) -> Result<()> {
        self.runtime.reconcile(&self.store)?;
        let missing = self
            .runtime
            .engine
            .attempts
            .values()
            .filter(|a| {
                !a.phase.terminal()
                    && (self.client_owned(a.id.job) || a.phase != Phase::Pending)
                    && self.peers.client(a.id.job).is_none()
                    && self.peers.keeper(a.id.job).is_none()
            })
            .map(|a| a.id.job)
            .collect::<Vec<_>>();
        for job in missing {
            self.unconnected(job)?;
        }
        Ok(())
    }
    fn incident(&mut self, error: crate::app::error::MslotdError) {
        eprintln!("daemon operation: {error}");
        self.deadlines.take_schedule();
        self.deadlines.monotonic(
            Deadline::ReconcileAt,
            Instant::now() + Duration::from_secs(1),
        );
    }
    fn apply_ready(&mut self) -> Result<bool> {
        if self.deadlines.take_schedule().is_none() {
            return Ok(false);
        }
        self.schedule()?;
        self.publish()?;
        self.runtime.retire();
        Ok(true)
    }
    fn client_owned(&self, job: i64) -> bool {
        self.peers.ticket(job).is_some()
            && self
                .runtime
                .engine
                .attempts
                .get(&job)
                .is_some_and(|a| matches!(a.phase, Phase::Pending | Phase::Starting { .. }))
    }
    fn unconnected(&mut self, job: i64) -> Result<bool> {
        if !self.runtime.contains(job) || self.runtime.awaiting_steps(job) {
            self.deadlines.cancel(Deadline::ResumeGraceEnded(job));
            return Ok(true);
        }
        if self.client_owned(job) {
            let ticket = self.peers.ticket(job).unwrap();
            if super::keeper::attempt_lock(&self.store.config().run_dir.join(ticket))?.is_some() {
                if self.runtime.end_unstarted(
                    &self.store,
                    job,
                    super::engine::EndReason::ClientGone,
                )? {
                    self.deadlines.changed(ScheduleCause::StateChanged);
                }
                return Ok(true);
            }
        } else if self.runtime.recover(&self.store, job)? {
            self.deadlines.changed(ScheduleCause::CapacityChanged);
            return Ok(true);
        }
        self.deadlines.monotonic(
            Deadline::ResumeGraceEnded(job),
            Instant::now() + Duration::from_secs(5),
        );
        Ok(false)
    }
    fn closed(&mut self, key: u64, kind: Kind) -> Result<()> {
        if !self.accepting {
            self.accepting = true;
            self.deadlines.cancel(Deadline::AcceptRetryAt);
        }
        match kind {
            Kind::Client(job) if self.peers.close_client(job, key) => {
                self.deadlines.cancel(Deadline::StartingStalled(job));
                if self.runtime.end_unstarted(
                    &self.store,
                    job,
                    super::engine::EndReason::ClientGone,
                )? {
                    self.deadlines.changed(ScheduleCause::StateChanged);
                }
            }
            Kind::Keeper(id) if self.peers.close_keeper(id.job, key) => {
                if self
                    .runtime
                    .engine
                    .attempts
                    .get(&id.job)
                    .is_some_and(|a| a.id == id && !a.phase.terminal())
                {
                    self.unconnected(id.job)?;
                }
            }
            Kind::Observer => {
                self.peers.observers.remove(&key);
            }
            _ => {}
        }
        Ok(())
    }
    fn bind_client(&mut self, key: u64, connection: &mut Connection, job: i64) -> Result<Response> {
        self.peers.bind_client(job, key);
        let identity = self
            .peers
            .ticket(job)
            .and_then(|ticket| ticket_pid(ticket))
            .map(super::keeper::process_identity)
            .transpose()?
            .flatten();
        self.peers.bind_client_identity(job, identity);
        connection.kind = Kind::Client(job);
        if self.client_owned(job) {
            self.runtime.resumed(job);
            self.deadlines.cancel(Deadline::ResumeGraceEnded(job));
        }
        JobConnections::client_response(
            connection,
            job,
            &self.runtime.engine,
            &self.store,
            self.runtime.cgroups(),
        )
    }

    fn dispatch(
        &mut self,
        key: u64,
        connection: &mut Connection,
        request: Request,
    ) -> Result<Response> {
        if let Some(response) =
            super::query::QueryService::new(self.store.view()).handle(&request)?
        {
            connection.kind = Kind::Query;
            connection.close = true;
            return Ok(response);
        }
        match request {
            Request::ClientSuspension { suspended } => {
                let Kind::Client(job) = connection.kind else {
                    return Err("not an attached client".into());
                };
                if self
                    .runtime
                    .engine
                    .attempts
                    .get(&job)
                    .is_some_and(|a| a.phase == Phase::Pending)
                {
                    if self.store.client_suspension(job, suspended)? {
                        self.deadlines.changed(ScheduleCause::EligibilityChanged);
                    }
                    Ok(Response::ClientSuspended { suspended })
                } else {
                    self.bind_client(key, connection, job)
                }
            }

            Request::SubmitAttached {
                request,
                ticket,
                parent,
                implicit_step,
            } => {
                validate(&self.store, &request, parent)?;
                if let Some(parent) = parent
                    && !self
                        .runtime
                        .engine
                        .attempts
                        .get(&parent)
                        .is_some_and(|a| matches!(a.phase, Phase::Running { .. }))
                {
                    return Err("parent is not running".into());
                }
                let existed = self.store.ticket_job(&ticket)?.is_some();
                let job = self
                    .store
                    .create_attached(request, &ticket, parent, implicit_step)?;
                self.peers.attach(job, ticket);
                let record = self.store.get_job(job)?.ok_or("job missing")?;
                self.runtime.track(&self.store, &record)?;
                if parent.is_some()
                    && record.state == JobState::Pending
                    && self.store.step_ready(&record)?
                {
                    self.runtime
                        .start_attached(&self.store, &record, Vec::new())?;
                    self.arm_starting(record.id);
                }
                if !existed {
                    self.deadlines.changed(ScheduleCause::Submitted);
                } else if self.client_owned(job) && self.peers.client(job) != Some(key) {
                    self.deadlines.changed(ScheduleCause::EligibilityChanged);
                }
                self.bind_client(key, connection, job)
            }
            Request::Resume { ticket } => {
                let job = self.store.ticket_job(&ticket)?.ok_or("unknown ticket")?;
                if self.client_owned(job) && self.peers.client(job) != Some(key) {
                    self.deadlines.changed(ScheduleCause::EligibilityChanged);
                }
                self.bind_client(key, connection, job)
            }
            Request::Registered { attempt, pgid } => {
                match self.runtime.registered(&self.store, attempt, pgid)? {
                    Registration::Accepted { changed } => {
                        connection.kind = Kind::Keeper(attempt);
                        self.peers.bind_keeper(attempt.job, key);
                        self.deadlines
                            .cancel(Deadline::ResumeGraceEnded(attempt.job));
                        self.deadlines
                            .cancel(Deadline::StartingStalled(attempt.job));
                        if changed {
                            self.deadlines.changed(ScheduleCause::StateChanged);
                        }
                        Ok(Response::Go)
                    }
                    Registration::Rejected => {
                        connection.close = true;
                        Ok(Response::Rejected)
                    }
                }
            }
            Request::Ending { attempt } => {
                if self
                    .runtime
                    .engine
                    .attempts
                    .get(&attempt.job)
                    .is_some_and(|a| a.id == attempt && !a.phase.terminal())
                {
                    self.runtime.stop_steps(&self.store, attempt.job)?;
                    self.deadlines.changed(ScheduleCause::StateChanged);
                }
                connection.close = true;
                Ok(Response::Committed)
            }
            Request::Finished { attempt } => {
                if !self
                    .runtime
                    .engine
                    .attempts
                    .get(&attempt.job)
                    .is_some_and(|a| a.id == attempt && !a.phase.terminal())
                {
                    connection.close = true;
                    return Ok(Response::Committed);
                }
                connection.kind = Kind::Keeper(attempt);
                self.peers.bind_keeper(attempt.job, key);
                if self.runtime.finished(&self.store, attempt)? {
                    self.deadlines.changed(ScheduleCause::CapacityChanged);
                }
                if self
                    .store
                    .get_job(attempt.job)?
                    .is_some_and(|j| j.state.is_terminal() || j.requeue_count != attempt.generation)
                {
                    connection.close = true;
                    Ok(Response::Committed)
                } else {
                    Ok(Response::Accepted {
                        job_id: attempt.job,
                    })
                }
            }
            Request::Abort { attempt } => {
                if self.runtime.keeper_lost(&self.store, attempt)? {
                    self.deadlines.changed(ScheduleCause::StateChanged);
                    self.unconnected(attempt.job)?;
                }
                connection.close = true;
                Ok(Response::Rejected)
            }
            Request::SubmitBatch(request) => self.submit_batch(connection, request),
            Request::WaitSubmission { job_id } => self.peers.observe(
                key,
                connection,
                job_id,
                self.store.submission_members(job_id)?,
            ),

            Request::Cancel { job_id } => {
                let job_id = self.store.execution_owner(job_id)?;
                let changed = if self.client_owned(job_id) {
                    self.runtime.end_unstarted(
                        &self.store,
                        job_id,
                        super::engine::EndReason::Cancelled,
                    )?
                } else {
                    self.runtime.cancel(&self.store, job_id)?
                };
                if !changed {
                    return Err(format!("job {job_id} was not found or already finished").into());
                }
                self.deadlines.changed(ScheduleCause::StateChanged);
                connection.close = true;
                Ok(Response::Cancelled { job_id })
            }
            Request::SignalJob {
                job_id,
                signal,
                scope,
            } => {
                nix::sys::signal::Signal::try_from(signal)?;
                let record = self.store.get_job(job_id)?.ok_or("job not found")?;
                if record.state.is_terminal() {
                    return Err("job is already finished".into());
                }
                let steps = self.store.list_steps(job_id)?;
                let mut targets = std::collections::BTreeMap::new();
                let mut exclude = Vec::new();
                for step in steps {
                    if let Some(pid) = self
                        .peers
                        .ticket(step.id)
                        .and_then(|ticket| ticket_pid(ticket))
                    {
                        exclude.push(pid);
                    }
                    if !matches!(scope, crate::proto::ipc::SignalScope::Batch)
                        && !step.state.is_terminal()
                    {
                        targets.insert(self.store.execution_owner(step.id)?, false);
                    }
                }
                if record.parent_job_id.is_some()
                    || matches!(scope, crate::proto::ipc::SignalScope::Full)
                {
                    targets.insert(self.store.execution_owner(job_id)?, false);
                } else if !record.allocation_only
                    && matches!(scope, crate::proto::ipc::SignalScope::Batch)
                {
                    targets.insert(job_id, true);
                }
                for (job, roots_only) in targets {
                    if let Some(keeper) = self
                        .peers
                        .keeper(job)
                        .and_then(|key| self.peers.live.get_mut(&key))
                    {
                        keeper.channel.send(&Response::Signal {
                            signal,
                            roots_only,
                            exclude: exclude.clone(),
                        })?;
                    }
                }
                connection.close = true;
                Ok(Response::Submitted { job_id })
            }
            Request::HoldJob { job_id } => {
                let before = self.store.get_job(job_id)?.ok_or("job missing")?;
                self.store.hold_job(job_id)?;
                if !before.held {
                    self.deadlines.changed(ScheduleCause::EligibilityChanged);
                }
                connection.close = true;
                Ok(Response::Submitted { job_id })
            }
            Request::ReleaseJob { job_id } => {
                let before = self.store.get_job(job_id)?.ok_or("job missing")?;
                self.store.release_job(job_id)?;
                if before.held {
                    self.deadlines.changed(ScheduleCause::EligibilityChanged);
                }
                connection.close = true;
                Ok(Response::Submitted { job_id })
            }
            Request::UpdateJob {
                job_id,
                name,
                partition,
                time_limit_secs,
                priority,
                nice,
            } => {
                if time_limit_secs.is_some_and(|v| v == 0 || v > i64::MAX as u64) {
                    return Err("TimeLimit must be a positive planned duration".into());
                }
                let before = self.store.get_job(job_id)?.ok_or("job missing")?;
                let changed = name.as_ref().is_some_and(|v| *v != before.name)
                    || partition.as_ref().is_some_and(|v| *v != before.partition)
                    || time_limit_secs.is_some_and(|v| Some(v) != before.time_limit_secs)
                    || priority.is_some()
                    || nice.is_some();
                self.store.update_job_fields(
                    job_id,
                    name.as_deref(),
                    partition.as_deref(),
                    time_limit_secs,
                    priority,
                    nice,
                )?;
                if changed {
                    self.deadlines.changed(ScheduleCause::OrderingChanged);
                }
                connection.close = true;
                Ok(Response::Submitted { job_id })
            }
            _ => unreachable!(),
        }
    }
    fn submit_batch(
        &mut self,
        connection: &mut Connection,
        request: SubmitRequest,
    ) -> Result<Response> {
        validate(&self.store, &request, None)?;
        let job_id = self.store.create_job(request)?;
        self.deadlines.changed(ScheduleCause::Submitted);
        connection.close = true;
        Ok(Response::Submitted { job_id })
    }
    fn start(&mut self, id: i64, mut gpu_ids: Vec<u32>) -> Result<()> {
        let job = self.store.get_job(id)?.ok_or("job missing")?;
        if job.exclusive {
            gpu_ids = (0..job.allocation(self.store.config())[2] as u32).collect();
        }
        if job.allocation_only || job.parent_job_id.is_some() {
            if self.peers.client(id).is_none() {
                return Ok(());
            }
            self.runtime.start_attached(&self.store, &job, gpu_ids)?;
        } else if let Err(error) = self.runtime.launch(&self.store, &job, gpu_ids) {
            self.runtime
                .launch_failed(&self.store, id, error.to_string())?;
        }
        self.arm_starting(id);
        self.deadlines.changed(ScheduleCause::StateChanged);
        Ok(())
    }

    fn arm_starting(&mut self, job: i64) {
        if self.client_owned(job) {
            self.deadlines.monotonic(
                Deadline::StartingStalled(job),
                Instant::now() + Duration::from_secs(2),
            );
        }
    }
    fn schedule(&mut self) -> Result<()> {
        let config = self.store.config();
        let totals = config.capacity();
        let used = self.runtime.engine.usage();
        let free = std::array::from_fn(|i| totals[i].saturating_sub(used[i]));
        let active = self.store.view().reserved_jobs()?;
        let exclusive = active.iter().any(|r| r.exclusive);
        let now = crate::util::time::now_ts();
        if config.unavailable_reason.is_none()
            && !exclusive
            && self.store.view().fitting_pending(free, now)?
        {
            let mut plan = super::query::planning_snapshot(&self.store.view())?;
            for (id, decision) in plan.decisions {
                if decision == super::backfill::Decision::Start {
                    self.start(id, plan.gpu_ids.remove(&id).unwrap_or_default())?;
                }
            }
        }
        for step in self.store.pending_steps()? {
            if self.store.config().unavailable_reason.is_none()
                && self.peers.client(step.id).is_some()
                && self.store.step_ready(&step)?
            {
                self.start(step.id, Vec::new())?;
            }
        }
        self.deadlines.clear_wall();
        if let Some((job, at)) = self.store.view().next_begin(now)? {
            self.deadlines.wall(Deadline::BeginReached(job), at, now);
        }
        if self.store.view().has_pending()? {
            let priority = &self.store.config().priority;
            if priority.kind == "multifactor" && priority.age > 0 {
                self.deadlines
                    .wall(Deadline::PriorityRefresh, now + 300, now);
            }
            for row in self.store.view().reserved_jobs()? {
                if let Some(at) = row.end
                    && let Some(attempt) = self.runtime.engine.attempts.get(&row.id)
                {
                    self.deadlines
                        .wall(Deadline::PlannedDurationExpired(attempt.id), at, now);
                }
            }
        }
        Ok(())
    }
    fn publish(&mut self) -> Result<()> {
        for job in self
            .peers
            .publish(&self.runtime.engine, &self.store, self.runtime.cgroups())?
        {
            self.deadlines.cancel(Deadline::ResumeGraceEnded(job));
        }
        Ok(())
    }
}

fn raise_limit() -> Result<()> {
    let mut limit: libc::rlimit = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let target = limit.rlim_cur.max(limit.rlim_max.min(4096));
    if target != limit.rlim_cur {
        limit.rlim_cur = target;
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } < 0 {
            eprintln!(
                "cannot raise descriptor limit: {}",
                std::io::Error::last_os_error()
            );
        }
    }
    Ok(())
}
fn ticket_pid(ticket: &str) -> Option<i32> {
    ticket.split('-').next()?.parse().ok()
}

fn validate(store: &Store, submission: &SubmitRequest, parent: Option<i64>) -> Result<()> {
    if parent.is_none()
        && !submission
            .time_limit_secs
            .is_some_and(|v| v > 0 && v <= i64::MAX as u64)
    {
        return Err("a positive planned duration (-t/--time or #SBATCH -t) is required; zero and unlimited are not allowed".into());
    }
    if let Some(spec) = &submission.dependency {
        validate_dependency(spec)?;
        for id in spec
            .split(',')
            .filter(|clause| !clause.eq_ignore_ascii_case("singleton"))
            .flat_map(|clause| clause.split(':').skip(1))
        {
            if store.view().dependency_rows(id)?.is_empty() {
                return Err(format!("dependency job does not exist: {id}").into());
            }
        }
    }
    let config = store.config();
    if let Some(reason) = &config.unavailable_reason {
        return Err(format!("node unavailable: {reason}").into());
    }
    if let Some(reason) = config.partition_error(&submission.partition) {
        return Err(format!("partition {} unavailable: {reason}", submission.partition).into());
    }
    if let Some(message) = resource_shortfall(
        config,
        &submission.partition,
        submission.requested_cpus,
        submission.requested_tasks,
        submission.requested_memory_mb,
        (submission.requested_gpus, submission.requested_shards),
        (config.total_cpus, config.total_memory_mb, config.total_gpus),
    ) {
        return Err(message.into());
    }
    Ok(())
}

fn resource_shortfall(
    config: &AppConfig,
    partition: &str,
    cpus: Cpu,
    tasks: u32,
    memory_mb: u64,
    (gpus, shards): (u32, u32),
    available: (u32, u64, u32),
) -> Option<String> {
    let gpu_total = if config.is_gpu_partition(partition) {
        available.2
    } else {
        0
    };
    let requested = cpus.for_tasks(tasks);
    if requested.0 > Cpu::whole(available.0).0 {
        return Some(format!(
            "requested CPUs: {requested}, available total: {} (partition {partition})",
            available.0
        ));
    }
    for (resource, requested, total) in [
        ("memory (MB)", memory_mb, available.1),
        ("GPUs", u64::from(gpus), u64::from(gpu_total)),
    ] {
        if requested > total {
            return Some(format!(
                "requested {resource}: {requested}, available total: {total} (partition {partition})"
            ));
        }
    }
    let shard_total = if gpu_total > 0 {
        config.shards_per_gpu
    } else {
        0
    };
    if shards > shard_total {
        return Some(format!(
            "requested shards: {shards}, available per GPU: {shard_total} (partition {partition}); MSLOTD_SHARDS_PER_GPU sets the count"
        ));
    }
    None
}

fn validate_dependency(spec: &str) -> Result<()> {
    for clause in spec.split(',').map(str::trim) {
        if clause.eq_ignore_ascii_case("singleton") {
            continue;
        }
        let valid = clause.split_once(':').is_some_and(|(kind, ids)| {
            matches!(kind, "after" | "afterany" | "afterok" | "afternotok")
                && ids.split(':').all(|id| !id.trim().is_empty())
        });
        if !valid {
            return Err(crate::app::error::MslotdError::from(format!(
                "invalid dependency: {spec}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_failed_projection_preserves_the_result_for_retry() {
        let root = std::env::temp_dir().join(format!("projection-{}", std::process::id()));
        let mut config = AppConfig::load().unwrap();
        config.run_dir = root.join("run");
        config.jobs_dir = root.join("lib/jobs");
        config.db_path = root.join("lib/state.db");
        config.socket_path = root.join("run/sock");
        let store = Store::open(config.clone()).unwrap();
        let conn = rusqlite::Connection::open(&config.db_path).unwrap();
        conn.execute_batch("INSERT INTO jobs(id,name,state,command,cwd,requested_cpus,requested_memory_mb,requested_gpus,submit_time,time_limit_secs) VALUES(1,'done','RUNNING','true','/tmp',1,1,0,0,60); CREATE TRIGGER fail BEFORE UPDATE ON jobs BEGIN SELECT RAISE(ABORT,'injected projection failure'); END;").unwrap();
        let mut runtime = KeeperRuntime::new(&config.socket_path.to_string_lossy()).unwrap();
        runtime
            .engine
            .insert(super::super::engine::Attempt {
                id: AttemptId {
                    job: 1,
                    generation: 0,
                },
                parent: None,
                phase: Phase::Terminal {
                    completion: Some(super::super::keeper::Completion::Exited(23)),
                    reason: super::super::engine::EndReason::Natural,
                },
                requeue: false,
            })
            .unwrap();
        let mut server = Server::new(store, runtime).unwrap();
        let error = server.reconcile().unwrap_err();
        server.incident(error);
        assert!(server.runtime.engine.attempts[&1].phase.terminal());
        assert_eq!(server.runtime.engine.usage(), [0, 0, 0]);
        assert!(next_wake(&server.deadlines).monotonic.is_some());
        conn.execute_batch("DROP TRIGGER fail").unwrap();
        server.reconcile().unwrap();
        let result: (String, i32) = conn
            .query_row("SELECT state,exit_code FROM jobs WHERE id=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(result, ("FAILED".into(), 23));
        conn.execute_batch("INSERT INTO jobs(id,name,state,command,cwd,requested_cpus,requested_memory_mb,requested_gpus,submit_time,time_limit_secs) VALUES(2,'starting','CONFIGURING','true','/tmp',1,1,0,0,60); CREATE TRIGGER fail BEFORE UPDATE ON jobs BEGIN SELECT RAISE(ABORT,'injected registration failure'); END;").unwrap();
        let id = AttemptId {
            job: 2,
            generation: 0,
        };
        server
            .runtime
            .engine
            .insert(super::super::engine::Attempt {
                id,
                parent: None,
                phase: Phase::Starting { reservation: None },
                requeue: false,
            })
            .unwrap();
        assert!(server.runtime.registered(&server.store, id, 42).is_err());
        conn.execute_batch("DROP TRIGGER fail").unwrap();
        assert!(matches!(
            server.runtime.registered(&server.store, id, 42).unwrap(),
            Registration::Accepted { changed: false }
        ));
        assert_eq!(
            conn.query_row::<String, _, _>("SELECT state FROM jobs WHERE id=2", [], |r| r.get(0))
                .unwrap(),
            "RUNNING"
        );
        drop(server);
        drop(conn);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn empty_input_and_queries_do_not_run_admission_write_or_arm_a_wake() {
        for count in [0, 1000] {
            let root = std::env::temp_dir().join(format!("ed-idle-{}-{count}", std::process::id()));
            let mut config = AppConfig::load().unwrap();
            config.run_dir = root.join("run");
            config.jobs_dir = root.join("lib/jobs");
            config.db_path = root.join("lib/state.db");
            config.socket_path = root.join("run/sock");
            let store = Store::open(config.clone()).unwrap();
            let conn = rusqlite::Connection::open(&config.db_path).unwrap();
            if count > 0 {
                conn.execute_batch("WITH RECURSIVE ids(id) AS (VALUES(1) UNION ALL SELECT id+1 FROM ids WHERE id<1000) INSERT INTO jobs(id,name,state,command,cwd,held,requested_cpus,requested_memory_mb,requested_gpus,submit_time,time_limit_secs) SELECT id,'pending','PENDING','true','/tmp',1,1,1,0,0,60 FROM ids").unwrap();
            }
            conn.execute("UPDATE jobs SET partition=?1", [config.default_partition()])
                .unwrap();
            let mut server = Server::new(
                store,
                KeeperRuntime::new(&config.socket_path.to_string_lossy()).unwrap(),
            )
            .unwrap();
            let version: i64 = conn
                .query_row("PRAGMA data_version", [], |r| r.get(0))
                .unwrap();
            assert!(!server.apply_ready().unwrap());
            assert_eq!(
                next_wake(&server.deadlines),
                super::super::deadlines::NextWake::default()
            );
            let (client, peer) = std::os::unix::net::UnixStream::pair().unwrap();
            let mut connection = Connection::new(Channel::new(client).unwrap());
            for request in [
                Request::ListJobs {
                    estimate_start: false,
                    states: None,
                    ids: None,
                    user_name: None,
                    partitions: None,
                },
                Request::NodeInfo,
                Request::ListAccountingJobs {
                    states: None,
                    ids: None,
                    user_name: None,
                    partitions: None,
                    start_time: None,
                    end_time: None,
                },
            ] {
                let response = server.dispatch(1, &mut connection, request).unwrap();
                assert!(matches!(
                    response,
                    Response::Jobs { .. } | Response::NodeInfo { .. }
                ));
                assert!(!server.apply_ready().unwrap());
                assert_eq!(
                    next_wake(&server.deadlines),
                    super::super::deadlines::NextWake::default()
                );
            }
            let after: i64 = conn
                .query_row("PRAGMA data_version", [], |r| r.get(0))
                .unwrap();
            assert_eq!(after, version);
            assert!(server.runtime.engine.attempts.is_empty());
            if count == 0 {
                let id = AttemptId {
                    job: 1,
                    generation: 0,
                };
                server
                    .runtime
                    .engine
                    .insert(super::super::engine::Attempt {
                        id,
                        parent: None,
                        phase: Phase::Running {
                            reservation: Some(super::super::engine::Reservation {
                                declared: [1, 0, 0],
                                gpu_ids: vec![],
                            }),
                            pgid: 42,
                        },
                        requeue: false,
                    })
                    .unwrap();
                server.peers.attach(1, "ticket".into());
                let at = Instant::now() + Duration::from_secs(5);
                server
                    .deadlines
                    .monotonic(Deadline::ResumeGraceEnded(1), at);
                assert!(
                    matches!(server.bind_client(1,&mut connection,1).unwrap(),Response::KeeperBound{attempt} if attempt==id)
                );
                assert_eq!(next_wake(&server.deadlines).monotonic, Some(at));
                assert_eq!(
                    server.deadlines.consume(0, at),
                    vec![Deadline::ResumeGraceEnded(1)]
                );
            }
            drop(peer);
            drop(server);
            drop(conn);
            fs::remove_dir_all(root).unwrap();
        }
    }
}

#[cfg(test)]
mod planning_tests {
    use super::*;
    use crate::runtime::keeper::AttemptId;
    #[test]
    fn planning_pass_excludes_execution_data() {
        for count in [100, 1000] {
            let root = std::env::temp_dir().join(format!("ed-plan-{}-{count}", std::process::id()));
            let mut config = AppConfig::load().unwrap();
            config.run_dir = root.join("run");
            config.jobs_dir = root.join("lib/jobs");
            config.db_path = root.join("lib/state.db");
            config.socket_path = root.join("run/sock");
            config.total_cpus = 1;
            config.total_memory_mb = 1;
            config.total_gpus = 0;
            let store = Store::open(config.clone()).unwrap();
            let conn = rusqlite::Connection::open(&config.db_path).unwrap();
            conn.execute("INSERT INTO jobs(id,name,state,command,cwd,requested_cpus,requested_memory_mb,requested_gpus,submit_time,time_limit_secs,start_time,reserved,export_env) VALUES(1,'running','RUNNING','true','/tmp',1,1,0,0,3600,?1,1,'invalid json')",[crate::util::time::now_ts()]).unwrap();
            conn.execute(&format!("WITH RECURSIVE ids(id) AS (VALUES(2) UNION ALL SELECT id+1 FROM ids WHERE id<{}) INSERT INTO jobs(id,name,state,command,cwd,requested_cpus,requested_memory_mb,requested_gpus,submit_time,time_limit_secs,export_env) SELECT id,'pending','PENDING','true','/tmp',1,1,0,0,3600,'invalid json' FROM ids",count+1),[]).unwrap();
            conn.execute("UPDATE jobs SET partition=?1", [config.default_partition()])
                .unwrap();
            let mut runtime = KeeperRuntime::new(&config.socket_path.to_string_lossy()).unwrap();
            runtime
                .engine
                .insert(super::super::engine::Attempt {
                    id: AttemptId {
                        job: 1,
                        generation: 0,
                    },
                    parent: None,
                    phase: Phase::Running {
                        reservation: Some(super::super::engine::Reservation {
                            declared: [1, 1, 0],
                            gpu_ids: vec![],
                        }),
                        pgid: 42,
                    },
                    requeue: false,
                })
                .unwrap();
            let mut server = Server::new(store, runtime).unwrap();
            let version: i64 = conn
                .query_row("PRAGMA data_version", [], |r| r.get(0))
                .unwrap();
            for _ in 0..5 {
                server.deadlines.changed(ScheduleCause::Submitted);
                server.store.view().take_planning_reads();
                let started = Instant::now();
                assert!(server.apply_ready().unwrap());
                let elapsed = started.elapsed();
                assert_eq!(server.store.view().take_planning_reads(), 0);
                assert_eq!(server.runtime.engine.attempts.len(), 1);
                assert_eq!(
                    conn.query_row::<i64, _, _>("PRAGMA data_version", [], |r| r.get(0))
                        .unwrap(),
                    version
                );
                eprintln!("admission rows={count} elapsed_ns={}", elapsed.as_nanos());
            }
            drop(server);
            drop(conn);
            fs::remove_dir_all(root).unwrap();
        }
    }
}
