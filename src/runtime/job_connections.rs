use super::{
    engine::{EndReason, Engine, Phase},
    keeper::{AttemptId, ProcessIdentity},
};
use crate::app::error::Result;
use crate::model::job::JobState;
use crate::proto::{
    channel::Channel,
    ipc::{Request, Response},
};
use crate::store::Store;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Notice {
    None,
    Started(AttemptId),
    Stopping,
}

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Initial,
    Client(i64),
    Keeper(AttemptId),
    Observer,
    Query,
}
pub(super) struct Connection {
    pub channel: Channel,
    pub kind: Kind,
    pub close: bool,
    notice: Notice,
}
impl Connection {
    pub fn new(channel: Channel) -> Self {
        Self {
            channel,
            kind: Kind::Initial,
            close: false,
            notice: Notice::None,
        }
    }
    pub fn descriptor(&self) -> nix::libc::pollfd {
        let mut descriptor = self.channel.descriptor();
        if self.close {
            descriptor.events &= !nix::libc::POLLIN;
        }
        descriptor
    }
    pub fn serve(
        &mut self,
        events: i16,
        mut dispatch: impl FnMut(&mut Self, Request) -> Response,
    ) -> Result<()> {
        self.channel.ready(events);
        self.channel.flush()?;
        if !self.close {
            while let Some(request) = self.channel.receive::<Request>()? {
                let response = dispatch(self, request);
                self.channel.send(&response)?;
                if self.close {
                    break;
                }
            }
        }
        self.channel.flush()?;
        if events & (nix::libc::POLLHUP | nix::libc::POLLERR | nix::libc::POLLNVAL) != 0 {
            return Err("connection ended".into());
        }
        Ok(())
    }
    fn notify(&mut self, response: Response) {
        if let Err(error) = self.channel.send(&response) {
            eprintln!("notification: {error}");
            self.close = true;
        }
    }
}
pub(super) struct Subscription {
    pending: BTreeSet<i64>,
    code: i32,
}

#[derive(Default)]
struct Peers {
    ticket: Option<String>,
    client: Option<u64>,
    keeper: Option<u64>,
    identity: Option<ProcessIdentity>,
}
#[derive(Default)]
pub(super) struct JobConnections {
    jobs: BTreeMap<i64, Peers>,
    pub live: BTreeMap<u64, Connection>,
    pub observers: BTreeMap<u64, Subscription>,
    next_key: u64,
}
impl JobConnections {
    pub fn restored(tickets: impl IntoIterator<Item = (i64, String)>) -> Self {
        Self {
            jobs: tickets
                .into_iter()
                .map(|(job, ticket)| {
                    (
                        job,
                        Peers {
                            ticket: Some(ticket),
                            ..Peers::default()
                        },
                    )
                })
                .collect(),
            ..Self::default()
        }
    }
    pub fn insert(&mut self, channel: Channel) {
        self.next_key += 1;
        self.live.insert(self.next_key, Connection::new(channel));
    }
    pub fn client_response(
        connection: &mut Connection,
        job: i64,
        engine: &Engine,
        store: &Store,
        cgroups: &BTreeMap<AttemptId, PathBuf>,
    ) -> Result<Response> {
        if let Some(a) = engine.attempts.get(&job) {
            match &a.phase {
                Phase::Starting { .. } => {
                    connection.notice = Notice::Started(a.id);
                    return Ok(Response::Start {
                        config: Box::new(store.config().clone()),
                        job: Box::new(store.get_job(job)?.ok_or("job missing")?),
                        cgroup: cgroups
                            .get(&a.id)
                            .map(|path| path.to_string_lossy().into_owned()),
                    });
                }
                Phase::Running { .. } | Phase::Draining { .. } => {
                    return Ok(Response::KeeperBound { attempt: a.id });
                }
                Phase::Terminal { reason, .. } => {
                    return Ok(Self::terminal_response(job, reason));
                }
                _ => {}
            }
        }
        if store
            .get_job(job)?
            .is_some_and(|job| job.state.is_terminal())
        {
            return Ok(Response::Rejected);
        }
        Ok(Response::Accepted { job_id: job })
    }
    pub fn observe(
        &mut self,
        key: u64,
        connection: &mut Connection,
        job_id: i64,
        rows: Vec<(i64, JobState, Option<i32>)>,
    ) -> Result<Response> {
        let mut sub = Subscription {
            pending: Default::default(),
            code: 0,
        };
        for (id, state, code) in rows {
            if state.is_terminal() {
                if state != JobState::Completed {
                    sub.code = sub.code.max(code.unwrap_or(1).max(1));
                }
            } else {
                sub.pending.insert(id);
            }
        }
        if sub.pending.is_empty() {
            connection.close = true;
            return Ok(Response::TerminalSummary { code: sub.code });
        }
        connection.kind = Kind::Observer;
        self.observers.insert(key, sub);
        Ok(Response::Accepted { job_id })
    }
    pub fn publish(
        &mut self,
        engine: &Engine,
        store: &Store,
        cgroups: &BTreeMap<AttemptId, PathBuf>,
    ) -> Result<Vec<i64>> {
        for (job, key) in self.clients() {
            let Some(connection) = self.live.get_mut(&key) else {
                continue;
            };
            if let Some(a) = engine.attempts.get(&job) {
                match &a.phase {
                    Phase::Starting { .. } if connection.notice != Notice::Started(a.id) => {
                        let response =
                            Self::client_response(connection, job, engine, store, cgroups)?;
                        connection.notify(response);
                    }
                    Phase::Running { .. } | Phase::Draining { .. } => {
                        connection.notify(Response::KeeperBound { attempt: a.id });
                        connection.close = true;
                    }
                    Phase::Terminal { reason, .. } => {
                        connection.notify(Self::terminal_response(job, reason));
                        connection.close = true;
                    }
                    _ => {}
                }
            }
        }
        for (job, key) in self.keepers() {
            let Some(connection) = self.live.get_mut(&key) else {
                continue;
            };
            match engine.attempts.get(&job).map(|a| &a.phase) {
                Some(Phase::Draining { reason, .. }) if connection.notice != Notice::Stopping => {
                    connection.notify(Response::Stop {
                        reason: reason.clone(),
                    });
                    connection.notice = Notice::Stopping;
                }
                Some(Phase::Terminal { .. } | Phase::Pending) => {
                    connection.notify(Response::Committed);
                    connection.close = true;
                }
                _ => {}
            }
        }
        let terminal = engine
            .attempts
            .values()
            .filter(|a| a.phase.terminal())
            .map(|a| a.id.job)
            .collect::<Vec<_>>();
        for &job in &terminal {
            self.terminal(job);
            let record = store.get_job(job)?.ok_or("job missing")?;
            for sub in self.observers.values_mut() {
                if sub.pending.remove(&job) && record.state != JobState::Completed {
                    sub.code = sub.code.max(record.exit_code.unwrap_or(1).max(1));
                }
            }
        }
        let done = self
            .observers
            .iter()
            .filter(|(_, sub)| sub.pending.is_empty())
            .map(|(&key, sub)| (key, sub.code))
            .collect::<Vec<_>>();
        for (key, code) in done {
            self.observers.remove(&key);
            if let Some(c) = self.live.get_mut(&key) {
                c.notify(Response::TerminalSummary { code });
                c.close = true;
            }
        }
        Ok(terminal)
    }
    fn terminal_response(job: i64, reason: &EndReason) -> Response {
        if *reason == EndReason::ClientStopped {
            Response::Error {
                message: format!(
                    "job {job} was cancelled because the client was stopped while starting"
                ),
            }
        } else {
            Response::Rejected
        }
    }
    pub fn ticket(&self, job: i64) -> Option<&String> {
        self.jobs.get(&job)?.ticket.as_ref()
    }
    pub fn client_identity(&self, job: i64) -> Option<ProcessIdentity> {
        self.jobs.get(&job)?.identity.clone()
    }
    pub fn bind_client_identity(&mut self, job: i64, identity: Option<ProcessIdentity>) {
        self.jobs.entry(job).or_default().identity = identity;
    }
    pub fn attach(&mut self, job: i64, ticket: String) {
        self.jobs.entry(job).or_default().ticket = Some(ticket);
    }
    pub fn terminal(&mut self, job: i64) {
        if let Some(p) = self.jobs.get_mut(&job) {
            p.ticket = None;
            p.identity = None;
        }
    }
    pub fn client(&self, job: i64) -> Option<u64> {
        self.jobs.get(&job)?.client
    }
    pub fn keeper(&self, job: i64) -> Option<u64> {
        self.jobs.get(&job)?.keeper
    }
    pub fn bind_client(&mut self, job: i64, key: u64) {
        self.jobs.entry(job).or_default().client = Some(key);
    }
    pub fn bind_keeper(&mut self, job: i64, key: u64) {
        self.jobs.entry(job).or_default().keeper = Some(key);
    }
    pub fn close_client(&mut self, job: i64, key: u64) -> bool {
        self.close(job, key, true)
    }
    pub fn close_keeper(&mut self, job: i64, key: u64) -> bool {
        self.close(job, key, false)
    }
    fn close(&mut self, job: i64, key: u64, client: bool) -> bool {
        let Some(p) = self.jobs.get_mut(&job) else {
            return false;
        };
        let slot = if client { &mut p.client } else { &mut p.keeper };
        if *slot != Some(key) {
            return false;
        }
        *slot = None;
        if p.ticket.is_none() && p.client.is_none() && p.keeper.is_none() {
            self.jobs.remove(&job);
        }
        true
    }
    pub fn clients(&self) -> Vec<(i64, u64)> {
        self.jobs
            .iter()
            .filter_map(|(&j, p)| Some((j, p.client?)))
            .collect()
    }
    pub fn keepers(&self) -> Vec<(i64, u64)> {
        self.jobs
            .iter()
            .filter_map(|(&j, p)| Some((j, p.keeper?)))
            .collect()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_closing_peer_waits_only_for_its_blocked_reply() {
        use std::io::Write;
        use std::os::unix::net::UnixStream;
        let (a, mut b) = UnixStream::pair().unwrap();
        let mut connection = Connection::new(Channel::new(a).unwrap());
        connection
            .channel
            .send(&Response::Error {
                message: "x".repeat(4 * 1024 * 1024),
            })
            .unwrap();
        connection.channel.flush().unwrap();
        assert!(connection.channel.pending());
        connection.close = true;
        b.write_all(b"unfinished request").unwrap();
        let mut descriptors = [connection.descriptor()];
        crate::util::wake::poll(&mut descriptors, Some(std::time::Instant::now())).unwrap();
        assert_eq!(descriptors[0].events, nix::libc::POLLOUT);
        assert_eq!(descriptors[0].revents, 0);
        drop(b);
        let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while descriptors[0].revents == 0 {
            assert!(
                std::time::Instant::now() < until,
                "peer closure did not arrive"
            );
            crate::util::wake::poll(&mut descriptors, Some(until)).unwrap();
        }
        assert_ne!(descriptors[0].revents, 0);
        assert!(
            connection
                .serve(descriptors[0].revents, |_, _| unreachable!())
                .is_err()
        );
    }
    #[test]
    fn stale_disconnect_cannot_remove_a_new_binding() {
        let mut p = JobConnections::default();
        p.attach(1, "ticket".into());
        p.bind_client(1, 2);
        p.bind_client(1, 3);
        p.bind_keeper(1, 4);
        assert!(!p.close_client(1, 2));
        assert_eq!(p.client(1), Some(3));
        assert!(p.close_client(1, 3));
        assert_eq!(p.keeper(1), Some(4));
        assert_eq!(p.ticket(1).map(String::as_str), Some("ticket"));
        p.terminal(1);
        assert!(p.close_keeper(1, 4));
        assert!(p.jobs.is_empty());
    }
}
