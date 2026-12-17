use super::Completion;
use crate::runtime::engine::EndReason;
use std::time::Instant;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Phase {
    Gated,
    Running,
    Paused,
    Stopping,
    Killing,
    Draining,
    Delivering { tasks: Vec<Completion> },
    Publishing,
    Published,
}

#[derive(Debug)]
pub(super) enum Event {
    Go,
    Continue,
    Stop {
        reason: EndReason,
        until: Instant,
        signal: i32,
    },
    ClientLost,
    OwnerLost,
    TaskStopped {
        terminal_request: bool,
    },
    TasksExited,
    Reaped(std::result::Result<Vec<Completion>, String>),
    OutputComplete(Option<String>),
    Published,
    Deadline,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Effect {
    Release,
    Continue,
    Signal(i32),
    Kill,
    AbandonOutput,
    SuspendClient,
    Drain,
    Publish {
        tasks: Vec<Completion>,
        reason: EndReason,
        output_error: Option<String>,
    },
}

pub(super) struct Session {
    phase: Phase,
    reason: EndReason,
    deadline: Option<Instant>,
}
impl Session {
    pub fn new() -> Self {
        Self {
            phase: Phase::Gated,
            reason: EndReason::Natural,
            deadline: None,
        }
    }
    pub fn phase(&self) -> &Phase {
        &self.phase
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
    pub fn waits_for_tasks(&self) -> bool {
        matches!(
            self.phase,
            Phase::Gated | Phase::Running | Phase::Paused | Phase::Stopping | Phase::Killing
        )
    }
    pub fn on(&mut self, event: Event) -> Option<Effect> {
        use Effect as F;
        use Event as E;
        use Phase as P;
        match event {
            E::Go if self.phase == P::Gated => {
                self.phase = P::Running;
                Some(F::Release)
            }
            E::Continue if matches!(self.phase, P::Running | P::Paused) => {
                self.phase = P::Running;
                Some(F::Continue)
            }
            E::TaskStopped {
                terminal_request: true,
            } if self.phase == P::Running => Some(F::Continue),
            E::TaskStopped {
                terminal_request: false,
            } if self.phase == P::Running => {
                self.phase = P::Paused;
                Some(F::SuspendClient)
            }
            E::Stop {
                reason,
                until,
                signal,
            } if self.waits_for_tasks() && !matches!(self.phase, P::Stopping | P::Killing) => {
                self.reason = reason;
                self.phase = P::Stopping;
                self.deadline = Some(until);
                Some(F::Signal(signal))
            }
            E::ClientLost if matches!(self.phase, P::Delivering { .. }) => {
                if self.reason == EndReason::Natural {
                    self.reason = EndReason::ClientGone;
                }
                self.deadline = None;
                Some(F::AbandonOutput)
            }
            E::Stop { reason, until, .. } if matches!(self.phase, P::Delivering { .. }) => {
                if self.reason == EndReason::Natural {
                    self.reason = reason;
                    self.deadline = Some(until);
                }
                None
            }
            E::OwnerLost if self.waits_for_tasks() => {
                self.reason = EndReason::KeeperLost;
                self.phase = P::Killing;
                self.deadline = None;
                Some(F::Kill)
            }
            E::ClientLost if self.waits_for_tasks() => {
                if self.reason == EndReason::Natural {
                    self.reason = EndReason::ClientGone;
                }
                self.phase = P::Killing;
                self.deadline = None;
                Some(F::Kill)
            }
            E::Deadline if matches!(self.phase, P::Stopping) => {
                self.phase = P::Killing;
                self.deadline = None;
                Some(F::Kill)
            }
            E::Deadline if matches!(self.phase, P::Delivering { .. }) => {
                self.deadline = None;
                Some(F::AbandonOutput)
            }
            E::TasksExited if self.waits_for_tasks() => {
                self.phase = P::Draining;
                Some(F::Drain)
            }
            E::Reaped(tasks) if self.phase == P::Draining => {
                let tasks = tasks.unwrap_or_else(|_| {
                    if self.reason == EndReason::Natural {
                        self.reason = EndReason::KeeperLost;
                    }
                    Vec::new()
                });
                self.phase = P::Delivering { tasks };
                None
            }
            E::OutputComplete(output_error) => {
                let old = std::mem::replace(&mut self.phase, P::Publishing);
                if let P::Delivering { tasks } = old {
                    self.deadline = None;
                    Some(F::Publish {
                        tasks,
                        reason: self.reason.clone(),
                        output_error: if self.reason == EndReason::Natural {
                            output_error
                        } else {
                            None
                        },
                    })
                } else {
                    self.phase = old;
                    None
                }
            }
            E::Published if self.phase == P::Publishing => {
                self.phase = P::Published;
                None
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn delivery_keeps_natural_output_and_bounds_cancelled_output() {
        for cancel_before_reap in [false, true] {
            let mut session = Session::new();
            session.on(Event::Go);
            let until = Instant::now();
            let stop = || Event::Stop {
                reason: EndReason::Cancelled,
                until,
                signal: 15,
            };
            if cancel_before_reap {
                session.on(stop());
            }
            session.on(Event::TasksExited);
            session.on(Event::Reaped(Ok(vec![Completion::Exited(0)])));
            if !cancel_before_reap {
                assert_eq!(session.deadline(), None);
                session.on(stop());
            }
            assert_eq!(session.deadline(), Some(until));
            session.on(Event::Stop {
                reason: EndReason::Cancelled,
                until: until + std::time::Duration::from_secs(99),
                signal: 15,
            });
            assert_eq!(session.deadline(), Some(until));
            assert_eq!(session.on(Event::Deadline), Some(Effect::AbandonOutput));
            assert_eq!(session.deadline(), None);
            assert_eq!(
                session.on(Event::OutputComplete(Some("discarded".into()))),
                Some(Effect::Publish {
                    tasks: vec![Completion::Exited(0)],
                    reason: EndReason::Cancelled,
                    output_error: None
                })
            );
        }
    }
    #[test]
    fn client_loss_interrupts_delivery_without_overwriting_cancellation() {
        let mut session = Session::new();
        session.on(Event::Go);
        session.on(Event::TasksExited);
        session.on(Event::Reaped(Ok(vec![])));
        session.on(Event::Stop {
            reason: EndReason::Cancelled,
            until: Instant::now(),
            signal: 15,
        });
        assert_eq!(session.on(Event::ClientLost), Some(Effect::AbandonOutput));
        assert_eq!(
            session.on(Event::OutputComplete(None)),
            Some(Effect::Publish {
                tasks: vec![],
                reason: EndReason::Cancelled,
                output_error: None
            })
        );
    }
    #[test]
    fn gate_cancel_drain_and_publication_are_ordered() {
        let mut s = Session::new();
        assert_eq!(s.on(Event::OutputComplete(None)), None);
        assert_eq!(s.on(Event::ClientLost), Some(Effect::Kill));
        assert_eq!(s.on(Event::Go), None);
        assert_eq!(s.on(Event::TasksExited), Some(Effect::Drain));
        assert_eq!(s.on(Event::OutputComplete(None)), None);
        s.on(Event::Reaped(Ok(vec![Completion::Signalled(9)])));
        assert_eq!(
            s.on(Event::OutputComplete(None)),
            Some(Effect::Publish {
                tasks: vec![Completion::Signalled(9)],
                reason: EndReason::ClientGone,
                output_error: None
            })
        );
        s.on(Event::Published);
        assert_eq!(s.on(Event::ClientLost), None);
        assert_eq!(s.phase(), &Phase::Published);
    }
    #[test]
    fn terminal_request_resumes_but_user_stop_is_visible() {
        let mut s = Session::new();
        assert_eq!(s.on(Event::Go), Some(Effect::Release));
        assert_eq!(
            s.on(Event::TaskStopped {
                terminal_request: true
            }),
            Some(Effect::Continue)
        );
        assert_eq!(s.phase(), &Phase::Running);
        assert_eq!(
            s.on(Event::TaskStopped {
                terminal_request: false
            }),
            Some(Effect::SuspendClient)
        );
        assert_eq!(s.phase(), &Phase::Paused);
        assert_eq!(s.on(Event::Continue), Some(Effect::Continue));
    }
    #[test]
    fn a_repeated_stop_cannot_extend_its_deadline() {
        let mut s = Session::new();
        s.on(Event::Go);
        let until = Instant::now();
        assert_eq!(
            s.on(Event::Stop {
                reason: EndReason::Cancelled,
                until,
                signal: 15
            }),
            Some(Effect::Signal(15))
        );
        assert_eq!(
            s.on(Event::Stop {
                reason: EndReason::Cancelled,
                until: until + std::time::Duration::from_secs(99),
                signal: 15
            }),
            None
        );
        assert_eq!(s.deadline(), Some(until));
        assert_eq!(s.on(Event::Deadline), Some(Effect::Kill));
        assert_eq!(s.deadline(), None);
    }
}
