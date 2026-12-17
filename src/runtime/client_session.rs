use super::keeper::AttemptId;

#[derive(Debug, PartialEq, Eq)]
enum Receipt {
    Unsubmitted,
    Accepted,
}
#[derive(Debug, PartialEq, Eq)]
enum Pending {
    Eligible,
    Suspending,
}
#[derive(Debug, PartialEq, Eq)]
enum Phase {
    Waiting { receipt: Receipt, pending: Pending },
    Starting(AttemptId),
    Bound(AttemptId),
}
#[derive(Debug)]
pub(super) enum Event {
    Accepted,
    Start(AttemptId),
    Bound(AttemptId),
    Suspend,
    Resumed,
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Effect {
    Launch { suspend: bool },
    SuspendPending,
    ResumePending,
    Signal(i32),
}
pub(super) struct Session {
    phase: Phase,
}
impl Session {
    pub fn new() -> Self {
        Self {
            phase: Phase::Waiting {
                receipt: Receipt::Unsubmitted,
                pending: Pending::Eligible,
            },
        }
    }
    pub fn accepted(&self) -> bool {
        !matches!(
            self.phase,
            Phase::Waiting {
                receipt: Receipt::Unsubmitted,
                ..
            }
        )
    }
    pub fn bound(&self) -> bool {
        matches!(self.phase, Phase::Bound(_))
    }
    pub fn suspended(&self) -> bool {
        matches!(
            self.phase,
            Phase::Waiting {
                pending: Pending::Suspending,
                ..
            }
        )
    }
    pub fn attempt(&self) -> Option<AttemptId> {
        match self.phase {
            Phase::Starting(id) | Phase::Bound(id) => Some(id),
            _ => None,
        }
    }
    pub fn on(&mut self, event: Event) -> Option<Effect> {
        match event {
            Event::Accepted => {
                if let Phase::Waiting { receipt, .. } = &mut self.phase {
                    *receipt = Receipt::Accepted;
                }
                None
            }
            Event::Start(id) if self.attempt().is_none() => {
                let suspend = self.suspended();
                self.phase = Phase::Starting(id);
                Some(Effect::Launch { suspend })
            }
            Event::Bound(id) if self.attempt() == Some(id) => {
                self.phase = Phase::Bound(id);
                None
            }
            Event::Suspend => match &mut self.phase {
                Phase::Waiting { pending, .. } => {
                    *pending = Pending::Suspending;
                    Some(Effect::SuspendPending)
                }
                _ => Some(Effect::Signal(nix::libc::SIGTSTP)),
            },
            Event::Resumed => match &mut self.phase {
                Phase::Waiting { pending, .. } => {
                    *pending = Pending::Eligible;
                    Some(Effect::ResumePending)
                }
                _ => Some(Effect::Signal(nix::libc::SIGCONT)),
            },
            _ => None,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pending_suspension_and_inflight_start_have_distinct_owners() {
        let mut s = Session::new();
        let id = AttemptId {
            job: 1,
            generation: 0,
        };
        assert_eq!(s.on(Event::Suspend), Some(Effect::SuspendPending));
        s.on(Event::Accepted);
        assert!(s.accepted());
        assert!(s.suspended());
        assert_eq!(
            s.on(Event::Start(id)),
            Some(Effect::Launch { suspend: true })
        );
        assert!(!s.suspended());
        assert_eq!(s.on(Event::Start(id)), None);
        assert_eq!(
            s.on(Event::Suspend),
            Some(Effect::Signal(nix::libc::SIGTSTP))
        );
        s.on(Event::Bound(AttemptId {
            job: 2,
            generation: 0,
        }));
        assert!(!s.bound());
        s.on(Event::Bound(id));
        assert!(s.bound());
        assert_eq!(
            s.on(Event::Resumed),
            Some(Effect::Signal(nix::libc::SIGCONT))
        );
    }
}
