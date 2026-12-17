use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::backfill::Resources;
use super::keeper::{AttemptId, Completion, Drained};
use crate::app::error::Result;

pub(crate) const MAX_BATCH_REQUEUE: u32 = 5;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Reservation {
    #[serde(with = "crate::model::cpu::resources")]
    pub declared: Resources,
    pub gpu_ids: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum EndReason {
    Natural,
    Cancelled,
    ClientGone,
    ParentEnded,
    LaunchFailed(String),
    KeeperLost,
    KeeperLostOrphansUnconfirmed,
    ClientStopped,
    NodeDown,
    OutputFailed(String),
}

impl EndReason {
    pub fn keeper_lost(&self) -> bool {
        matches!(self, Self::KeeperLost | Self::KeeperLostOrphansUnconfirmed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Phase {
    Pending,
    Starting {
        reservation: Option<Reservation>,
    },
    Running {
        reservation: Option<Reservation>,
        pgid: i32,
    },
    Draining {
        reservation: Option<Reservation>,
        pgid: Option<i32>,
        reason: EndReason,
    },
    Terminal {
        completion: Option<Completion>,
        reason: EndReason,
    },
}

impl Phase {
    pub fn reservation(&self) -> Option<&Reservation> {
        match self {
            Self::Starting { reservation }
            | Self::Running { reservation, .. }
            | Self::Draining { reservation, .. } => reservation.as_ref(),
            _ => None,
        }
    }

    pub fn terminal(&self) -> bool {
        matches!(self, Self::Terminal { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Attempt {
    pub id: AttemptId,
    pub parent: Option<i64>,
    pub phase: Phase,
    pub requeue: bool,
}

#[derive(Default)]
pub(crate) struct Engine {
    pub attempts: BTreeMap<i64, Attempt>,
}

impl Engine {
    pub fn usage(&self) -> Resources {
        let mut usage = [0; 3];
        for reservation in self.attempts.values().filter_map(|a| a.phase.reservation()) {
            for (used, amount) in usage.iter_mut().zip(reservation.declared) {
                *used += amount;
            }
        }
        usage
    }

    pub fn insert(&mut self, attempt: Attempt) -> Result<()> {
        if self.attempts.contains_key(&attempt.id.job) {
            return Err("duplicate attempt".into());
        }
        self.attempts.insert(attempt.id.job, attempt);
        Ok(())
    }

    pub fn start(
        &mut self,
        id: AttemptId,
        reservation: Option<Reservation>,
        totals: Resources,
    ) -> Result<()> {
        let usage = self.usage();
        if let Some(r) = &reservation
            && (0..3).any(|i| r.declared[i] > totals[i].saturating_sub(usage[i]))
        {
            return Err("resources unavailable".into());
        }
        let attempt = self.current(id)?;
        if attempt.phase != Phase::Pending {
            return Err("attempt is not pending".into());
        }
        if let Some(parent) = attempt.parent {
            if reservation.is_some() {
                return Err("step cannot reserve resources".into());
            }
            if !self
                .attempts
                .get(&parent)
                .is_some_and(|a| matches!(a.phase, Phase::Running { .. }))
            {
                return Err("parent is not running".into());
            }
        } else if reservation.is_none() {
            return Err("job requires reservation".into());
        }
        self.current(id)?.phase = Phase::Starting { reservation };
        Ok(())
    }

    pub fn register(&mut self, id: AttemptId, pgid: i32) -> Result<()> {
        if pgid <= 0 {
            return Err("invalid process group".into());
        }
        let attempt = self.current(id)?;
        match &attempt.phase {
            Phase::Starting { reservation } => {
                attempt.phase = Phase::Running {
                    reservation: reservation.clone(),
                    pgid,
                }
            }
            Phase::Running { pgid: existing, .. } if *existing == pgid => {}
            _ => return Err("attempt cannot register".into()),
        }
        Ok(())
    }

    pub fn drain(&mut self, id: AttemptId, reason: EndReason) -> Result<()> {
        let attempt = self.current(id)?;
        attempt.phase = match &attempt.phase {
            Phase::Pending => Phase::Draining {
                reservation: None,
                pgid: None,
                reason,
            },
            Phase::Starting { reservation } => Phase::Draining {
                reservation: reservation.clone(),
                pgid: None,
                reason,
            },
            Phase::Running { reservation, pgid } => Phase::Draining {
                reservation: reservation.clone(),
                pgid: Some(*pgid),
                reason,
            },
            Phase::Draining { .. } => return Ok(()),
            Phase::Terminal { .. } => return Err("attempt already finished".into()),
        };
        Ok(())
    }

    pub fn orphans_unconfirmed(&mut self, id: AttemptId) -> Result<()> {
        let attempt = self.current(id)?;
        if let Phase::Draining { reason, .. } = &mut attempt.phase
            && *reason == EndReason::KeeperLost
        {
            *reason = EndReason::KeeperLostOrphansUnconfirmed;
        }
        Ok(())
    }

    pub fn drained(&mut self, evidence: &Drained) -> Result<bool> {
        let Some(attempt) = self.attempts.get(&evidence.attempt.job) else {
            return Ok(false);
        };
        if attempt.id != evidence.attempt || attempt.phase.terminal() {
            return Ok(false);
        }
        if self
            .attempts
            .values()
            .any(|a| a.parent == Some(evidence.attempt.job) && !a.phase.terminal())
        {
            return Ok(false);
        }
        let attempt = self.current(evidence.attempt)?;
        let Phase::Draining { reason, .. } = &attempt.phase else {
            return Err("attempt has not drained".into());
        };
        if attempt.requeue
            && attempt.parent.is_none()
            && reason.keeper_lost()
            && evidence.output_error.is_none()
        {
            attempt.id.generation = attempt
                .id
                .generation
                .checked_add(1)
                .ok_or("attempt generation overflow")?;
            attempt.phase = Phase::Pending;
            return Ok(true);
        }
        let completion = evidence
            .tasks
            .iter()
            .max_by_key(|c| match c {
                Completion::Exited(code) => *code,
                Completion::Signalled(signal) => 128 + signal,
            })
            .cloned();
        attempt.phase = Phase::Terminal {
            completion,
            reason: evidence.output_error.as_ref().map_or_else(
                || reason.clone(),
                |error| EndReason::OutputFailed(error.clone()),
            ),
        };
        Ok(true)
    }

    fn current(&mut self, id: AttemptId) -> Result<&mut Attempt> {
        self.attempts
            .get_mut(&id.job)
            .filter(|a| a.id == id)
            .ok_or_else(|| "stale or unknown attempt".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn attempt(job: i64) -> Attempt {
        Attempt {
            id: AttemptId { job, generation: 0 },
            parent: None,
            phase: Phase::Pending,
            requeue: false,
        }
    }
    fn reservation(declared: Resources) -> Option<Reservation> {
        Some(Reservation {
            declared,
            gpu_ids: vec![],
        })
    }
    fn evidence(id: AttemptId, completion: Completion) -> Drained {
        Drained {
            reason: crate::runtime::engine::EndReason::Natural,
            max_rss_kb: None,
            attempt: id,
            tasks: vec![completion],
            output_error: None,
        }
    }

    #[test]
    fn reservations_survive_every_active_phase_and_release_on_evidence() {
        for axis in 0..3 {
            let mut e = Engine::default();
            let a = attempt(1);
            let id = a.id;
            e.insert(a).unwrap();
            e.insert(attempt(2)).unwrap();
            let mut resources = [0; 3];
            resources[axis] = 3;
            e.start(id, reservation(resources), [4; 3]).unwrap();
            assert_eq!(e.usage(), resources);
            assert!(
                e.start(attempt(2).id, reservation(resources), [4; 3])
                    .is_err()
            );
            e.register(id, 123).unwrap();
            e.register(id, 123).unwrap();
            assert_eq!(e.usage(), resources);
            e.drain(id, EndReason::Natural).unwrap();
            assert_eq!(e.usage(), resources);
            assert!(e.drained(&evidence(id, Completion::Exited(0))).unwrap());
            assert_eq!(e.usage(), [0; 3]);
            assert_eq!(
                e.attempts[&1].phase,
                Phase::Terminal {
                    completion: Some(Completion::Exited(0)),
                    reason: EndReason::Natural
                }
            );
            assert!(!e.drained(&evidence(id, Completion::Exited(9))).unwrap());
            assert!(e.drain(id, EndReason::Cancelled).is_err());
            assert!(e.register(id, 123).is_err());
            assert!(e.start(id, reservation(resources), [4; 3]).is_err());
        }
    }

    #[test]
    fn requeue_eligibility_does_not_retry_task_failure() {
        let mut e = Engine::default();
        let mut a = attempt(1);
        a.requeue = true;
        let id = a.id;
        e.insert(a).unwrap();
        e.start(id, reservation([1; 3]), [4; 3]).unwrap();
        e.drain(id, EndReason::Natural).unwrap();
        e.drained(&evidence(id, Completion::Signalled(15))).unwrap();
        assert_eq!(e.attempts[&1].id, id);
        assert_eq!(
            e.attempts[&1].phase,
            Phase::Terminal {
                completion: Some(Completion::Signalled(15)),
                reason: EndReason::Natural,
            }
        );
    }

    #[test]
    fn parent_waits_for_steps_and_does_not_duplicate_resources() {
        let mut e = Engine::default();
        let parent = attempt(1);
        let id = parent.id;
        e.insert(parent).unwrap();
        let mut child = attempt(2);
        child.parent = Some(1);
        let cid = child.id;
        e.insert(child).unwrap();
        assert!(e.start(cid, None, [4; 3]).is_err());
        e.start(id, reservation([2; 3]), [4; 3]).unwrap();
        e.register(id, 123).unwrap();
        e.start(cid, None, [4; 3]).unwrap();
        e.register(cid, 456).unwrap();
        assert_eq!(e.usage(), [2; 3]);
        e.drain(id, EndReason::Natural).unwrap();
        assert!(!e.drained(&evidence(id, Completion::Exited(0))).unwrap());
        e.drain(cid, EndReason::ParentEnded).unwrap();
        e.drained(&evidence(cid, Completion::Signalled(15)))
            .unwrap();
        assert!(e.drained(&evidence(id, Completion::Exited(0))).unwrap());
        assert_eq!(e.usage(), [0; 3]);
    }

    #[test]
    fn pending_cancel_launch_failure_and_keeper_loss_have_one_terminal_entry() {
        for reason in [
            EndReason::Cancelled,
            EndReason::ClientGone,
            EndReason::ParentEnded,
            EndReason::LaunchFailed("exec".into()),
            EndReason::KeeperLost,
            EndReason::KeeperLostOrphansUnconfirmed,
        ] {
            let mut e = Engine::default();
            let mut a = attempt(1);
            a.requeue = true;
            let id = a.id;
            e.insert(a).unwrap();
            e.drain(id, reason.clone()).unwrap();
            assert!(
                e.drained(&Drained {
                    reason: crate::runtime::engine::EndReason::Natural,
                    max_rss_kb: None,
                    attempt: id,
                    tasks: vec![],
                    output_error: None
                })
                .unwrap()
            );
            if reason.keeper_lost() {
                assert_eq!(e.attempts[&1].phase, Phase::Pending);
                assert_eq!(e.attempts[&1].id.generation, 1);
            } else {
                assert_eq!(
                    e.attempts[&1].phase,
                    Phase::Terminal {
                        completion: None,
                        reason
                    }
                );
            }
        }
    }
}
