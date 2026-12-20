use std::collections::BTreeMap;
use std::time::Instant;

use super::keeper::AttemptId;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScheduleCause {
    Submitted,
    StateChanged,
    EligibilityChanged,
    OrderingChanged,
    CapacityChanged,
    DeadlineReached,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Deadline {
    BeginReached(i64),
    PriorityRefresh,
    PlannedDurationExpired(AttemptId),
    ResumeGraceEnded(i64),
    StartingStalled(i64),
    RetryConnectAt,
    SubmissionExpires,
    AcceptRetryAt,
    ReconcileAt,
}

#[derive(Debug, Clone, Copy)]
enum At {
    Wall(i64),
    Monotonic(Instant),
}

#[derive(Default)]
pub(crate) struct DeadlineBook {
    entries: BTreeMap<Deadline, At>,
    schedule: Option<ScheduleCause>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct NextWake {
    pub wall: Option<i64>,
    pub monotonic: Option<Instant>,
}

pub(crate) fn next_wake(book: &DeadlineBook) -> NextWake {
    let mut next = NextWake {
        monotonic: book.schedule.map(|_| Instant::now()),
        ..NextWake::default()
    };
    for at in book.entries.values() {
        match *at {
            At::Wall(time) => next.wall = Some(next.wall.map_or(time, |old| old.min(time))),
            At::Monotonic(time) => {
                next.monotonic = Some(next.monotonic.map_or(time, |old| old.min(time)))
            }
        }
    }
    next
}

impl DeadlineBook {
    pub(crate) fn wall(&mut self, key: Deadline, at: i64, now: i64) {
        self.cancel(key);
        if at > now {
            self.entries.insert(key, At::Wall(at));
        }
    }

    pub(crate) fn monotonic(&mut self, key: Deadline, at: Instant) {
        self.entries.insert(key, At::Monotonic(at));
    }

    pub(crate) fn clear_wall(&mut self) {
        self.entries.retain(|_, at| matches!(at, At::Monotonic(_)));
    }
    pub(crate) fn cancel(&mut self, key: Deadline) {
        self.entries.remove(&key);
    }

    pub(crate) fn changed(&mut self, cause: ScheduleCause) {
        self.schedule = Some(cause);
    }

    pub(crate) fn take_schedule(&mut self) -> Option<ScheduleCause> {
        self.schedule.take()
    }

    pub(crate) fn consume(&mut self, wall: i64, mono: Instant) -> Vec<Deadline> {
        let mut due = Vec::new();
        self.entries.retain(|key, at| {
            let reached = match *at {
                At::Wall(time) => time <= wall,
                At::Monotonic(time) => time <= mono,
            };
            if reached {
                due.push(*key);
                if matches!(
                    key,
                    Deadline::BeginReached(_)
                        | Deadline::PriorityRefresh
                        | Deadline::PlannedDurationExpired(_)
                ) {
                    self.schedule = Some(ScheduleCause::DeadlineReached);
                }
            }
            !reached
        });
        due
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn an_empty_deadline_book_requests_no_pass_or_wake() {
        let mut book = DeadlineBook::default();
        assert_eq!(book.take_schedule(), None);
        assert_eq!(next_wake(&book), NextWake::default());
        assert!(book.consume(100, Instant::now()).is_empty());
        assert_eq!(book.take_schedule(), None);
    }

    #[test]
    fn earliest_deadline_wins_and_cancellation_reveals_the_next() {
        let now = Instant::now();
        let mut book = DeadlineBook::default();
        book.wall(Deadline::BeginReached(1), 200, 100);
        book.wall(Deadline::BeginReached(2), 150, 100);
        book.monotonic(Deadline::RetryConnectAt, now + Duration::from_secs(3));
        book.monotonic(Deadline::AcceptRetryAt, now + Duration::from_secs(1));
        assert_eq!(
            next_wake(&book),
            NextWake {
                wall: Some(150),
                monotonic: Some(now + Duration::from_secs(1))
            }
        );
        book.cancel(Deadline::BeginReached(2));
        assert_eq!(next_wake(&book).wall, Some(200));
    }

    #[test]
    fn past_deadlines_are_consumed_once_and_never_rearmed() {
        let now = Instant::now();
        let mut book = DeadlineBook::default();
        book.wall(Deadline::BeginReached(1), 150, 100);
        book.monotonic(Deadline::RetryConnectAt, now);
        assert_eq!(
            book.consume(151, now),
            vec![Deadline::BeginReached(1), Deadline::RetryConnectAt]
        );
        assert_eq!(book.take_schedule(), Some(ScheduleCause::DeadlineReached));
        assert!(book.consume(151, now).is_empty());
        book.wall(Deadline::BeginReached(1), 150, 151);
        assert_eq!(next_wake(&book), NextWake::default());
        assert_eq!(book.take_schedule(), None);
    }
}
