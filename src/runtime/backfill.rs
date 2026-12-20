use crate::model::cpu::Cpu;
#[derive(Debug, Clone)]
pub(crate) struct PlanningRow {
    pub id: i64,
    pub requested_cpus: Cpu,
    pub requested_tasks: u32,
    pub requested_memory_mb: u64,
    pub requested_gpus: u32,
    pub time_limit_secs: Option<u64>,
    pub exclusive: bool,
    pub array_job_id: Option<i64>,
    pub array_task_limit: Option<u32>,
    pub priority: u32,
    pub submit_time: i64,
    pub held: bool,
    pub client_suspended: bool,
    pub begin_time: Option<i64>,
    pub dependency: Option<String>,
    pub name: String,
    pub user_name: String,
    pub partition: String,
}

#[derive(Debug, Clone)]
pub(crate) struct ActiveReservation {
    pub id: i64,
    pub declared: Resources,
    pub end: Option<i64>,
    pub exclusive: bool,
    pub array_job_id: Option<i64>,
}

/// CPU in thousandths of a core, memory in MiB, and GPU count.
pub type Resources = [u64; 3];

pub(crate) fn planning_request(job: &PlanningRow) -> Resources {
    [
        job.requested_cpus.for_tasks(job.requested_tasks).0,
        job.requested_memory_mb,
        u64::from(job.requested_gpus),
    ]
}

fn fits(request: Resources, available: Resources) -> bool {
    (0..3).all(|i| request[i] <= available[i])
}

fn subtract(available: &mut Resources, request: Resources) {
    for i in 0..3 {
        available[i] = available[i].saturating_sub(request[i]);
    }
}

#[derive(Debug, PartialEq)]
pub enum Decision {
    Start,
    Resources,
    Priority,
    ArrayLimit,
    Blocked(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartTime {
    At(i64),
    Unknown,
}

pub struct Plan {
    pub decisions: Vec<(i64, Decision)>,
    pub reservation: Option<(i64, StartTime)>,
}

pub fn plan(
    totals: Resources,
    running: &[ActiveReservation],
    pending: &[PlanningRow],
    now: i64,
) -> Plan {
    let mut active = running.to_vec();
    let mut available = totals;
    for job in &active {
        subtract(&mut available, job.declared);
    }
    let mut result = Plan {
        decisions: Vec::new(),
        reservation: None,
    };
    let mut spare = [0; 3];
    for job in pending {
        if !fits(planning_request(job), totals) {
            result.decisions.push((
                job.id,
                Decision::Blocked(if planning_request(job)[0] > totals[0] {
                    "PartitionConfig"
                } else {
                    "None"
                }),
            ));
            continue;
        }
        if let (Some(group), Some(limit)) = (job.array_job_id, job.array_task_limit)
            && limit > 0
            && active
                .iter()
                .filter(|j| j.array_job_id == Some(group))
                .count()
                >= limit as usize
        {
            result.decisions.push((job.id, Decision::ArrayLimit));
            continue;
        }
        let fits_now = fits(planning_request(job), available)
            && !active.iter().any(|j| j.exclusive)
            && (!job.exclusive || active.is_empty());
        let allowed = match result.reservation {
            None => true,
            Some((_, time)) => {
                matches!(time,StartTime::At(at) if now.saturating_add(job.time_limit_secs.unwrap() as i64)<=at)
                    || (!job.exclusive && fits(planning_request(job), spare))
            }
        };
        let decision = if fits_now && allowed {
            if let Some((_, time)) = result.reservation
                && !matches!(time,StartTime::At(at) if now.saturating_add(job.time_limit_secs.unwrap() as i64)<=at)
            {
                subtract(&mut spare, planning_request(job));
            }
            subtract(&mut available, planning_request(job));
            active.push(ActiveReservation {
                id: job.id,
                declared: planning_request(job),
                end: Some(now.saturating_add(job.time_limit_secs.unwrap() as i64)),
                exclusive: job.exclusive,
                array_job_id: job.array_job_id,
            });
            Decision::Start
        } else {
            if result.reservation.is_none() {
                let unknown = active
                    .iter()
                    .filter(|j| j.end.is_none_or(|at| at <= now))
                    .collect::<Vec<_>>();
                let mut releases = active
                    .iter()
                    .filter_map(|j| j.end.filter(|at| *at > now).map(|at| (at, j)))
                    .collect::<Vec<_>>();
                releases.sort_by_key(|(end, _)| *end);
                let mut released = available;
                for (index, (end, finished)) in releases.iter().enumerate() {
                    for (value, amount) in released.iter_mut().zip(finished.declared) {
                        *value += amount;
                    }
                    let remaining = &releases[index + 1..];
                    if fits(planning_request(job), released)
                        && !remaining.iter().any(|(_, j)| j.exclusive)
                        && !unknown.iter().any(|j| j.exclusive)
                        && (!job.exclusive || (remaining.is_empty() && unknown.is_empty()))
                    {
                        result.reservation = Some((job.id, StartTime::At(*end)));
                        // Release all jobs ending at T before calculating the spare capacity.
                        for (_, other) in remaining.iter().take_while(|(time, _)| time == end) {
                            for (value, amount) in released.iter_mut().zip(other.declared) {
                                *value += amount;
                            }
                        }
                        spare = if job.exclusive {
                            [0; 3]
                        } else {
                            let mut value = released;
                            subtract(&mut value, planning_request(job));
                            value
                        };
                        break;
                    }
                }
            }
            if result.reservation.is_none() {
                result.reservation = Some((job.id, StartTime::Unknown));
                spare = if job.exclusive {
                    [0; 3]
                } else {
                    let mut value = totals;
                    subtract(&mut value, planning_request(job));
                    value
                };
            }
            if fits_now {
                Decision::Priority
            } else {
                Decision::Resources
            }
        };
        result.decisions.push((job.id, decision));
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    fn job(id: i64, resources: Resources, duration: u64) -> PlanningRow {
        let mut job = PlanningRow {
            id,
            requested_cpus: Cpu(1),
            requested_tasks: 1,
            requested_memory_mb: 1,
            requested_gpus: 0,
            time_limit_secs: Some(duration),
            exclusive: false,
            array_job_id: None,
            array_task_limit: None,
            priority: 0,
            submit_time: 0,
            held: false,
            client_suspended: false,
            begin_time: None,
            dependency: None,
            name: String::new(),
            user_name: String::new(),
            partition: "cpu".into(),
        };
        job.requested_cpus = Cpu(resources[0]);
        job.requested_memory_mb = resources[1];
        job.requested_gpus = resources[2] as u32;
        job.time_limit_secs = Some(duration);
        job
    }
    fn active(id: i64, declared: Resources, duration: u64) -> ActiveReservation {
        ActiveReservation {
            id,
            declared,
            end: Some(duration as i64),
            exclusive: false,
            array_job_id: None,
        }
    }
    #[test]
    fn backfill_accounts_for_each_resource_and_consumes_spare() {
        for axis in 0..3 {
            let totals = [4; 3];
            let mut used = [0; 3];
            used[axis] = 2;
            let mut head = [0; 3];
            head[axis] = 3;
            let mut small = [0; 3];
            small[axis] = 1;
            let running = [active(1, used, 20)];
            let pending = [job(2, head, 50), job(3, small, 30), job(4, small, 30)];
            let p = plan(totals, &running, &pending, 1);
            assert_eq!(p.reservation, Some((2, StartTime::At(20))));
            assert_eq!(
                p.decisions,
                vec![
                    (2, Decision::Resources),
                    (3, Decision::Start),
                    (4, Decision::Priority)
                ]
            );
        }
    }
    #[test]
    fn long_backfill_cannot_delay_head_but_short_backfill_can() {
        let running = [active(1, [3, 0, 0], 20)];
        let pending = [
            job(2, [4, 0, 0], 50),
            job(3, [1, 0, 0], 30),
            job(4, [1, 0, 0], 19),
        ];
        let p = plan([4, 4, 4], &running, &pending, 1);
        assert_eq!(
            p.decisions,
            vec![
                (2, Decision::Resources),
                (3, Decision::Priority),
                (4, Decision::Start)
            ]
        );
    }
    #[test]
    fn each_resource_can_protect_the_head() {
        for axis in 0..3 {
            let mut used = [0; 3];
            used[axis] = 3;
            let mut head = [0; 3];
            head[axis] = 4;
            let mut small = [0; 3];
            small[axis] = 1;
            let p = plan(
                [4; 3],
                &[active(1, used, 20)],
                &[job(2, head, 50), job(3, small, 30)],
                1,
            );
            assert_eq!(
                p.decisions,
                vec![(2, Decision::Resources), (3, Decision::Priority)]
            );
        }
    }
    #[test]
    fn overrun_has_no_known_end() {
        let p = plan(
            [4, 4, 4],
            &[active(1, [4, 0, 0], 1)],
            &[job(2, [4, 0, 0], 10)],
            9,
        );
        assert_eq!(p.reservation, Some((2, StartTime::Unknown)));
        assert_eq!(p.decisions, vec![(2, Decision::Resources)]);
    }
    #[test]
    fn exclusive_head_needs_idle_machine_and_has_no_spare() {
        let mut head = job(2, [1, 0, 0], 10);
        head.exclusive = true;
        let running = [active(1, [1, 0, 0], 20), active(5, [1, 0, 0], 30)];
        let p = plan(
            [4, 4, 4],
            &running,
            &[head, job(3, [1, 0, 0], 40), job(4, [1, 0, 0], 29)],
            1,
        );
        assert_eq!(p.reservation, Some((2, StartTime::At(30))));
        assert_eq!(
            p.decisions,
            vec![
                (2, Decision::Resources),
                (3, Decision::Priority),
                (4, Decision::Start)
            ]
        );
    }
    #[test]
    fn running_exclusive_blocks_even_zero_requests() {
        let mut running = active(1, [1, 0, 0], 20);
        running.exclusive = true;
        let p = plan([4, 4, 4], &[running], &[job(2, [0, 0, 0], 10)], 1);
        assert_eq!(p.decisions, vec![(2, Decision::Resources)]);
        assert_eq!(p.reservation, Some((2, StartTime::At(20))));
    }
}
