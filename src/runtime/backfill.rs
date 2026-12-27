use crate::model::cpu::Cpu;
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub(crate) struct PlanningRow {
    pub id: i64,
    pub requested_cpus: Cpu,
    pub requested_tasks: u32,
    pub requested_memory_mb: u64,
    pub requested_gpus: u32,
    pub requested_shards: u32,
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
    pub shards: u32,
    pub gpu_ids: Vec<u32>,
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

/// Free CPUs, memory, and shards of each GPU.
#[derive(Clone)]
struct Space {
    cpu: u64,
    memory: u64,
    gpus: Vec<u32>,
    shards_per_gpu: u32,
}

impl Space {
    fn new(totals: Resources, shards_per_gpu: u32) -> Self {
        // A GPU without shards is still one unit that a job can take whole.
        let shards_per_gpu = shards_per_gpu.max(1);
        Self {
            cpu: totals[0],
            memory: totals[1],
            gpus: vec![shards_per_gpu; totals[2] as usize],
            shards_per_gpu,
        }
    }

    /// Picks GPUs for a request, trying the ones with the lowest `preference` first.
    fn place(&self, request: Resources, shards: u32, preference: &[u32]) -> Option<Vec<u32>> {
        if request[0] > self.cpu || request[1] > self.memory {
            return None;
        }
        let (count, needed) = if shards > 0 {
            (1, shards)
        } else {
            (request[2] as usize, self.shards_per_gpu)
        };
        let mut ids = (0..self.gpus.len())
            .filter(|&id| self.gpus[id] >= needed)
            .collect::<Vec<_>>();
        ids.sort_by_key(|&id| preference[id]);
        ids.truncate(count);
        (ids.len() == count).then(|| ids.into_iter().map(|id| id as u32).collect())
    }

    fn take(&mut self, request: Resources, shards: u32, ids: &[u32]) {
        self.cpu = self.cpu.saturating_sub(request[0]);
        self.memory = self.memory.saturating_sub(request[1]);
        self.change_gpus(shards, ids, u32::saturating_sub);
    }

    fn give(&mut self, job: &ActiveReservation) {
        self.cpu += job.declared[0];
        self.memory += job.declared[1];
        let full = self.shards_per_gpu;
        self.change_gpus(job.shards, &job.gpu_ids, |free, amount| {
            free.saturating_add(amount).min(full)
        });
    }

    fn change_gpus(&mut self, shards: u32, ids: &[u32], change: impl Fn(u32, u32) -> u32) {
        let amount = if shards > 0 {
            shards
        } else {
            self.shards_per_gpu
        };
        for &id in ids {
            if let Some(free) = self.gpus.get_mut(id as usize) {
                *free = change(*free, amount);
            }
        }
    }

    fn common(&self, other: &Self) -> Self {
        Self {
            cpu: self.cpu.min(other.cpu),
            memory: self.memory.min(other.memory),
            gpus: std::iter::zip(&self.gpus, &other.gpus)
                .map(|(a, b)| *a.min(b))
                .collect(),
            shards_per_gpu: self.shards_per_gpu,
        }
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
    /// GPUs chosen for each job that can start.
    pub gpu_ids: BTreeMap<i64, Vec<u32>>,
}

pub fn plan(
    totals: Resources,
    shards_per_gpu: u32,
    running: &[ActiveReservation],
    pending: &[PlanningRow],
    now: i64,
) -> Plan {
    let mut active = running.to_vec();
    let empty = Space::new(totals, shards_per_gpu);
    let mut available = empty.clone();
    for job in &active {
        available.take(job.declared, job.shards, &job.gpu_ids);
    }
    let mut result = Plan {
        decisions: Vec::new(),
        reservation: None,
        gpu_ids: BTreeMap::new(),
    };
    let mut spare = None::<Space>;
    for job in pending {
        let request = planning_request(job);
        let shards = job.requested_shards;
        if shards > shards_per_gpu || empty.place(request, shards, &empty.gpus).is_none() {
            result.decisions.push((
                job.id,
                Decision::Blocked(if request[0] > totals[0] {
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
        let idle = !active.iter().any(|j| j.exclusive) && (!job.exclusive || active.is_empty());
        let place = |space: &Space| {
            idle.then(|| space.place(request, shards, &space.gpus))
                .flatten()
        };
        let end = now.saturating_add(job.time_limit_secs.unwrap() as i64);
        let delays_head = match result.reservation {
            None => false,
            Some((_, StartTime::At(at))) => end > at,
            Some((_, StartTime::Unknown)) => true,
        };
        let placement = if !delays_head {
            place(&available)
        } else if job.exclusive {
            None
        } else {
            spare
                .as_ref()
                .and_then(|spare| place(&available.common(spare)))
        };
        let decision = if let Some(gpu_ids) = placement {
            if delays_head && let Some(spare) = &mut spare {
                spare.take(request, shards, &gpu_ids);
            }
            available.take(request, shards, &gpu_ids);
            active.push(ActiveReservation {
                id: job.id,
                declared: request,
                shards,
                gpu_ids: gpu_ids.clone(),
                end: Some(end),
                exclusive: job.exclusive,
                array_job_id: job.array_job_id,
            });
            result.gpu_ids.insert(job.id, gpu_ids);
            Decision::Start
        } else {
            // Reserve busy GPUs for the head first so that free ones stay usable for backfill.
            let after_head = |mut space: Space| {
                if job.exclusive {
                    return None;
                }
                let ids = space.place(request, shards, &available.gpus)?;
                space.take(request, shards, &ids);
                Some(space)
            };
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
                let mut released = available.clone();
                for (index, (end, finished)) in releases.iter().enumerate() {
                    released.give(finished);
                    let remaining = &releases[index + 1..];
                    if released.place(request, shards, &released.gpus).is_some()
                        && !remaining.iter().any(|(_, j)| j.exclusive)
                        && !unknown.iter().any(|j| j.exclusive)
                        && (!job.exclusive || (remaining.is_empty() && unknown.is_empty()))
                    {
                        result.reservation = Some((job.id, StartTime::At(*end)));
                        // Release all jobs ending at T before calculating the spare capacity.
                        for (_, other) in remaining.iter().take_while(|(time, _)| time == end) {
                            released.give(other);
                        }
                        spare = after_head(released);
                        break;
                    }
                }
            }
            if result.reservation.is_none() {
                result.reservation = Some((job.id, StartTime::Unknown));
                spare = after_head(empty.clone());
            }
            if place(&available).is_some() {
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
            requested_shards: 0,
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
            shards: 0,
            gpu_ids: (0..declared[2] as u32).collect(),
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
            let p = plan(totals, 0, &running, &pending, 1);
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
        let p = plan([4, 4, 4], 0, &running, &pending, 1);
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
                0,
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
            0,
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
            0,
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
        let p = plan([4, 4, 4], 0, &[running], &[job(2, [0, 0, 0], 10)], 1);
        assert_eq!(p.decisions, vec![(2, Decision::Resources)]);
        assert_eq!(p.reservation, Some((2, StartTime::At(20))));
    }

    fn shard_job(id: i64, shards: u32, duration: u64) -> PlanningRow {
        let mut job = job(id, [1, 1, 0], duration);
        job.requested_shards = shards;
        job
    }
    fn sharing(id: i64, shards: u32, gpu: u32, end: u64) -> ActiveReservation {
        ActiveReservation {
            shards,
            gpu_ids: vec![gpu],
            ..active(id, [1, 1, 0], end)
        }
    }
    #[test]
    fn shards_share_one_gpu_until_it_is_full() {
        let pending = [1, 2, 3, 4].map(|id| shard_job(id, 4, 10));
        let p = plan([8, 8, 1], 12, &[], &pending, 1);
        assert_eq!(p.decisions[2], (3, Decision::Start));
        assert_eq!(p.decisions[3], (4, Decision::Resources));
        assert_eq!(p.gpu_ids[&3], [0]);
    }
    #[test]
    fn free_shards_on_different_gpus_do_not_add_up() {
        let running = [sharing(1, 8, 0, 20), sharing(2, 8, 1, 30)];
        let p = plan([8, 8, 2], 12, &running, &[shard_job(3, 8, 10)], 1);
        assert_eq!(p.decisions, [(3, Decision::Resources)]);
        assert_eq!(p.reservation, Some((3, StartTime::At(20))));
        let p = plan([8, 8, 2], 12, &running, &[shard_job(3, 4, 10)], 1);
        assert_eq!(p.decisions, [(3, Decision::Start)]);
    }
    #[test]
    fn shards_pack_and_leave_other_gpus_whole() {
        let gpu = job(3, [1, 1, 1], 10);
        let running = [sharing(1, 2, 1, 20)];
        let p = plan([8, 8, 2], 12, &running, &[shard_job(2, 2, 10), gpu], 1);
        assert_eq!(p.gpu_ids[&2], [1]);
        assert_eq!(p.gpu_ids[&3], [0]);
    }
    #[test]
    fn whole_gpu_and_shards_never_overlap() {
        let gpu = job(2, [1, 1, 1], 10);
        let p = plan([8, 8, 1], 12, &[sharing(1, 1, 0, 20)], &[gpu], 1);
        assert_eq!(p.decisions, [(2, Decision::Resources)]);
        let whole = active(1, [1, 1, 1], 20);
        let p = plan([8, 8, 1], 12, &[whole], &[shard_job(2, 1, 10)], 1);
        assert_eq!(p.decisions, [(2, Decision::Resources)]);
    }
    #[test]
    fn shards_cannot_delay_a_waiting_whole_gpu_job() {
        let head = job(2, [1, 1, 1], 10);
        let pending = [head, shard_job(3, 1, 100), shard_job(4, 1, 19)];
        let p = plan([8, 8, 1], 12, &[sharing(1, 1, 0, 20)], &pending, 1);
        assert_eq!(
            p.decisions,
            [
                (2, Decision::Resources),
                (3, Decision::Priority),
                (4, Decision::Start)
            ]
        );
    }
    #[test]
    fn head_reserves_busy_gpus_and_backfill_uses_free_ones() {
        let mut busy = active(1, [1, 1, 1], 20);
        busy.gpu_ids = vec![2];
        let head = job(2, [8, 1, 2], 10);
        let p = plan([8, 8, 3], 0, &[busy], &[head, job(3, [0, 1, 1], 99)], 1);
        assert_eq!(p.decisions[1], (3, Decision::Start));
    }
    #[test]
    fn disabled_or_oversized_shards_never_start() {
        for (per_gpu, wanted) in [(0, 1), (12, 13)] {
            let p = plan([8, 8, 1], per_gpu, &[], &[shard_job(1, wanted, 10)], 1);
            assert_eq!(p.decisions, [(1, Decision::Blocked("None"))]);
        }
    }
}
