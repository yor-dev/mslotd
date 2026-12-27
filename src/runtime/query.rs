use crate::app::error::Result;
use crate::model::job::{JobRecord, JobState};
use crate::store::ReadView;

pub(crate) fn planning_snapshot(store: &ReadView<'_>) -> Result<crate::runtime::backfill::Plan> {
    plan_pending(store, store.next_pending_jobs()?)
}

pub(crate) fn plan_pending(
    store: &ReadView<'_>,
    rows: Vec<crate::runtime::backfill::PlanningRow>,
) -> Result<crate::runtime::backfill::Plan> {
    let mut pending = Vec::new();
    let mut blocked = Vec::new();
    for job in rows {
        match pending_block_reason(store, &job) {
            Ok(Some(reason)) => {
                blocked.push((job.id, crate::runtime::backfill::Decision::Blocked(reason)))
            }
            Ok(None) => pending.push(job),
            Err(error) => {
                eprintln!("job {} scheduling failed: {error}", job.id);
                return Err(error);
            }
        }
    }
    let running = store.reserved_jobs()?;
    let config = store.config();
    let mut plan = crate::runtime::backfill::plan(
        config.capacity(),
        config.shards_per_gpu,
        &running,
        &pending,
        now_ts(),
    );
    plan.decisions.extend(blocked);
    Ok(plan)
}

fn pending_block_reason<'a>(
    store: &'a ReadView<'_>,
    job: &'a crate::runtime::backfill::PlanningRow,
) -> Result<Option<&'static str>> {
    if store.config().unavailable_reason.is_some() {
        return Ok(Some("ReqNodeNotAvail"));
    }
    if !store.config().has_partition(&job.partition) {
        return Ok(Some("PartitionDown"));
    }
    if store.config().partition_error(&job.partition).is_some() {
        return Ok(Some("ReqNodeNotAvail"));
    }
    if job.client_suspended {
        return Ok(Some("Suspended"));
    }
    if job.held {
        return Ok(Some("JobHeldUser"));
    }
    if job.begin_time.is_some_and(|value| value > now_ts()) {
        return Ok(Some("BeginTime"));
    }
    if !dependency_satisfied(store, job)? {
        return Ok(Some("Dependency"));
    }

    Ok(None)
}

fn now_ts() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

fn dependency_satisfied(
    store: &ReadView<'_>,
    job: &crate::runtime::backfill::PlanningRow,
) -> Result<bool> {
    let Some(spec) = job
        .dependency
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(true);
    };

    for clause in spec
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if !dependency_clause_satisfied(store, job, clause)? {
            return Ok(false);
        }
    }

    Ok(true)
}

fn dependency_clause_satisfied(
    store: &ReadView<'_>,
    job: &crate::runtime::backfill::PlanningRow,
    clause: &str,
) -> Result<bool> {
    if clause.eq_ignore_ascii_case("singleton") {
        return store
            .has_active_job_with_name(&job.user_name, &job.name, job.id)
            .map(|active| !active);
    }

    let Some((kind, value)) = clause.split_once(':') else {
        return Ok(false);
    };
    for reference in value.split(':') {
        let targets = store.dependency_rows(reference)?;
        if targets.is_empty() {
            return Ok(false);
        }
        let satisfied = match kind {
            "after" => targets
                .iter()
                .all(|target| target.start_time.is_some() || target.state == JobState::Cancelled),
            "afterany" => targets.iter().all(|target| target.state.is_terminal()),
            "afterok" => targets
                .iter()
                .all(|target| target.state == JobState::Completed),
            "afternotok" => {
                targets.iter().all(|target| target.state.is_terminal())
                    && targets
                        .iter()
                        .any(|target| target.state != JobState::Completed)
            }
            _ => false,
        };
        if !satisfied {
            return Ok(false);
        }
    }

    Ok(true)
}

pub(crate) fn explain(
    jobs: &mut [JobRecord],
    plan: &crate::runtime::backfill::Plan,
    estimate: bool,
) {
    use crate::runtime::backfill::Decision;
    let decisions = plan
        .decisions
        .iter()
        .map(|(id, decision)| (*id, decision))
        .collect::<std::collections::BTreeMap<_, _>>();
    for job in jobs {
        if job.state != JobState::Pending
            || (job.held && job.state_reason.as_deref() == Some("JobHeldAdmin"))
        {
            continue;
        }
        if let Some(decision) = decisions.get(&job.id) {
            job.state_reason = Some(
                match decision {
                    Decision::Start | Decision::Resources => "Resources",
                    Decision::Priority => "Priority",
                    Decision::ArrayLimit => "JobArrayTaskLimit",
                    Decision::Blocked(reason) => reason,
                }
                .to_string(),
            );
            if estimate {
                job.estimated_start_time = if matches!(decision, Decision::Start) {
                    Some(now_ts())
                } else if matches!(decision, Decision::Blocked("BeginTime")) {
                    job.begin_time
                } else {
                    plan.reservation.filter(|(id, _)| *id == job.id).and_then(
                        |(_, time)| match time {
                            super::backfill::StartTime::At(at) => Some(at),
                            super::backfill::StartTime::Unknown => None,
                        },
                    )
                };
            }
        }
    }
}

pub(crate) struct QueryService<'a> {
    source: ReadView<'a>,
}

impl<'a> QueryService<'a> {
    pub(crate) fn new(source: ReadView<'a>) -> Self {
        Self { source }
    }

    pub(crate) fn handle(
        &self,
        request: &crate::proto::ipc::Request,
    ) -> Result<Option<crate::proto::ipc::Response>> {
        use crate::proto::ipc::{Request, Response};
        let response = match request {
            Request::ListJobs {
                states,
                ids,
                user_name,
                partitions,
                estimate_start,
            } => {
                let mut jobs = self.source.list_jobs(
                    states.as_deref(),
                    ids.as_deref(),
                    user_name.as_deref(),
                    partitions.as_deref(),
                )?;
                if jobs.iter().any(|job| job.state == JobState::Pending) {
                    let snapshot = planning_snapshot(&self.source)?;
                    explain(&mut jobs, &snapshot, *estimate_start);
                }
                Response::Jobs { jobs }
            }
            Request::ListAccountingJobs {
                states,
                ids,
                user_name,
                partitions,
                start_time,
                end_time,
            } => Response::Jobs {
                jobs: self.source.list_accounting_jobs(
                    states.as_deref(),
                    ids.as_deref(),
                    user_name.as_deref(),
                    partitions.as_deref(),
                    *start_time,
                    *end_time,
                )?,
            },
            Request::ListSteps { parent_job_id } => Response::Jobs {
                jobs: self.source.list_steps(*parent_job_id)?,
            },
            Request::GetJob { job_id } => {
                let mut job = self.source.get_job(*job_id)?;
                if let Some(record) = &mut job
                    && record.state == JobState::Pending
                {
                    let snapshot = planning_snapshot(&self.source)?;
                    explain(std::slice::from_mut(record), &snapshot, false);
                }
                Response::Job { job: Box::new(job) }
            }
            Request::ResolveJob { job_id, task_id } => {
                let (ids, all_elements) = self.source.resolve_job(*job_id, *task_id)?;
                Response::ResolvedJobs { ids, all_elements }
            }
            Request::Config => Response::Config {
                config: Box::new(self.source.config().clone()),
            },
            Request::NodeInfo => Response::NodeInfo {
                info: self.source.node_info()?,
            },
            _ => return Ok(None),
        };
        Ok(Some(response))
    }
}
