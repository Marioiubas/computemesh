//! Why queued tasks wait although a connected worker could run them.
//!
//! [`super::blocked_reasons`] explains jobs that *no* connected worker can
//! run. This module explains the rest: the workers are busy, older jobs go
//! first, or a retry waits for another machine. It only reads the state.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use super::{gpu_want, Job, Scheduler, Worker};
use crate::protocol::{JobId, JobSpec, WorkerId};

/// Older queued jobs looked at per call. The caller holds the coordinator's
/// lock and `cmesh wait` asks three times a second, so the cost must not
/// grow with the queue. Beyond this the text says "at least".
const LOOK_AHEAD: usize = 256;

/// Jobs or workers named in one reason.
const NAMED: usize = 3;

/// What decides whether an older job is served before another one: the
/// workers it can use (indices) and what one of its tasks needs.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Shape {
    on: Vec<usize>,
    cpus: u32,
    mem_mb: u64,
    gpus: u32,
    vram_mb: u64,
}

impl Shape {
    fn new(on: Vec<usize>, spec: &JobSpec) -> Self {
        Shape {
            on,
            cpus: spec.cpus.max(1),
            mem_mb: spec.mem_mb,
            gpus: spec.gpus,
            vram_mb: spec.vram_mb,
        }
    }

    /// An older job of this shape fits wherever one of shape `o` does, so it
    /// is always served first. If it needs more, or can use fewer workers,
    /// the newer job can slip past it.
    fn goes_before(&self, o: &Shape) -> bool {
        self.cpus <= o.cpus
            && self.mem_mb <= o.mem_mb
            && (self.gpus == 0 || (self.gpus <= o.gpus && self.vram_mb <= o.vram_mb))
            && o.on.iter().all(|w| self.on.binary_search(w).is_ok())
    }
}

/// Queued tasks of older jobs that are served first.
#[derive(Clone, Copy, Default)]
struct Ahead {
    jobs: usize,
    tasks: usize,
    /// The oldest of them.
    first: JobId,
}

impl Ahead {
    fn add(&mut self, o: Ahead) {
        if self.jobs == 0 || (o.jobs > 0 && o.first < self.first) {
            self.first = o.first;
        }
        self.jobs += o.jobs;
        self.tasks += o.tasks;
    }
}

fn plural(n: usize, one: &str) -> String {
    format!("{n} {one}{}", if n == 1 { "" } else { "s" })
}

/// `a, b, c and 4 more`.
fn list(items: Vec<String>) -> String {
    let more = items.len().saturating_sub(NAMED);
    let shown = items[..items.len() - more].join(", ");
    if more > 0 {
        format!("{shown} and {more} more")
    } else {
        shown
    }
}

/// Slots in use on `workers` per job, the largest share first.
fn slot_users(workers: &[&Worker]) -> Vec<(JobId, u32)> {
    let mut by_job: BTreeMap<JobId, u32> = BTreeMap::new();
    for ((job, _), f) in workers.iter().flat_map(|w| &w.inflight) {
        *by_job.entry(*job).or_default() += f.cpus;
    }
    let mut users: Vec<_> = by_job.into_iter().collect();
    users.sort_by_key(|&(job, slots)| (std::cmp::Reverse(slots), job));
    users
}

/// What keeps a task of `spec` off every worker in `can` (all eligible)
/// right now. `None` if it fits on one.
fn no_room(
    id: JobId,
    spec: &JobSpec,
    can: &[&Worker],
    users: impl FnOnce() -> Vec<(JobId, u32)>,
) -> Option<String> {
    if can.iter().any(|w| w.fits_now(spec)) {
        return None;
    }
    if !can.iter().any(|w| w.fits_later(spec)) {
        let services: BTreeSet<JobId> = can
            .iter()
            .flat_map(|w| &w.inflight)
            .filter(|(_, f)| f.service)
            .map(|((job, _), _)| *job)
            .collect();
        let n = services.len();
        let names = list(
            services
                .iter()
                .map(|&j| {
                    if j == id {
                        "this job".into()
                    } else {
                        format!("job {j}")
                    }
                })
                .collect(),
        );
        return Some(format!(
            "services hold what it needs, and they do not end by themselves: {names} \
             (`cmesh service stop <id>` frees {})",
            if n == 1 { "it" } else { "one" }
        ));
    }
    let need = spec.cpus.max(1);
    let mem_free = |w: &&&Worker| spec.mem_mb == 0 || w.free_mem_mb() >= spec.mem_mb;
    if !can.iter().any(|w| w.free_slots() >= need) {
        let users = users()
            .into_iter()
            .map(|(job, n)| {
                if job == id {
                    format!("this job uses {n}")
                } else {
                    format!("job {job} uses {n}")
                }
            })
            .collect();
        if need > 1 {
            let best = can.iter().max_by_key(|w| (w.free_slots(), w.info.slots))?;
            return Some(format!(
                "needs {need} free slots on one machine: the most free now is {} of {} ({}); {}. \
                 Smaller tasks can take slots first, also from newer jobs",
                best.free_slots(),
                best.info.slots,
                best.info.name,
                list(users)
            ));
        }
        let slots: u32 = can.iter().map(|w| w.info.slots).sum();
        return Some(format!(
            "every slot it could use is busy ({slots} on {}): {}",
            plural(can.len(), "machine"),
            list(users)
        ));
    }
    if !can.iter().any(|w| mem_free(&w)) {
        let best = can.iter().max_by_key(|w| w.free_mem_mb())?;
        return Some(format!(
            "needs {} MiB of memory that no task has reserved: the most on one machine now is {} of {} ({})",
            spec.mem_mb,
            best.free_mem_mb(),
            best.info.mem_mb,
            best.info.name
        ));
    }
    if !can.iter().any(|w| w.pick_gpus(spec).is_some()) {
        return Some(format!(
            "needs {} free on one machine: other tasks are using them",
            gpu_want(spec)
        ));
    }
    let mut want = vec![plural(need as usize, "slot")];
    if spec.mem_mb > 0 {
        want.push(format!("{} MiB of memory", spec.mem_mb));
    }
    if spec.gpus > 0 {
        want.push(gpu_want(spec));
    }
    Some(format!(
        "no machine has all it needs free at the same time: {}",
        want.join(", ")
    ))
}

/// Failed tasks of `job` that wait for a worker they have not failed on
/// although another one is free (see [`super::place`]).
fn held_retries(job: &Job, can: &[&Worker], retry_wait: Duration, now: Instant) -> Option<String> {
    if !can.iter().any(|w| w.fits_now(&job.spec)) {
        return None;
    }
    let mut tasks = 0;
    let mut better: BTreeSet<WorkerId> = BTreeSet::new();
    let mut next = Duration::MAX;
    for (failed_on, r) in &job.retries {
        let new = |w: &&&Worker| !failed_on.contains(&w.id);
        let waited = now.saturating_duration_since(r.since);
        if waited >= retry_wait || can.iter().filter(new).any(|w| w.fits_now(&job.spec)) {
            continue;
        }
        let hope: Vec<_> = can
            .iter()
            .filter(new)
            .filter(|w| w.fits_later(&job.spec))
            .map(|w| w.id)
            .collect();
        if !hope.is_empty() {
            tasks += r.queue.len();
            better.extend(hope);
            next = next.min(retry_wait - waited);
        }
    }
    if tasks == 0 {
        return None;
    }
    let names = can
        .iter()
        .filter(|w| better.contains(&w.id))
        .map(|w| w.info.name.clone())
        .collect();
    Some(format!(
        "{} failed before and {} for a machine without that failure, all busy now: {}. \
         In {} min at the latest, one goes back to a machine it failed on",
        plural(tasks, "task"),
        if tasks == 1 { "waits" } else { "wait" },
        list(names),
        next.as_secs().div_ceil(60).max(1)
    ))
}

impl Scheduler {
    /// For each of `ids`: why its queued tasks are not running yet although
    /// some connected worker could run them, as text for people. Jobs
    /// without such a reason are left out: finished, unknown, nothing
    /// queued, about to start, or explained by
    /// [`Scheduler::job_blocked_reasons`].
    ///
    /// Explains the `limit` oldest of them and looks at no more than
    /// 256 older jobs, however long the queue is.
    pub fn wait_reasons(&self, ids: &[JobId], limit: usize) -> HashMap<JobId, Vec<String>> {
        let now = Instant::now();
        let mut out = HashMap::new();
        // Not queued, but in a pause before a service replica starts again.
        let wanted: HashSet<JobId> = ids.iter().copied().collect();
        let services = ids
            .iter()
            .any(|id| self.jobs.get(id).is_some_and(|j| j.spec.service.is_some()));
        for &(at, id, slot) in self.delayed.iter().filter(|_| services) {
            let waits = wanted.contains(&id)
                && self.jobs.get(&id).is_some_and(|j| {
                    !j.cancelled && j.tasks[slot].status == super::TaskStatus::Pending
                });
            if waits {
                out.entry(id).or_insert_with(|| {
                    vec![format!(
                        "a replica that ended starts again after a pause: next in {} s",
                        at.saturating_duration_since(now).as_secs() + 1
                    )]
                });
            }
        }

        let mut queued: Vec<JobId> = wanted
            .into_iter()
            .filter(|id| self.ready.contains(id))
            .collect();
        queued.sort_unstable();
        if queued.is_empty() {
            return out;
        }
        let mut workers: Vec<&Worker> = self.workers.values().collect();
        workers.sort_unstable_by_key(|w| w.id);
        let shape = |job: &Job| {
            let on = (0..workers.len())
                .filter(|&i| workers[i].eligible(&job.spec))
                .collect();
            Shape::new(on, &job.spec)
        };
        let mut groups: BTreeMap<Shape, Ahead> = BTreeMap::new();
        let mut users: HashMap<Vec<usize>, Vec<(JobId, u32)>> = HashMap::new();
        // The first older job that is not looked at.
        let beyond = self.ready.iter().nth(LOOK_AHEAD).copied();
        let mut older = self.ready.iter().copied().take(LOOK_AHEAD).peekable();
        let mut explained = 0;
        for id in queued {
            if explained == limit {
                break;
            }
            while let Some(o) = older.next_if(|&o| o < id) {
                let Some(job) = self.jobs.get(&o) else {
                    continue;
                };
                // Retries may leave a free machine to newer jobs.
                if job.pending.is_empty() {
                    continue;
                }
                groups.entry(shape(job)).or_default().add(Ahead {
                    jobs: 1,
                    tasks: job.pending.len(),
                    first: o,
                });
            }
            let Some(job) = self.jobs.get(&id) else {
                continue;
            };
            let me = shape(job);
            if me.on.is_empty() {
                continue;
            }
            let can: Vec<&Worker> = me.on.iter().map(|&i| workers[i]).collect();
            let room = no_room(id, &job.spec, &can, || {
                users
                    .entry(me.on.clone())
                    .or_insert_with(|| slot_users(&can))
                    .clone()
            });
            let reasons = out.entry(id).or_default();
            if let Some(r) = room {
                reasons.push(r);
                let mut ahead = Ahead::default();
                for (g, a) in &groups {
                    if g.goes_before(&me) {
                        ahead.add(*a);
                    }
                }
                if ahead.jobs > 0 {
                    let more = beyond.is_some_and(|b| b < id);
                    reasons.push(format!(
                        "{} first, with {}{} queued",
                        if ahead.jobs == 1 && !more {
                            format!("job {} is older and is served", ahead.first)
                        } else {
                            format!(
                                "{}{} are served",
                                if more { "at least " } else { "" },
                                plural(ahead.jobs, "older job")
                            )
                        },
                        if more { "at least " } else { "" },
                        plural(ahead.tasks, "task")
                    ));
                }
            } else if let Some(r) = held_retries(job, &can, self.retry_wait, now) {
                reasons.push(r);
            }
            if reasons.is_empty() {
                out.remove(&id);
            } else {
                explained += 1;
            }
        }
        out
    }
}

#[cfg(test)]
mod tests;
