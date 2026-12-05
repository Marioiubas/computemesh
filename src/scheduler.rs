//! Pure scheduling state machine. No I/O lives here, so every rule (placement,
//! retries, requeue-on-worker-loss) is unit-testable and deterministic.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::Instant;

use crate::protocol::{
    JobId, JobSpec, JobView, NodeInfo, TaskResult, TaskSpec, TaskStatus, TaskView, WorkerId,
    MAX_TASKS_PER_JOB,
};

/// A task is abandoned after its worker vanishes this many times. Guards
/// against a command that reliably crashes the machine running it.
pub const MAX_LOSSES: u32 = 5;

#[derive(Debug)]
pub struct Task {
    pub index: i64,
    pub status: TaskStatus,
    /// Attempts that ran to completion with a failure.
    pub attempts: u32,
    /// Times the task was lost because its worker disconnected.
    pub losses: u32,
    pub worker: Option<WorkerId>,
    pub last: Option<TaskResult>,
}

#[derive(Debug)]
pub struct Job {
    pub id: JobId,
    pub spec: JobSpec,
    pub tasks: Vec<Task>,
    pub created: Instant,
    pub finished_at: Option<Instant>,
    /// Set by [`Scheduler::cancel`]: nothing of this job is ever requeued.
    pub cancelled: bool,
}

impl Job {
    pub fn view(&self) -> JobView {
        let count = |s| self.tasks.iter().filter(|t| t.status == s).count();
        let finished = self.is_finished();
        let end = self.finished_at.unwrap_or_else(Instant::now);
        JobView {
            id: self.id,
            name: self.spec.name.clone(),
            total: self.tasks.len(),
            pending: count(TaskStatus::Pending),
            running: count(TaskStatus::Running),
            succeeded: count(TaskStatus::Succeeded),
            failed: count(TaskStatus::Failed),
            elapsed_ms: end.duration_since(self.created).as_millis() as u64,
            finished,
        }
    }

    pub fn is_finished(&self) -> bool {
        self.tasks
            .iter()
            .all(|t| matches!(t.status, TaskStatus::Succeeded | TaskStatus::Failed))
    }
}

#[derive(Debug)]
pub struct Worker {
    pub id: WorkerId,
    pub info: NodeInfo,
    pub busy_slots: u32,
    pub inflight: HashSet<(JobId, usize)>,
    pub completed: u64,
    pub failed: u64,
}

impl Worker {
    fn free_slots(&self) -> u32 {
        self.info.slots.saturating_sub(self.busy_slots)
    }

    /// Can this worker *ever* run tasks of `spec` (ignoring current load)?
    pub fn eligible(&self, spec: &JobSpec) -> bool {
        self.info.slots >= spec.cpus.max(1)
            && (spec.min_mem_mb == 0 || self.info.mem_mb >= spec.min_mem_mb)
            && spec.require_tags.iter().all(|t| self.info.tags.contains(t))
    }
}

/// Placement decision: send `task` to `worker`.
#[derive(Debug, Clone, PartialEq)]
pub struct Assignment {
    pub worker: WorkerId,
    pub task: TaskSpec,
}

#[derive(Default)]
pub struct Scheduler {
    pub workers: HashMap<WorkerId, Worker>,
    pub jobs: BTreeMap<JobId, Job>,
    queue: VecDeque<(JobId, usize)>,
    next_job: JobId,
}

impl Scheduler {
    pub fn new() -> Self {
        Self {
            next_job: 1,
            ..Default::default()
        }
    }

    pub fn add_worker(&mut self, id: WorkerId, info: NodeInfo) {
        self.workers.insert(
            id,
            Worker {
                id,
                info,
                busy_slots: 0,
                inflight: HashSet::new(),
                completed: 0,
                failed: 0,
            },
        );
    }

    /// Removes a worker and puts everything it was running back in the queue.
    /// Returns the number of tasks requeued.
    pub fn remove_worker(&mut self, id: WorkerId) -> usize {
        let Some(w) = self.workers.remove(&id) else {
            return 0;
        };
        let mut requeued = 0;
        for (job_id, slot) in w.inflight {
            let Some(job) = self.jobs.get_mut(&job_id) else {
                continue;
            };
            let task = &mut job.tasks[slot];
            if task.status != TaskStatus::Running || task.worker != Some(id) {
                continue;
            }
            task.worker = None;
            task.losses += 1;
            if task.losses >= MAX_LOSSES || job.cancelled {
                task.status = TaskStatus::Failed;
                if job.is_finished() && job.finished_at.is_none() {
                    job.finished_at = Some(Instant::now());
                }
            } else {
                task.status = TaskStatus::Pending;
                // Lost work goes to the front: it has already waited once.
                self.queue.push_front((job_id, slot));
                requeued += 1;
            }
        }
        requeued
    }

    pub fn submit(&mut self, spec: JobSpec) -> Result<(JobId, usize), String> {
        // Count first: materialising a huge range would exhaust memory.
        let count = spec.task_count();
        if count == 0 {
            return Err("job has no tasks (check --range / --step)".into());
        }
        if count > MAX_TASKS_PER_JOB {
            return Err(format!(
                "job too large: {count} tasks (limit is {MAX_TASKS_PER_JOB})"
            ));
        }
        let indices = spec.indices();
        if indices.len() > 1_000_000 {
            return Err("job too large (limit is 1,000,000 tasks)".into());
        }
        if spec.command.trim().is_empty() {
            return Err("command is empty".into());
        }
        let id = self.next_job;
        self.next_job += 1;
        let n = indices.len();
        let tasks = indices
            .into_iter()
            .map(|index| Task {
                index,
                status: TaskStatus::Pending,
                attempts: 0,
                losses: 0,
                worker: None,
                last: None,
            })
            .collect();
        self.queue.extend((0..n).map(|slot| (id, slot)));
        self.jobs.insert(
            id,
            Job {
                id,
                spec,
                tasks,
                created: Instant::now(),
                finished_at: None,
                cancelled: false,
            },
        );
        Ok((id, n))
    }

    /// Marks every pending task of a job as failed and drops its queue
    /// entries. Tasks already running finish and keep their result, but are
    /// never retried or requeued.
    pub fn cancel(&mut self, id: JobId) -> bool {
        let Some(job) = self.jobs.get_mut(&id) else {
            return false;
        };
        job.cancelled = true;
        for t in &mut job.tasks {
            if t.status == TaskStatus::Pending {
                t.status = TaskStatus::Failed;
            }
        }
        self.queue.retain(|(j, _)| *j != id);
        if job.is_finished() && job.finished_at.is_none() {
            job.finished_at = Some(Instant::now());
        }
        true
    }

    /// Records a result. Returns false if it was stale (the task had already
    /// been reassigned, e.g. after a heartbeat timeout).
    pub fn complete(&mut self, from: WorkerId, r: TaskResult) -> bool {
        let Some(job) = self.jobs.get_mut(&r.job) else {
            return false;
        };
        let Some(task) = job.tasks.get_mut(r.slot) else {
            return false;
        };
        let worker = self.workers.get_mut(&from);
        let owned = task.worker == Some(from) && task.status == TaskStatus::Running;
        if let Some(w) = worker {
            if w.inflight.remove(&(r.job, r.slot)) {
                w.busy_slots = w.busy_slots.saturating_sub(job.spec.cpus.max(1));
            }
            if owned {
                if r.success {
                    w.completed += 1;
                } else {
                    w.failed += 1;
                }
            }
        }
        if !owned {
            return false;
        }
        task.worker = None;
        if r.success {
            task.status = TaskStatus::Succeeded;
        } else {
            task.attempts += 1;
            if task.attempts >= job.spec.max_attempts.max(1) || job.cancelled {
                task.status = TaskStatus::Failed;
            } else {
                task.status = TaskStatus::Pending;
                self.queue.push_back((r.job, r.slot));
            }
        }
        task.last = Some(r);
        if job.is_finished() && job.finished_at.is_none() {
            job.finished_at = Some(Instant::now());
        }
        true
    }

    /// Assigns as many queued tasks as current capacity allows.
    ///
    /// Placement is "least loaded eligible worker": among workers that satisfy
    /// the job's CPU/memory/tag requirements and have enough free slots, pick
    /// the one with the most free slots (ties broken by lowest id so runs are
    /// reproducible). Tasks nobody can take right now stay queued in order.
    pub fn schedule(&mut self) -> Vec<Assignment> {
        let mut out = Vec::new();
        let mut deferred = VecDeque::new();
        while let Some((job_id, slot)) = self.queue.pop_front() {
            let Some(job) = self.jobs.get_mut(&job_id) else {
                continue;
            };
            if job.tasks[slot].status != TaskStatus::Pending {
                continue;
            }
            let need = job.spec.cpus.max(1);
            let best = self
                .workers
                .values()
                .filter(|w| w.eligible(&job.spec) && w.free_slots() >= need)
                .max_by_key(|w| (w.free_slots(), std::cmp::Reverse(w.id)))
                .map(|w| w.id);
            let Some(wid) = best else {
                deferred.push_back((job_id, slot));
                continue;
            };
            let w = self.workers.get_mut(&wid).expect("worker exists");
            w.busy_slots += need;
            w.inflight.insert((job_id, slot));
            let task = &mut job.tasks[slot];
            task.status = TaskStatus::Running;
            task.worker = Some(wid);
            let spec = &job.spec;
            out.push(Assignment {
                worker: wid,
                task: TaskSpec {
                    job: job_id,
                    slot,
                    index: task.index,
                    attempt: task.attempts + task.losses + 1,
                    command: spec.render(job_id, task.index),
                    cpus: need,
                    timeout_secs: spec.timeout_secs,
                    cwd: spec.cwd.clone(),
                    env: spec.env.clone(),
                },
            });
        }
        self.queue = deferred;
        out
    }

    /// Pending tasks of jobs that no connected worker could ever run.
    pub fn unschedulable_jobs(&self) -> Vec<JobId> {
        if self.workers.is_empty() {
            return Vec::new();
        }
        self.jobs
            .values()
            .filter(|j| !j.is_finished())
            .filter(|j| !self.workers.values().any(|w| w.eligible(&j.spec)))
            .map(|j| j.id)
            .collect()
    }

    /// Job summary plus up to `limit` tasks. Output tails are stripped
    /// unless `output` is set. The bool is true when tasks were left out.
    pub fn task_views(
        &self,
        id: JobId,
        failed_only: bool,
        output: bool,
        limit: usize,
    ) -> Option<(JobView, Vec<TaskView>, bool)> {
        let job = self.jobs.get(&id)?;
        let mut matching = job
            .tasks
            .iter()
            .enumerate()
            .filter(|(_, t)| !failed_only || t.status == TaskStatus::Failed);
        let tasks: Vec<TaskView> = matching
            .by_ref()
            .take(limit)
            .map(|(slot, t)| TaskView {
                slot,
                index: t.index,
                status: t.status,
                attempts: t.attempts,
                worker: t
                    .worker
                    .and_then(|w| self.workers.get(&w))
                    .map(|w| w.info.name.clone())
                    .or_else(|| t.last.as_ref().map(|r| r.worker.clone())),
                last: t.last.as_ref().map(|r| {
                    let mut r = r.clone();
                    if !output {
                        r.stdout_tail.clear();
                        r.stderr_tail.clear();
                    }
                    r
                }),
            })
            .collect();
        let truncated = matching.next().is_some();
        Some((job.view(), tasks, truncated))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, slots: u32, mem_mb: u64, tags: &[&str]) -> NodeInfo {
        NodeInfo {
            name: name.into(),
            os: "test".into(),
            arch: "test".into(),
            cpus: slots,
            slots,
            mem_mb,
            tags: tags.iter().map(|s| s.to_string()).collect(),
        }
    }

    fn job(n: i64) -> JobSpec {
        JobSpec {
            name: "j".into(),
            command: "echo {i}".into(),
            start: 1,
            end: n,
            step: 1,
            cpus: 1,
            min_mem_mb: 0,
            require_tags: vec![],
            max_attempts: 2,
            timeout_secs: None,
            cwd: None,
            env: vec![],
        }
    }

    fn result(a: &Assignment, success: bool) -> TaskResult {
        TaskResult {
            job: a.task.job,
            slot: a.task.slot,
            index: a.task.index,
            attempt: a.task.attempt,
            worker: format!("w{}", a.worker),
            success,
            exit_code: Some(if success { 0 } else { 1 }),
            duration_ms: 1,
            stdout_tail: String::new(),
            stderr_tail: String::new(),
            error: None,
        }
    }

    #[test]
    fn respects_slot_capacity_and_balances_load() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 2, 0, &[]));
        s.add_worker(2, node("b", 4, 0, &[]));
        s.submit(job(10)).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 6, "only 6 slots exist");
        assert_eq!(a.iter().filter(|x| x.worker == 1).count(), 2);
        assert_eq!(a.iter().filter(|x| x.worker == 2).count(), 4);
        assert!(s.schedule().is_empty(), "no capacity left");
        assert!(s.complete(a[0].worker, result(&a[0], true)));
        assert_eq!(s.schedule().len(), 1, "freed slot is reused");
    }

    #[test]
    fn finishing_frees_capacity() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        s.submit(job(3)).unwrap();
        for _ in 0..3 {
            let a = s.schedule();
            assert_eq!(a.len(), 1);
            assert!(s.complete(1, result(&a[0], true)));
        }
        let v = s.jobs[&1].view();
        assert!(v.finished);
        assert_eq!(v.succeeded, 3);
    }

    #[test]
    fn failed_tasks_retry_until_max_attempts() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        s.submit(job(1)).unwrap();
        let a1 = s.schedule();
        s.complete(1, result(&a1[0], false));
        let a2 = s.schedule();
        assert_eq!(a2[0].task.attempt, 2);
        s.complete(1, result(&a2[0], false));
        assert!(s.schedule().is_empty());
        let v = s.jobs[&1].view();
        assert_eq!((v.failed, v.finished), (1, true));
    }

    #[test]
    fn worker_loss_requeues_without_burning_attempts() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 2, 0, &[]));
        s.submit(job(2)).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 2);
        assert_eq!(s.remove_worker(1), 2);
        s.add_worker(2, node("b", 2, 0, &[]));
        let b = s.schedule();
        assert_eq!(b.len(), 2);
        assert!(b.iter().all(|x| x.worker == 2));
        // A late result from the dead worker must be ignored.
        assert!(!s.complete(1, result(&a[0], true)));
        for x in &b {
            assert!(s.complete(2, result(x, true)));
        }
        let t = &s.jobs[&1].tasks[0];
        assert_eq!((t.attempts, t.losses), (0, 1));
        assert!(s.jobs[&1].view().finished);
    }

    #[test]
    fn repeated_loss_eventually_fails_task() {
        let mut s = Scheduler::new();
        s.submit(job(1)).unwrap();
        for i in 0..MAX_LOSSES as u64 {
            s.add_worker(i, node("a", 1, 0, &[]));
            assert_eq!(s.schedule().len(), 1);
            s.remove_worker(i);
        }
        assert_eq!(s.jobs[&1].tasks[0].status, TaskStatus::Failed);
    }

    #[test]
    fn tags_and_memory_constrain_placement() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("laptop", 8, 8_000, &[]));
        s.add_worker(2, node("tower", 2, 64_000, &["gpu"]));
        let mut gpu = job(4);
        gpu.require_tags = vec!["gpu".into()];
        s.submit(gpu).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 2);
        assert!(a.iter().all(|x| x.worker == 2));

        let mut big = job(1);
        big.min_mem_mb = 128_000;
        let (id, _) = s.submit(big).unwrap();
        assert!(s.schedule().is_empty());
        assert_eq!(s.unschedulable_jobs(), vec![id]);
    }

    #[test]
    fn multi_slot_tasks_reserve_cpus() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 8, 0, &[]));
        let mut j = job(5);
        j.cpus = 4;
        s.submit(j).unwrap();
        assert_eq!(s.schedule().len(), 2);
    }

    #[test]
    fn cancel_drops_pending_work() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        s.submit(job(5)).unwrap();
        let a = s.schedule();
        assert!(s.cancel(1));
        assert!(s.schedule().is_empty());
        s.complete(1, result(&a[0], true));
        let v = s.jobs[&1].view();
        assert_eq!((v.succeeded, v.failed, v.finished), (1, 4, true));
    }

    #[test]
    fn cancel_stops_retries_and_requeues_of_running_tasks() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 2, 0, &[]));
        s.submit(job(2)).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 2);
        s.cancel(1);
        // A failure after cancel must not be retried...
        assert!(s.complete(1, result(&a[0], false)));
        // ...and losing the worker must not requeue the other task.
        s.remove_worker(1);
        s.add_worker(2, node("b", 2, 0, &[]));
        assert!(s.schedule().is_empty());
        let v = s.jobs[&1].view();
        assert_eq!((v.failed, v.finished), (2, true));
    }

    #[test]
    fn huge_ranges_are_rejected_without_allocating() {
        let mut s = Scheduler::new();
        let mut j = job(1);
        j.start = i64::MIN;
        j.end = i64::MAX;
        assert!(s.submit(j.clone()).unwrap_err().contains("too large"));
        j.start = 0;
        j.end = 10_000_000_000;
        assert!(s.submit(j).is_err());
    }

    #[test]
    fn task_views_page_and_strip_output() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 10, 0, &[]));
        s.submit(job(10)).unwrap();
        for a in s.schedule() {
            let mut r = result(&a, a.task.index % 2 == 0);
            r.stdout_tail = "x".repeat(100);
            s.complete(1, r);
        }
        let (_, t, more) = s.task_views(1, false, false, 3).unwrap();
        assert_eq!((t.len(), more), (3, true));
        assert!(t[0].last.as_ref().unwrap().stdout_tail.is_empty());
        let (_, t, more) = s.task_views(1, false, true, 100).unwrap();
        assert_eq!((t.len(), more), (10, false));
        assert_eq!(t[0].last.as_ref().unwrap().stdout_tail.len(), 100);
    }

    #[test]
    fn rejects_empty_jobs() {
        let mut s = Scheduler::new();
        let mut j = job(0);
        assert!(s.submit(j.clone()).is_err());
        j.end = 3;
        j.command = "  ".into();
        assert!(s.submit(j).is_err());
    }
}
