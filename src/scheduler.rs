//! Pure scheduling state machine. No I/O lives here, so every rule (placement,
//! resource accounting, leases, retries, requeue-on-worker-loss,
//! cancellation, retention) is unit-testable and deterministic.
//!
//! # Queues
//!
//! Every [`Job`] owns the FIFO of its pending task slots, and the scheduler
//! keeps the ordered set of job ids that have pending work (older jobs, i.e.
//! lower ids, first). [`Scheduler::schedule`] therefore never walks tasks
//! that cannot be placed: it costs
//! `O(jobs_with_pending + (assignments + jobs_with_pending) * workers)` and
//! returns at once when no worker has a free slot, independent of how many
//! tasks are queued.
//!
//! # Resources
//!
//! A running task holds `cpus` slots, `mem_mb` MiB and `gpus` specific GPU
//! devices on its worker from the moment it is assigned until its result is
//! accepted or its worker is removed. The memory reservation is scheduler
//! bookkeeping only: nothing stops a task from using more memory than it
//! declared. GPUs are handed out by index (whole devices, never shared
//! between two running tasks) and the worker exposes only those devices to
//! the task through `CUDA_VISIBLE_DEVICES`.
//!
//! # Leases
//!
//! Every assignment gets a fresh [`Lease`] (fencing token) from a counter
//! that only grows. A result is applied only if it comes from the worker that
//! holds the task *and* carries the current lease, so duplicated or delayed
//! results of an earlier run can never overwrite a newer one, even when the
//! same worker ran both.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Bound;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::protocol::{
    features, is_reserved_env, GpuInfo, JobId, JobSpec, JobView, Lease, Msg, NodeInfo, TaskResult,
    TaskSpec, TaskStatus, TaskView, WorkerId, MAX_GPUS, MAX_TASKS_PER_JOB, RESERVED_ENV_PREFIX,
};

/// Blocked reason for an artifact job when no connected worker can stage
/// inputs or collect outputs.
pub const NEEDS_ARTIFACTS: &str =
    "needs artifact support: no connected worker runs ComputeMesh 1.1+ with artifacts enabled";

/// A task is abandoned after its worker vanishes this many times. Guards
/// against a command that reliably crashes the machine running it.
pub const MAX_LOSSES: u32 = 5;

/// Milliseconds since the UNIX epoch, as stored in [`Job::created_unix_ms`].
pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Best-effort monotonic instant for a wall-clock timestamp in the past.
fn instant_from_unix_ms(ms: u64) -> Instant {
    let now = Instant::now();
    let ago = Duration::from_millis(now_unix_ms().saturating_sub(ms));
    now.checked_sub(ago).unwrap_or(now)
}

fn status_idx(s: TaskStatus) -> usize {
    match s {
        TaskStatus::Pending => 0,
        TaskStatus::Running => 1,
        TaskStatus::Succeeded => 2,
        TaskStatus::Failed => 3,
        TaskStatus::Cancelled => 4,
    }
}

#[derive(Debug, Clone)]
pub struct Task {
    pub index: i64,
    pub status: TaskStatus,
    /// Attempts that ran to completion with a failure.
    pub attempts: u32,
    /// Times the task was lost because its worker disconnected.
    pub losses: u32,
    /// Worker currently holding resources for this task: set while the task
    /// is `Running`, and while a `Cancelled` task's process is still alive
    /// (until its result arrives or its worker is removed).
    pub worker: Option<WorkerId>,
    /// Lease of the most recent assignment (`0` = never assigned).
    pub lease: Lease,
    /// Last accepted result (boxed: most tasks of a huge queue have none).
    pub last: Option<Box<TaskResult>>,
}

impl Task {
    fn new(index: i64) -> Self {
        Task {
            index,
            status: TaskStatus::Pending,
            attempts: 0,
            losses: 0,
            worker: None,
            lease: 0,
            last: None,
        }
    }

    /// True for a task that never left its initial state. Storage only needs
    /// to persist the others (see [`Job::snapshot_tasks`]).
    pub fn is_initial(&self) -> bool {
        self.status == TaskStatus::Pending
            && self.attempts == 0
            && self.losses == 0
            && self.last.is_none()
    }
}

/// A task that has left its initial state, as persisted by a storage layer
/// and fed back through [`Scheduler::restore_job`].
#[derive(Debug, Clone, PartialEq)]
pub struct RestoredTask {
    pub slot: usize,
    pub status: TaskStatus,
    pub attempts: u32,
    pub losses: u32,
    pub last: Option<TaskResult>,
}

#[derive(Debug)]
pub struct Job {
    pub id: JobId,
    pub spec: JobSpec,
    pub tasks: Vec<Task>,
    pub created: Instant,
    pub created_unix_ms: u64,
    pub finished_at: Option<Instant>,
    pub finished_unix_ms: Option<u64>,
    /// Set by [`Scheduler::cancel`]: nothing of this job is ever requeued.
    pub cancelled: bool,
    /// Pending task slots in dispatch order. Invariant: contains exactly the
    /// slots whose status is `Pending`, each once.
    pending: VecDeque<usize>,
    /// Task count per status (indexed by `status_idx`).
    counts: [usize; 5],
    /// Tasks whose `worker` is set (resources still reserved).
    held: usize,
}

impl Job {
    fn new(id: JobId, spec: JobSpec, tasks: Vec<Task>, created_unix_ms: u64) -> Self {
        let mut counts = [0; 5];
        let mut pending = VecDeque::new();
        for (slot, t) in tasks.iter().enumerate() {
            counts[status_idx(t.status)] += 1;
            if t.status == TaskStatus::Pending {
                pending.push_back(slot);
            }
        }
        let mut job = Job {
            id,
            spec,
            tasks,
            created: instant_from_unix_ms(created_unix_ms),
            created_unix_ms,
            finished_at: None,
            finished_unix_ms: None,
            cancelled: false,
            pending,
            counts,
            held: 0,
        };
        job.mark_finished_if_done();
        job
    }

    pub fn count(&self, s: TaskStatus) -> usize {
        self.counts[status_idx(s)]
    }

    pub fn view(&self) -> JobView {
        let end = self.finished_at.unwrap_or_else(Instant::now);
        JobView {
            id: self.id,
            name: self.spec.name.clone(),
            total: self.tasks.len(),
            pending: self.count(TaskStatus::Pending),
            running: self.count(TaskStatus::Running),
            succeeded: self.count(TaskStatus::Succeeded),
            failed: self.count(TaskStatus::Failed),
            cancelled: self.count(TaskStatus::Cancelled),
            elapsed_ms: end.saturating_duration_since(self.created).as_millis() as u64,
            finished: self.is_finished(),
            no_eligible_worker: false,
            durable: false,
            blocked_reasons: Vec::new(),
        }
    }

    /// Every task is Succeeded, Failed or Cancelled. O(1).
    pub fn is_finished(&self) -> bool {
        self.count(TaskStatus::Pending) == 0 && self.count(TaskStatus::Running) == 0
    }

    /// Some task (typically a cancelled one whose process is being aborted)
    /// still holds resources on a worker. Such a job is never garbage
    /// collected.
    pub fn holds_resources(&self) -> bool {
        self.held > 0
    }

    /// Number of queued (pending) tasks.
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Tasks that have left their initial state, in the form
    /// [`Scheduler::restore_job`] accepts.
    pub fn snapshot_tasks(&self) -> Vec<RestoredTask> {
        self.tasks
            .iter()
            .enumerate()
            .filter(|(_, t)| !t.is_initial())
            .map(|(slot, t)| RestoredTask {
                slot,
                status: t.status,
                attempts: t.attempts,
                losses: t.losses,
                last: t.last.as_deref().cloned(),
            })
            .collect()
    }

    fn set_status(&mut self, slot: usize, s: TaskStatus) {
        let t = &mut self.tasks[slot];
        self.counts[status_idx(t.status)] -= 1;
        self.counts[status_idx(s)] += 1;
        t.status = s;
    }

    /// Releases the task's hold on its worker (bookkeeping on the job side).
    fn unhold(&mut self, slot: usize) {
        if self.tasks[slot].worker.take().is_some() {
            self.held -= 1;
        }
    }

    fn mark_finished_if_done(&mut self) {
        if self.finished_at.is_none() && self.is_finished() {
            self.finished_at = Some(Instant::now());
            self.finished_unix_ms = Some(now_unix_ms());
        }
    }
}

/// Resources one in-flight assignment holds on its worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InFlight {
    pub lease: Lease,
    pub cpus: u32,
    pub mem_mb: u64,
    /// Indices of the GPUs reserved for it (empty for most tasks).
    pub gpus: Vec<u32>,
}

#[derive(Debug)]
pub struct Worker {
    pub id: WorkerId,
    pub info: NodeInfo,
    pub busy_slots: u32,
    /// Sum of `mem_mb` reservations of the tasks in `inflight`.
    pub reserved_mem_mb: u64,
    pub inflight: HashMap<(JobId, usize), InFlight>,
    pub completed: u64,
    pub failed: u64,
    /// GPU indices reserved by the tasks in `inflight` (their union; no
    /// index is ever held by two tasks).
    pub busy_gpus: BTreeSet<u32>,
}

impl Worker {
    pub fn free_slots(&self) -> u32 {
        self.info.slots.saturating_sub(self.busy_slots)
    }

    /// Memory not reserved by running tasks. A worker with unknown memory
    /// (`info.mem_mb == 0`) has none, so it only takes `mem_mb == 0` tasks.
    pub fn free_mem_mb(&self) -> u64 {
        self.info.mem_mb.saturating_sub(self.reserved_mem_mb)
    }

    /// Can this worker *ever* run tasks of `spec` (ignoring current load)?
    pub fn eligible(&self, spec: &JobSpec) -> bool {
        node_eligible(&self.info, spec)
    }

    /// Can this worker run one more task of `spec` right now?
    fn fits_now(&self, spec: &JobSpec) -> bool {
        self.free_slots() >= spec.cpus.max(1)
            && (spec.mem_mb == 0 || self.free_mem_mb() >= spec.mem_mb)
            && self.eligible(spec)
            && self.pick_gpus(spec).is_some()
    }

    /// The free GPUs a task of `spec` would get here right now, or `None`
    /// if too few are free. Best fit: among free devices with enough VRAM,
    /// the smallest VRAM first (then lowest index), so big cards stay
    /// available for jobs that need them.
    pub fn pick_gpus(&self, spec: &JobSpec) -> Option<Vec<u32>> {
        let need = spec.gpus as usize;
        if need == 0 {
            return Some(Vec::new());
        }
        let mut free: Vec<&GpuInfo> = self
            .info
            .usable_gpus()
            .iter()
            .filter(|g| !self.busy_gpus.contains(&g.index) && gpu_fits(g, spec))
            .collect();
        if free.len() < need {
            return None;
        }
        free.sort_unstable_by_key(|g| (g.vram_mb, g.index));
        Some(free[..need].iter().map(|g| g.index).collect())
    }

    fn reserve(&mut self, key: (JobId, usize), f: InFlight) {
        self.busy_slots += f.cpus;
        self.reserved_mem_mb += f.mem_mb;
        for &g in &f.gpus {
            let fresh = self.busy_gpus.insert(g);
            debug_assert!(fresh, "gpu {g} assigned twice");
        }
        let prev = self.inflight.insert(key, f);
        debug_assert!(prev.is_none(), "task reserved twice on one worker");
    }

    fn release(&mut self, key: (JobId, usize)) -> Option<InFlight> {
        let f = self.inflight.remove(&key)?;
        self.busy_slots = self.busy_slots.saturating_sub(f.cpus);
        self.reserved_mem_mb = self.reserved_mem_mb.saturating_sub(f.mem_mb);
        for g in &f.gpus {
            self.busy_gpus.remove(g);
        }
        Some(f)
    }
}

/// Is GPU `g` big enough for a task of `spec`?
fn gpu_fits(g: &GpuInfo, spec: &JobSpec) -> bool {
    g.vram_mb >= spec.vram_mb
}

/// How many of `n`'s usable GPUs are big enough for `spec`.
fn gpus_fitting(n: &NodeInfo, spec: &JobSpec) -> usize {
    n.usable_gpus().iter().filter(|g| gpu_fits(g, spec)).count()
}

/// Placement decision: send `task` to `worker`.
#[derive(Debug, Clone, PartialEq)]
pub struct Assignment {
    pub worker: WorkerId,
    pub task: TaskSpec,
}

/// Tell a worker to kill the process running assignment `lease`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Abort {
    pub job: JobId,
    pub slot: usize,
    pub lease: Lease,
}

impl From<Abort> for Msg {
    fn from(a: Abort) -> Msg {
        Msg::Abort {
            job: a.job,
            slot: a.slot,
            lease: a.lease,
        }
    }
}

/// What [`Scheduler::complete`] did with a result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    /// The result was applied to a running task.
    Accepted,
    /// The task had been cancelled while running: its resources were freed
    /// and the result stored, but the status stays `Cancelled`.
    Released,
    /// Ignored: unknown task, wrong worker, wrong lease, or not in flight.
    Stale,
}

impl Completion {
    pub fn is_accepted(self) -> bool {
        self == Completion::Accepted
    }
}

#[derive(Debug)]
pub struct Scheduler {
    workers: HashMap<WorkerId, Worker>,
    jobs: BTreeMap<JobId, Job>,
    /// Jobs with a non-empty pending queue, oldest (lowest id) first.
    ready: BTreeSet<JobId>,
    next_job: JobId,
    next_lease: Lease,
    /// Pending-queue elements examined by `schedule` (cost probe for tests
    /// and metrics; never reset).
    queue_touches: u64,
}

impl Default for Scheduler {
    fn default() -> Self {
        Self::new()
    }
}

fn validate(spec: &JobSpec) -> Result<Vec<i64>, String> {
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
    if spec.command.trim().is_empty() {
        return Err("command is empty".into());
    }
    Ok(spec.indices())
}

/// Checks that apply to *new* submissions only. Kept out of [`validate`] so a
/// job a 1.0.0 coordinator accepted still restores from its database.
fn validate_new(spec: &JobSpec) -> Result<Vec<i64>, String> {
    if let Some((k, _)) = spec.env.iter().find(|(k, _)| is_reserved_env(k)) {
        return Err(format!(
            "environment variable {k:?} is reserved: names starting with \
             {RESERVED_ENV_PREFIX} are set by ComputeMesh itself and cannot be \
             passed with --env"
        ));
    }
    if spec.gpus as usize > MAX_GPUS {
        return Err(format!(
            "at most {MAX_GPUS} gpus per task (asked for {})",
            spec.gpus
        ));
    }
    if spec.vram_mb > 0 && spec.gpus == 0 {
        return Err("a VRAM requirement (--vram) needs --gpus of at least 1".into());
    }
    validate(spec)
}

/// Can a machine advertising `n` *ever* run tasks of `spec` (ignoring load)?
fn node_eligible(n: &NodeInfo, spec: &JobSpec) -> bool {
    n.slots >= spec.cpus.max(1)
        && (spec.min_mem_mb == 0 || n.mem_mb >= spec.min_mem_mb)
        && (spec.mem_mb == 0 || n.mem_mb >= spec.mem_mb)
        && spec.require_tags.iter().all(|t| n.tags.contains(t))
        && (!spec.uses_artifacts() || n.has_feature(features::ARTIFACTS))
        && (spec.gpus == 0 || gpus_fitting(n, spec) >= spec.gpus as usize)
}

/// Human-readable GPU requirement of `spec`, e.g. `2 gpus with 16000 MiB
/// VRAM`.
fn gpu_want(spec: &JobSpec) -> String {
    let unit = if spec.gpus == 1 { "gpu" } else { "gpus" };
    if spec.vram_mb > 0 {
        format!("{} {unit} with {} MiB VRAM", spec.gpus, spec.vram_mb)
    } else {
        format!("{} {unit}", spec.gpus)
    }
}

/// Why no worker in `workers` could ever run a task of `spec`, as readable
/// reasons. Pure: depends only on its arguments. Empty if some worker is
/// eligible (see [`Worker::eligible`]).
///
/// Each requirement is checked against the best any worker offers, so
/// every unsatisfiable requirement gets its own reason. If each one is met
/// by *some* worker but no single worker meets them all, one combined
/// reason is returned.
pub fn blocked_reasons(spec: &JobSpec, workers: &[&NodeInfo]) -> Vec<String> {
    if workers.is_empty() {
        return vec!["no workers connected".into()];
    }
    if workers.iter().any(|n| node_eligible(n, spec)) {
        return Vec::new();
    }
    let mut reasons = Vec::new();
    for tag in &spec.require_tags {
        if !workers.iter().any(|n| n.tags.contains(tag)) {
            reasons.push(format!("requires tag {tag}: no connected worker has it"));
        }
    }
    let max_slots = workers.iter().map(|n| n.slots).max().unwrap_or(0);
    let cpus = spec.cpus.max(1);
    if cpus > max_slots {
        reasons.push(format!(
            "needs {cpus} cpus per task: largest worker has {max_slots} slots"
        ));
    }
    let max_mem = workers.iter().map(|n| n.mem_mb).max().unwrap_or(0);
    if spec.mem_mb > max_mem {
        reasons.push(format!(
            "needs {} MiB per task: largest worker offers {max_mem}{}",
            spec.mem_mb,
            if max_mem == 0 {
                " (no worker reports its memory)"
            } else {
                ""
            }
        ));
    }
    if spec.min_mem_mb > max_mem {
        reasons.push(format!(
            "needs a worker with at least {} MiB of memory: largest worker offers {max_mem}",
            spec.min_mem_mb
        ));
    }
    if spec.uses_artifacts() && !workers.iter().any(|n| n.has_feature(features::ARTIFACTS)) {
        reasons.push(NEEDS_ARTIFACTS.into());
    }
    if spec.gpus > 0 {
        let best = workers
            .iter()
            .map(|n| gpus_fitting(n, spec))
            .max()
            .unwrap_or(0);
        if best < spec.gpus as usize {
            reasons.push(format!(
                "needs {}: no connected worker has them{}",
                gpu_want(spec),
                if best > 0 {
                    format!(" (the most on one worker is {best})")
                } else {
                    String::new()
                }
            ));
        }
    }
    if reasons.is_empty() {
        // Every requirement is met somewhere, just not all on one machine.
        let mut want = vec![format!("{cpus} cpus")];
        if spec.mem_mb > 0 {
            want.push(format!("{} MiB per task", spec.mem_mb));
        }
        if spec.min_mem_mb > 0 {
            want.push(format!("{} MiB total memory", spec.min_mem_mb));
        }
        for t in &spec.require_tags {
            want.push(format!("tag {t}"));
        }
        if spec.uses_artifacts() {
            want.push("artifact support".into());
        }
        if spec.gpus > 0 {
            want.push(gpu_want(spec));
        }
        reasons.push(format!(
            "no single connected worker has all of: {}",
            want.join(", ")
        ));
    }
    reasons
}

impl Scheduler {
    pub fn new() -> Self {
        Self::with_seeds(1, 1)
    }

    /// A scheduler whose next job id and next lease start at the given
    /// values, so a restarted coordinator never reuses either. Zero is
    /// bumped to one.
    pub fn with_seeds(next_job: JobId, next_lease: Lease) -> Self {
        Self {
            workers: HashMap::new(),
            jobs: BTreeMap::new(),
            ready: BTreeSet::new(),
            next_job: next_job.max(1),
            next_lease: next_lease.max(1),
            queue_touches: 0,
        }
    }

    /// Id the next submitted job will get.
    pub fn next_job_id(&self) -> JobId {
        self.next_job
    }

    /// Lease the next assignment will get.
    pub fn next_lease(&self) -> Lease {
        self.next_lease
    }

    /// Total pending-queue elements `schedule` has examined so far.
    pub fn queue_touches(&self) -> u64 {
        self.queue_touches
    }

    pub fn workers(&self) -> impl Iterator<Item = &Worker> {
        self.workers.values()
    }

    pub fn worker(&self, id: WorkerId) -> Option<&Worker> {
        self.workers.get(&id)
    }

    /// Jobs in id order.
    pub fn jobs(&self) -> impl Iterator<Item = &Job> {
        self.jobs.values()
    }

    pub fn job(&self, id: JobId) -> Option<&Job> {
        self.jobs.get(&id)
    }

    /// Adds (or replaces) a worker. Its GPU inventory is sanitized first
    /// (see [`NodeInfo::sanitize_gpus`]): without the `gpus` feature it has
    /// no GPUs, and duplicate indices are dropped.
    pub fn add_worker(&mut self, id: WorkerId, mut info: NodeInfo) {
        info.sanitize_gpus();
        // Replacing a live worker must not leak its reservations.
        self.remove_worker(id);
        self.workers.insert(
            id,
            Worker {
                id,
                info,
                busy_slots: 0,
                reserved_mem_mb: 0,
                inflight: HashMap::new(),
                completed: 0,
                failed: 0,
                busy_gpus: BTreeSet::new(),
            },
        );
    }

    /// Removes a worker, frees everything it held and puts its running tasks
    /// back at the front of their jobs' queues (cancelled tasks stay
    /// cancelled). Returns the number of tasks requeued.
    pub fn remove_worker(&mut self, id: WorkerId) -> usize {
        let Some(w) = self.workers.remove(&id) else {
            return 0;
        };
        let mut held: Vec<_> = w.inflight.into_iter().collect();
        // Highest slot first, so after the push_fronts lost work keeps its
        // relative order. Sorting also keeps the outcome deterministic.
        held.sort_unstable_by_key(|&(key, _)| Reverse(key));
        let mut requeued = 0;
        for ((job_id, slot), f) in held {
            let Some(job) = self.jobs.get_mut(&job_id) else {
                continue;
            };
            let t = &job.tasks[slot];
            if t.worker != Some(id) || t.lease != f.lease {
                debug_assert!(false, "worker inflight out of sync with task");
                continue;
            }
            job.unhold(slot);
            if job.tasks[slot].status == TaskStatus::Running {
                job.tasks[slot].losses += 1;
                if job.tasks[slot].losses >= MAX_LOSSES {
                    job.set_status(slot, TaskStatus::Failed);
                } else if job.cancelled {
                    job.set_status(slot, TaskStatus::Cancelled);
                } else {
                    job.set_status(slot, TaskStatus::Pending);
                    // Lost work goes to the front: it has already waited once.
                    job.pending.push_front(slot);
                    self.ready.insert(job_id);
                    requeued += 1;
                }
            }
            job.mark_finished_if_done();
        }
        requeued
    }

    /// Validates `spec` and reserves a job id for it without creating the
    /// job. The coordinator persists the submission under that id and only
    /// then creates it with [`Self::restore_job`], so nothing runs before the
    /// submission is durable. A reserved id that is never used is simply
    /// skipped.
    pub fn reserve_job(&mut self, spec: &JobSpec) -> Result<(JobId, usize), String> {
        let n = validate_new(spec)?.len();
        let id = self.next_job;
        self.next_job += 1;
        Ok((id, n))
    }

    pub fn submit(&mut self, spec: JobSpec) -> Result<(JobId, usize), String> {
        let indices = validate_new(&spec)?;
        let id = self.next_job;
        self.next_job += 1;
        let n = indices.len();
        let tasks = indices.into_iter().map(Task::new).collect();
        self.jobs
            .insert(id, Job::new(id, spec, tasks, now_unix_ms()));
        self.ready.insert(id);
        Ok((id, n))
    }

    /// Cancels a job: pending tasks become `Cancelled` and leave the queue,
    /// running tasks become `Cancelled` too and are returned as aborts for
    /// the coordinator to send. Their resources stay reserved until their
    /// result arrives or their worker is removed. A cancelled job never
    /// requeues anything. Calling it again re-reports the aborts that are
    /// still outstanding. `None` if the job does not exist.
    pub fn cancel(&mut self, id: JobId) -> Option<Vec<(WorkerId, Abort)>> {
        let job = self.jobs.get_mut(&id)?;
        job.cancelled = true;
        while let Some(slot) = job.pending.pop_front() {
            job.set_status(slot, TaskStatus::Cancelled);
        }
        self.ready.remove(&id);
        let mut aborts = Vec::new();
        if job.held > 0 {
            for slot in 0..job.tasks.len() {
                let t = &job.tasks[slot];
                let Some(w) = t.worker else { continue };
                let lease = t.lease;
                if t.status == TaskStatus::Running {
                    job.set_status(slot, TaskStatus::Cancelled);
                }
                aborts.push((
                    w,
                    Abort {
                        job: id,
                        slot,
                        lease,
                    },
                ));
            }
        }
        job.mark_finished_if_done();
        Some(aborts)
    }

    /// Records a result. It is applied only if the task is in flight on
    /// `from` under exactly `r.lease`; anything else (late result from an
    /// evicted worker, duplicate of an earlier attempt, forged lease) is
    /// [`Completion::Stale`] and changes nothing.
    pub fn complete(&mut self, from: WorkerId, r: TaskResult) -> Completion {
        let key = (r.job, r.slot);
        let Some(w) = self.workers.get_mut(&from) else {
            return Completion::Stale;
        };
        match w.inflight.get(&key) {
            Some(f) if f.lease == r.lease => {}
            _ => return Completion::Stale,
        }
        let Some(job) = self.jobs.get_mut(&r.job) else {
            return Completion::Stale;
        };
        let Some(task) = job.tasks.get(r.slot) else {
            return Completion::Stale;
        };
        if task.worker != Some(from)
            || task.lease != r.lease
            || !matches!(task.status, TaskStatus::Running | TaskStatus::Cancelled)
        {
            debug_assert!(false, "worker inflight out of sync with task");
            return Completion::Stale;
        }
        let slot = r.slot;
        w.release(key);
        job.unhold(slot);
        if job.tasks[slot].status == TaskStatus::Cancelled {
            job.tasks[slot].last = Some(Box::new(r));
            return Completion::Released;
        }
        if r.success {
            w.completed += 1;
            job.set_status(slot, TaskStatus::Succeeded);
        } else {
            w.failed += 1;
            job.tasks[slot].attempts += 1;
            if job.cancelled {
                job.set_status(slot, TaskStatus::Cancelled);
            } else if job.tasks[slot].attempts >= job.spec.max_attempts.max(1) {
                job.set_status(slot, TaskStatus::Failed);
            } else {
                job.set_status(slot, TaskStatus::Pending);
                job.pending.push_back(slot);
                self.ready.insert(r.job);
            }
        }
        job.tasks[slot].last = Some(Box::new(r));
        job.mark_finished_if_done();
        Completion::Accepted
    }

    /// Assigns as many queued tasks as current capacity allows.
    ///
    /// Jobs are visited oldest first; within a job, tasks go in queue order.
    /// Placement is "least loaded eligible worker": among workers that
    /// satisfy the job's tag/memory requirements and have enough free slots
    /// and unreserved memory right now, pick the one with the most free
    /// slots (ties broken by lowest id, so runs are reproducible).
    ///
    /// All tasks of a job have identical requirements, so when a job's head
    /// task fits no worker the rest of that job is skipped for this round and
    /// the next job is tried. This is a deliberate, mild priority inversion:
    /// a younger job with small tasks can take capacity that an older job
    /// with big tasks (many cpus or much memory) is waiting for, and the big
    /// job only runs once enough capacity frees up at a moment when nothing
    /// smaller grabs it first.
    ///
    /// Cost is `O(jobs_with_pending + (assignments + jobs_with_pending) *
    /// workers)` and it returns immediately when no worker has a free slot;
    /// queue length does not matter.
    pub fn schedule(&mut self) -> Vec<Assignment> {
        let mut out = Vec::new();
        let mut free: u64 = self.workers.values().map(|w| w.free_slots() as u64).sum();
        let mut cursor = Bound::Unbounded;
        while free > 0 {
            let Some(&job_id) = self.ready.range((cursor, Bound::Unbounded)).next() else {
                break;
            };
            cursor = Bound::Excluded(job_id);
            let Some(job) = self.jobs.get_mut(&job_id) else {
                self.ready.remove(&job_id);
                continue;
            };
            let need = job.spec.cpus.max(1);
            while free > 0 {
                let Some(&slot) = job.pending.front() else {
                    break;
                };
                self.queue_touches += 1;
                let best = self
                    .workers
                    .values()
                    .filter(|w| w.fits_now(&job.spec))
                    .max_by_key(|w| (w.free_slots(), Reverse(w.id)))
                    .map(|w| w.id);
                let Some(wid) = best else {
                    break;
                };
                job.pending.pop_front();
                let lease = self.next_lease;
                self.next_lease += 1;
                let w = self.workers.get_mut(&wid).expect("worker exists");
                let gpus = w.pick_gpus(&job.spec).expect("fits_now checked the gpus");
                w.reserve(
                    (job_id, slot),
                    InFlight {
                        lease,
                        cpus: need,
                        mem_mb: job.spec.mem_mb,
                        gpus: gpus.clone(),
                    },
                );
                free -= need as u64;
                job.set_status(slot, TaskStatus::Running);
                job.held += 1;
                let task = &mut job.tasks[slot];
                task.worker = Some(wid);
                task.lease = lease;
                let spec = &job.spec;
                out.push(Assignment {
                    worker: wid,
                    task: TaskSpec {
                        job: job_id,
                        slot,
                        index: task.index,
                        attempt: task.attempts + task.losses + 1,
                        lease,
                        command: spec.render(job_id, task.index),
                        cpus: need,
                        timeout_secs: spec.timeout_secs,
                        cwd: spec.cwd.clone(),
                        env: spec.env.clone(),
                        inputs: spec.inputs,
                        collect: spec.collect.clone(),
                        max_output_bytes: spec.max_output_bytes,
                        gpus,
                    },
                });
            }
            if job.pending.is_empty() {
                self.ready.remove(&job_id);
            }
        }
        out
    }

    /// Drops finished jobs: every finished job whose finish is older than
    /// `max_age`, then the oldest remaining finished jobs beyond
    /// `max_finished_jobs`. Jobs still holding worker resources (a cancelled
    /// task whose result has not arrived) are kept until released. Returns
    /// the removed ids, oldest first.
    ///
    /// Ages use the wall-clock `finished_unix_ms`, so they survive a
    /// restart (see [`Self::set_finished_unix_ms`]).
    pub fn gc(&mut self, max_finished_jobs: usize, max_age: Duration) -> Vec<JobId> {
        let now = now_unix_ms();
        let max_age_ms = u64::try_from(max_age.as_millis()).unwrap_or(u64::MAX);
        let mut done: Vec<(u64, JobId)> = self
            .jobs
            .values()
            .filter(|j| j.is_finished() && !j.holds_resources())
            .map(|j| (j.finished_unix_ms.unwrap_or(now), j.id))
            .collect();
        done.sort_unstable();
        let excess = done.len().saturating_sub(max_finished_jobs);
        let removed: Vec<JobId> = done
            .into_iter()
            .enumerate()
            .filter(|&(i, (at, _))| i < excess || now.saturating_sub(at) > max_age_ms)
            .map(|(_, (_, id))| id)
            .collect();
        for id in &removed {
            self.jobs.remove(id);
            self.ready.remove(id);
        }
        removed
    }

    /// Re-creates a job from storage. `tasks` lists only tasks that left the
    /// initial state; every other task starts `Pending` with its index from
    /// `spec`. Restored `Running` tasks become `Pending` (their worker is
    /// gone; this does not count as a loss), and in a cancelled job every
    /// unfinished task becomes `Cancelled`. Bumps the next job id and next
    /// lease past anything restored. A job that is already finished gets
    /// "now" as its finish time; use [`Self::set_finished_unix_ms`] to
    /// restore the original.
    pub fn restore_job(
        &mut self,
        id: JobId,
        spec: JobSpec,
        created_unix_ms: u64,
        cancelled: bool,
        tasks: Vec<RestoredTask>,
    ) -> Result<(), String> {
        if self.jobs.contains_key(&id) {
            return Err(format!("job {id} already exists"));
        }
        let indices = validate(&spec)?;
        let mut all: Vec<Task> = indices.into_iter().map(Task::new).collect();
        let mut seen = vec![false; all.len()];
        let mut max_lease = 0;
        for rt in tasks {
            let Some(t) = all.get_mut(rt.slot) else {
                return Err(format!("job {id}: task slot {} out of range", rt.slot));
            };
            if std::mem::replace(&mut seen[rt.slot], true) {
                return Err(format!("job {id}: task slot {} listed twice", rt.slot));
            }
            t.status = match rt.status {
                TaskStatus::Running | TaskStatus::Pending if cancelled => TaskStatus::Cancelled,
                TaskStatus::Running => TaskStatus::Pending,
                s => s,
            };
            t.attempts = rt.attempts;
            t.losses = rt.losses;
            if let Some(r) = &rt.last {
                max_lease = max_lease.max(r.lease);
            }
            t.last = rt.last.map(Box::new);
        }
        if cancelled {
            for t in all.iter_mut().filter(|t| t.status == TaskStatus::Pending) {
                t.status = TaskStatus::Cancelled;
            }
        }
        let mut job = Job::new(id, spec, all, created_unix_ms);
        job.cancelled = cancelled;
        if !job.pending.is_empty() {
            self.ready.insert(id);
        }
        self.jobs.insert(id, job);
        self.next_job = self.next_job.max(id.saturating_add(1));
        self.next_lease = self.next_lease.max(max_lease.saturating_add(1));
        Ok(())
    }

    /// Overrides the finish time of a finished job (used after
    /// [`Self::restore_job`] so retention ages survive a restart). Returns
    /// false if the job does not exist or is not finished.
    pub fn set_finished_unix_ms(&mut self, id: JobId, finished_unix_ms: u64) -> bool {
        match self.jobs.get_mut(&id) {
            Some(job) if job.is_finished() => {
                job.finished_unix_ms = Some(finished_unix_ms);
                job.finished_at = Some(instant_from_unix_ms(finished_unix_ms));
                true
            }
            _ => false,
        }
    }

    /// The task that `worker` is running under `lease`, if that lease is
    /// current: the worker holds the task, the lease matches and the task is
    /// `Running` (not cancelled). This is the check behind every request a
    /// worker makes on behalf of a lease (see `docs/security-model.md`).
    pub fn running_lease(&self, worker: WorkerId, lease: Lease) -> Option<(JobId, usize)> {
        let w = self.workers.get(&worker)?;
        let (&key, _) = w.inflight.iter().find(|(_, f)| f.lease == lease)?;
        let t = self.jobs.get(&key.0)?.tasks.get(key.1)?;
        (t.status == TaskStatus::Running && t.lease == lease && t.worker == Some(worker))
            .then_some(key)
    }

    /// The worker currently holding `lease` (running or cancelled-but-alive),
    /// if any.
    pub fn lease_holder(&self, lease: Lease) -> Option<WorkerId> {
        self.workers
            .values()
            .find(|w| w.inflight.values().any(|f| f.lease == lease))
            .map(|w| w.id)
    }

    /// Unfinished jobs that no connected worker could ever run.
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

    /// Why job `id` cannot make progress right now (see [`blocked_reasons`]).
    /// Empty for finished or unknown jobs, for jobs some connected worker
    /// can run, and for jobs with nothing queued.
    pub fn job_blocked_reasons(&self, id: JobId) -> Vec<String> {
        let Some(job) = self.jobs.get(&id) else {
            return Vec::new();
        };
        if job.is_finished() || job.pending.is_empty() {
            return Vec::new();
        }
        let infos: Vec<&NodeInfo> = self.workers.values().map(|w| &w.info).collect();
        blocked_reasons(&job.spec, &infos)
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
        self.task_views_from(id, failed_only, output, 0, limit)
    }

    /// [`Self::task_views`] skipping the first `offset` matching tasks.
    pub fn task_views_from(
        &self,
        id: JobId,
        failed_only: bool,
        output: bool,
        offset: usize,
        limit: usize,
    ) -> Option<(JobView, Vec<TaskView>, bool)> {
        let job = self.jobs.get(&id)?;
        let mut matching = job
            .tasks
            .iter()
            .enumerate()
            .filter(|(_, t)| !failed_only || t.status == TaskStatus::Failed)
            .skip(offset);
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
                    let mut r = TaskResult::clone(r);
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
    use std::collections::HashSet;

    fn node(name: &str, slots: u32, mem_mb: u64, tags: &[&str]) -> NodeInfo {
        NodeInfo {
            name: name.into(),
            os: "test".into(),
            arch: "test".into(),
            cpus: slots,
            slots,
            mem_mb,
            tags: tags.iter().map(|s| s.to_string()).collect(),
            features: vec![],
            gpus: vec![],
        }
    }

    /// A 1.2 worker with one GPU per entry of `vram` (index = position).
    fn gpu_node(name: &str, slots: u32, vram: &[u64]) -> NodeInfo {
        let mut n = node(name, slots, 0, &[]);
        n.features = vec![features::GPUS.into()];
        n.gpus = vram
            .iter()
            .enumerate()
            .map(|(i, &v)| GpuInfo {
                index: i as u32,
                name: format!("gpu{i}"),
                vram_mb: v,
                kind: "cuda".into(),
            })
            .collect();
        n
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
            mem_mb: 0,
            require_tags: vec![],
            max_attempts: 2,
            timeout_secs: None,
            cwd: None,
            env: vec![],
            inputs: None,
            collect: vec![],
            max_output_bytes: None,
            gpus: 0,
            vram_mb: 0,
        }
    }

    fn result(a: &Assignment, success: bool) -> TaskResult {
        TaskResult {
            job: a.task.job,
            slot: a.task.slot,
            index: a.task.index,
            attempt: a.task.attempt,
            lease: a.task.lease,
            worker: format!("w{}", a.worker),
            success,
            exit_code: Some(if success { 0 } else { 1 }),
            duration_ms: 1,
            stdout_tail: String::new(),
            stderr_tail: String::new(),
            error: None,
            outputs: None,
        }
    }

    fn accept(s: &mut Scheduler, a: &Assignment, success: bool) {
        assert_eq!(
            s.complete(a.worker, result(a, success)),
            Completion::Accepted
        );
    }

    /// Checks every structural invariant of the scheduler. Used by the unit
    /// tests and after every step of the property tests.
    fn check_invariants(s: &Scheduler) {
        for w in s.workers.values() {
            let cpus: u32 = w.inflight.values().map(|f| f.cpus).sum();
            let mem: u64 = w.inflight.values().map(|f| f.mem_mb).sum();
            assert_eq!(w.busy_slots, cpus, "worker {} busy_slots", w.id);
            assert_eq!(w.reserved_mem_mb, mem, "worker {} reserved mem", w.id);
            // GPUs: no device held by two tasks, the busy set is exactly
            // the union of the reservations, and every busy index exists.
            let mut held_gpus = BTreeSet::new();
            for f in w.inflight.values() {
                for &g in &f.gpus {
                    assert!(
                        held_gpus.insert(g),
                        "worker {} gpu {g} double-assigned",
                        w.id
                    );
                }
            }
            assert_eq!(w.busy_gpus, held_gpus, "worker {} busy gpus", w.id);
            for g in &w.busy_gpus {
                assert!(
                    w.info.usable_gpus().iter().any(|x| x.index == *g),
                    "worker {} reserved unknown gpu {g}",
                    w.id
                );
            }
            assert!(w.busy_slots <= w.info.slots, "worker {} over slots", w.id);
            assert!(
                w.reserved_mem_mb <= w.info.mem_mb,
                "worker {} over mem",
                w.id
            );
            for (&(jid, slot), f) in &w.inflight {
                let job = s.jobs.get(&jid).expect("inflight task's job exists");
                let t = &job.tasks[slot];
                assert_eq!(t.worker, Some(w.id));
                assert_eq!(t.lease, f.lease);
                assert!(matches!(
                    t.status,
                    TaskStatus::Running | TaskStatus::Cancelled
                ));
                assert_eq!(f.cpus, job.spec.cpus.max(1));
                assert_eq!(f.mem_mb, job.spec.mem_mb);
                assert_eq!(f.gpus.len(), job.spec.gpus as usize);
                for g in &f.gpus {
                    let info = w.info.gpus.iter().find(|x| x.index == *g).unwrap();
                    assert!(info.vram_mb >= job.spec.vram_mb, "gpu too small");
                }
            }
        }
        for job in s.jobs.values() {
            let mut counts = [0usize; 5];
            let mut held = 0;
            for (slot, t) in job.tasks.iter().enumerate() {
                counts[status_idx(t.status)] += 1;
                if let Some(wid) = t.worker {
                    held += 1;
                    let holders = s
                        .workers
                        .values()
                        .filter(|w| w.inflight.contains_key(&(job.id, slot)))
                        .count();
                    assert_eq!(holders, 1, "task held by exactly one worker");
                    let w = s.workers.get(&wid).expect("holding worker exists");
                    assert_eq!(w.inflight[&(job.id, slot)].lease, t.lease);
                } else {
                    assert_ne!(t.status, TaskStatus::Running, "running task without worker");
                }
                if t.status == TaskStatus::Running {
                    assert!(t.worker.is_some());
                }
            }
            assert_eq!(counts, job.counts, "job {} status counts", job.id);
            assert_eq!(held, job.held, "job {} held count", job.id);
            let mut queued = HashSet::new();
            for &slot in &job.pending {
                assert!(queued.insert(slot), "slot queued twice");
                assert_eq!(job.tasks[slot].status, TaskStatus::Pending);
            }
            assert_eq!(queued.len(), job.count(TaskStatus::Pending));
            assert_eq!(s.ready.contains(&job.id), !job.pending.is_empty());
            assert_eq!(job.finished_at.is_some(), job.is_finished());
            assert_eq!(job.finished_unix_ms.is_some(), job.is_finished());
            if job.cancelled {
                assert!(job.pending.is_empty(), "cancelled job has queued work");
            }
        }
        for id in &s.ready {
            assert!(s.jobs.contains_key(id));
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
        accept(&mut s, &a[0], true);
        assert_eq!(s.schedule().len(), 1, "freed slot is reused");
        check_invariants(&s);
    }

    #[test]
    fn finishing_frees_capacity() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        s.submit(job(3)).unwrap();
        for _ in 0..3 {
            let a = s.schedule();
            assert_eq!(a.len(), 1);
            accept(&mut s, &a[0], true);
        }
        let v = s.jobs[&1].view();
        assert!(v.finished);
        assert_eq!(v.succeeded, 3);
        assert!(s.jobs[&1].finished_unix_ms.unwrap() >= s.jobs[&1].created_unix_ms);
        check_invariants(&s);
    }

    #[test]
    fn failed_tasks_retry_until_max_attempts() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        s.submit(job(1)).unwrap();
        let a1 = s.schedule();
        accept(&mut s, &a1[0], false);
        let a2 = s.schedule();
        assert_eq!(a2[0].task.attempt, 2);
        assert_ne!(a2[0].task.lease, a1[0].task.lease);
        accept(&mut s, &a2[0], false);
        assert!(s.schedule().is_empty());
        let v = s.jobs[&1].view();
        assert_eq!((v.failed, v.finished), (1, true));
        check_invariants(&s);
    }

    #[test]
    fn worker_loss_requeues_without_burning_attempts() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 2, 0, &[]));
        s.submit(job(2)).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 2);
        assert_eq!(s.remove_worker(1), 2);
        check_invariants(&s);
        s.add_worker(2, node("b", 2, 0, &[]));
        let b = s.schedule();
        assert_eq!(b.len(), 2);
        assert!(b.iter().all(|x| x.worker == 2));
        // Lost work keeps its order at the front of the queue.
        assert_eq!((b[0].task.slot, b[1].task.slot), (0, 1));
        // A late result from the dead worker must be ignored.
        assert_eq!(s.complete(1, result(&a[0], true)), Completion::Stale);
        for x in &b {
            accept(&mut s, x, true);
        }
        let t = &s.jobs[&1].tasks[0];
        assert_eq!((t.attempts, t.losses), (0, 1));
        assert!(s.jobs[&1].view().finished);
        check_invariants(&s);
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
        check_invariants(&s);
    }

    #[test]
    fn blocked_reason_no_workers() {
        assert_eq!(blocked_reasons(&job(1), &[]), vec!["no workers connected"]);
        // Through the scheduler: a queued job with zero workers is reported
        // (`unschedulable_jobs` stays silent in that case, as in 1.0).
        let mut s = Scheduler::new();
        let (id, _) = s.submit(job(2)).unwrap();
        assert!(s.unschedulable_jobs().is_empty());
        assert_eq!(s.job_blocked_reasons(id), vec!["no workers connected"]);
        s.add_worker(1, node("a", 1, 0, &[]));
        assert!(s.job_blocked_reasons(id).is_empty());
    }

    #[test]
    fn blocked_reason_missing_tag() {
        let a = node("a", 4, 8000, &["blender"]);
        let mut spec = job(1);
        spec.require_tags = vec!["gpu".into(), "blender".into(), "cuda".into()];
        assert_eq!(
            blocked_reasons(&spec, &[&a]),
            vec![
                "requires tag gpu: no connected worker has it",
                "requires tag cuda: no connected worker has it"
            ]
        );
    }

    #[test]
    fn blocked_reason_mem_per_task() {
        let a = node("a", 4, 8000, &[]);
        let b = node("b", 4, 4000, &[]);
        let mut spec = job(1);
        spec.mem_mb = 12000;
        assert_eq!(
            blocked_reasons(&spec, &[&a, &b]),
            vec!["needs 12000 MiB per task: largest worker offers 8000"]
        );
        let unknown = node("u", 4, 0, &[]);
        spec.mem_mb = 1;
        assert_eq!(
            blocked_reasons(&spec, &[&unknown]),
            vec!["needs 1 MiB per task: largest worker offers 0 (no worker reports its memory)"]
        );
    }

    #[test]
    fn blocked_reason_min_mem() {
        let a = node("a", 4, 8000, &[]);
        let mut spec = job(1);
        spec.min_mem_mb = 64000;
        assert_eq!(
            blocked_reasons(&spec, &[&a]),
            vec!["needs a worker with at least 64000 MiB of memory: largest worker offers 8000"]
        );
    }

    #[test]
    fn blocked_reason_cpus() {
        let a = node("a", 4, 8000, &[]);
        let b = node("b", 2, 8000, &[]);
        let mut spec = job(1);
        spec.cpus = 8;
        assert_eq!(
            blocked_reasons(&spec, &[&a, &b]),
            vec!["needs 8 cpus per task: largest worker has 4 slots"]
        );
    }

    #[test]
    fn blocked_reasons_combined_and_none() {
        let gpu_small = node("g", 2, 4000, &["gpu"]);
        let big = node("b", 16, 64000, &[]);
        let mut spec = job(1);
        spec.cpus = 8;
        spec.require_tags = vec!["gpu".into()];
        // Each requirement is met by some machine, but not by the same one.
        assert_eq!(
            blocked_reasons(&spec, &[&gpu_small, &big]),
            vec!["no single connected worker has all of: 8 cpus, tag gpu"]
        );
        // Several unsatisfiable requirements: one reason each.
        spec.mem_mb = 100_000;
        spec.require_tags = vec!["tpu".into()];
        assert_eq!(blocked_reasons(&spec, &[&gpu_small]).len(), 3);
        // Runnable somewhere: no reasons.
        assert!(blocked_reasons(&job(1), &[&gpu_small]).is_empty());
    }

    #[test]
    fn blocked_reasons_agree_with_eligibility() {
        // Whatever the requirements, "no reasons" <=> some worker is eligible.
        let workers = [
            node("a", 2, 4000, &["gpu"]),
            node("b", 8, 0, &[]),
            node("c", 16, 32000, &["blender"]),
            gpu_node("d", 4, &[8000, 24000]),
        ];
        for cpus in [1, 2, 8, 17] {
            for mem in [0, 4000, 32001] {
                for min_mem in [0, 32000, 40000] {
                    for tags in [vec![], vec!["gpu"], vec!["gpu", "blender"]] {
                        for artifacts in [false, true] {
                            for (gpus, vram) in [(0, 0), (1, 0), (2, 8000), (1, 24000), (3, 0)] {
                                let mut spec = job(1);
                                spec.cpus = cpus;
                                spec.mem_mb = mem;
                                spec.min_mem_mb = min_mem;
                                spec.require_tags = tags.iter().map(|t| t.to_string()).collect();
                                if artifacts {
                                    spec.collect = vec!["out/*".into()];
                                }
                                spec.gpus = gpus;
                                spec.vram_mb = vram;
                                let refs: Vec<&NodeInfo> = workers.iter().collect();
                                let any = workers.iter().any(|w| node_eligible(w, &spec));
                                assert_eq!(
                                    blocked_reasons(&spec, &refs).is_empty(),
                                    any,
                                    "{spec:?}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn gpus_are_reserved_whole_and_released() {
        let mut s = Scheduler::new();
        s.add_worker(1, gpu_node("g", 8, &[24000, 24000]));
        let mut spec = job(3);
        spec.gpus = 1;
        let (id, _) = s.submit(spec).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 2, "two gpus, so two tasks despite 8 slots");
        let mut devs: Vec<_> = a.iter().map(|x| x.task.gpus.clone()).collect();
        devs.sort();
        assert_eq!(devs, vec![vec![0], vec![1]], "different devices");
        assert!(s.schedule().is_empty(), "third task waits for a gpu");
        // Plain cpu tasks still use the free slots.
        s.submit(job(2)).unwrap();
        let cpu = s.schedule();
        assert_eq!(cpu.len(), 2);
        assert!(cpu.iter().all(|x| x.task.gpus.is_empty()));
        check_invariants(&s);
        // Completion frees exactly that device.
        let freed = a[1].task.gpus.clone();
        accept(&mut s, &a[1], true);
        let b = s.schedule();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].task.gpus, freed);
        // A stale result frees nothing.
        let mut stale = result(&b[0], true);
        stale.lease += 1;
        assert_eq!(s.complete(b[0].worker, stale), Completion::Stale);
        assert_eq!(s.workers[&1].busy_gpus.len(), 2);
        check_invariants(&s);
        // Cancelling keeps devices reserved until the process is gone.
        let aborts = s.cancel(id).unwrap();
        assert_eq!(aborts.len(), 2);
        assert_eq!(s.workers[&1].busy_gpus.len(), 2);
        assert_eq!(s.complete(1, result(&a[0], false)), Completion::Released);
        assert_eq!(s.workers[&1].busy_gpus.len(), 1);
        // Worker loss frees the rest with the worker.
        s.remove_worker(1);
        check_invariants(&s);
    }

    #[test]
    fn multi_gpu_tasks_and_vram_best_fit() {
        let mut s = Scheduler::new();
        s.add_worker(1, gpu_node("mixed", 8, &[8000, 24000, 16000, 24000]));
        let mut big = job(1);
        big.gpus = 2;
        big.vram_mb = 16000;
        s.submit(big).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 1);
        // Smallest cards that are big enough: 16000 (idx 2), then 24000 (idx 1).
        assert_eq!(a[0].task.gpus, vec![2, 1]);
        let mut small = job(2);
        small.gpus = 1;
        s.submit(small).unwrap();
        let b = s.schedule();
        let mut got: Vec<_> = b.iter().flat_map(|x| x.task.gpus.clone()).collect();
        got.sort();
        assert_eq!(got, vec![0, 3]);
        check_invariants(&s);
    }

    #[test]
    fn gpu_jobs_skip_workers_without_the_feature() {
        let mut s = Scheduler::new();
        // A 1.1 worker that somehow reports GPUs: not usable.
        let mut old = gpu_node("old", 4, &[24000]);
        old.features.clear();
        s.add_worker(1, old);
        assert!(s.workers[&1].info.gpus.is_empty(), "sanitized away");
        let mut spec = job(1);
        spec.gpus = 1;
        let (id, _) = s.submit(spec).unwrap();
        assert!(s.schedule().is_empty());
        assert_eq!(
            s.job_blocked_reasons(id),
            vec!["needs 1 gpu: no connected worker has them"]
        );
        s.add_worker(2, gpu_node("new", 4, &[24000]));
        let a = s.schedule();
        assert_eq!((a.len(), a[0].worker), (1, 2));
        check_invariants(&s);
    }

    #[test]
    fn gpu_requests_are_validated() {
        let mut s = Scheduler::new();
        let mut spec = job(1);
        spec.vram_mb = 1000;
        assert!(s.submit(spec.clone()).unwrap_err().contains("--gpus"));
        spec.gpus = MAX_GPUS as u32 + 1;
        assert!(s.submit(spec.clone()).unwrap_err().contains("at most"));
        spec.gpus = 1;
        assert!(s.submit(spec).is_ok());
    }

    #[test]
    fn blocked_reason_gpus() {
        let two = gpu_node("two", 4, &[8000, 8000]);
        let apple = {
            let mut n = gpu_node("mac", 4, &[0]);
            n.gpus[0].kind = "metal".into();
            n
        };
        let mut spec = job(1);
        spec.gpus = 2;
        spec.vram_mb = 16000;
        assert_eq!(
            blocked_reasons(&spec, &[&two, &apple]),
            vec!["needs 2 gpus with 16000 MiB VRAM: no connected worker has them"]
        );
        spec.vram_mb = 0;
        spec.gpus = 3;
        assert_eq!(
            blocked_reasons(&spec, &[&two, &apple]),
            vec!["needs 3 gpus: no connected worker has them (the most on one worker is 2)"]
        );
        // Unknown VRAM (Apple unified memory) never satisfies --vram.
        spec.gpus = 1;
        spec.vram_mb = 1;
        assert_eq!(blocked_reasons(&spec, &[&apple]).len(), 1);
        // Combined: gpus on one machine, the tag on another.
        spec.vram_mb = 0;
        spec.require_tags = vec!["blender".into()];
        let tagged = node("b", 4, 0, &["blender"]);
        assert_eq!(
            blocked_reasons(&spec, &[&two, &tagged]),
            vec!["no single connected worker has all of: 1 cpus, tag blender, 1 gpu"]
        );
    }

    fn artifact_node(name: &str, slots: u32) -> NodeInfo {
        let mut n = node(name, slots, 0, &[]);
        n.features = vec![features::ARTIFACTS.into()];
        n
    }

    #[test]
    fn artifact_jobs_only_go_to_artifact_workers() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("old", 8, 0, &[]));
        let mut spec = job(4);
        spec.inputs = Some(crate::artifacts::Digest::of_bytes(b"manifest"));
        let (id, _) = s.submit(spec.clone()).unwrap();
        assert!(s.schedule().is_empty(), "a 1.0 worker must never get it");
        assert_eq!(s.job_blocked_reasons(id), vec![NEEDS_ARTIFACTS.to_string()]);
        assert_eq!(s.unschedulable_jobs(), vec![id]);
        // A plain job still runs on the old worker.
        let (plain, _) = s.submit(job(1)).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].task.job, plain);
        assert!(!a[0].task.uses_workspace());

        s.add_worker(2, artifact_node("new", 2));
        assert!(s.job_blocked_reasons(id).is_empty());
        let a = s.schedule();
        assert_eq!(a.len(), 2);
        for x in &a {
            assert_eq!(x.worker, 2);
            assert_eq!(x.task.inputs, spec.inputs);
        }
        // Combined requirements name artifact support too.
        let mut both = spec.clone();
        both.require_tags = vec!["gpu".into()];
        let refs = [&node("gpu-box", 2, 0, &["gpu"]), &artifact_node("n", 2)];
        assert_eq!(
            blocked_reasons(&both, &refs),
            vec!["no single connected worker has all of: 1 cpus, tag gpu, artifact support"]
        );
        check_invariants(&s);
    }

    #[test]
    fn running_lease_identifies_only_current_assignments() {
        let mut s = Scheduler::new();
        s.add_worker(1, artifact_node("a", 1));
        s.add_worker(2, artifact_node("b", 1));
        let (id, _) = s.submit(job(3)).unwrap();
        let a = s.schedule();
        let (x, y) = (&a[0], &a[1]);
        assert_eq!(
            s.running_lease(x.worker, x.task.lease),
            Some((id, x.task.slot))
        );
        // Another worker cannot claim it, and unknown leases are nothing.
        assert_eq!(s.running_lease(y.worker, x.task.lease), None);
        assert_eq!(s.running_lease(x.worker, x.task.lease + 1000), None);
        assert_eq!(s.running_lease(99, x.task.lease), None);
        // Once the result is in, the lease is dead.
        accept(&mut s, x, true);
        assert_eq!(s.running_lease(x.worker, x.task.lease), None);
        // A cancelled task's lease is dead even while it still holds the slot.
        s.cancel(id);
        assert_eq!(s.running_lease(y.worker, y.task.lease), None);
        assert_eq!(s.lease_holder(y.task.lease), Some(y.worker));
        assert_eq!(s.lease_holder(x.task.lease), None);
        // And an evicted worker's lease is dead.
        let (id2, _) = s.submit(job(1)).unwrap();
        let z = s.schedule().remove(0);
        assert_eq!(z.task.job, id2);
        s.remove_worker(z.worker);
        assert_eq!(s.running_lease(z.worker, z.task.lease), None);
    }

    #[test]
    fn reserved_env_is_rejected_at_submit_but_restores() {
        let mut s = Scheduler::new();
        let mut spec = job(1);
        spec.env = vec![("CMESH_ADMIN_TOKEN".into(), "x".into())];
        let err = s.reserve_job(&spec).unwrap_err();
        assert!(
            err.contains("CMESH_ADMIN_TOKEN") && err.contains("reserved"),
            "{err}"
        );
        assert!(s.submit(spec.clone()).is_err());
        // A job that a 1.0.0 coordinator already accepted still restores
        // (the worker drops the variable when it runs the task).
        s.restore_job(7, spec, 0, false, Vec::new()).unwrap();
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

        // A per-task reservation larger than any machine is unschedulable too.
        let mut fat = job(1);
        fat.mem_mb = 100_000;
        let (fat_id, _) = s.submit(fat).unwrap();
        assert!(s.schedule().is_empty());
        assert_eq!(s.unschedulable_jobs(), vec![id, fat_id]);
        check_invariants(&s);
    }

    #[test]
    fn multi_slot_tasks_reserve_cpus() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 8, 0, &[]));
        let mut j = job(5);
        j.cpus = 4;
        s.submit(j).unwrap();
        assert_eq!(s.schedule().len(), 2);
        assert_eq!(s.workers[&1].busy_slots, 8);
        check_invariants(&s);
    }

    #[test]
    fn memory_reservation_blocks_overcommit_and_frees_on_completion() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 8, 16_000, &[]));
        let mut j = job(8);
        j.mem_mb = 8_000;
        s.submit(j).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 2, "16 GB fits two 8 GB tasks, not eight");
        assert_eq!(s.workers[&1].reserved_mem_mb, 16_000);
        assert_eq!(s.workers[&1].busy_slots, 2);
        assert!(s.schedule().is_empty());
        accept(&mut s, &a[0], true);
        assert_eq!(s.workers[&1].reserved_mem_mb, 8_000);
        let b = s.schedule();
        assert_eq!(b.len(), 1);
        check_invariants(&s);
    }

    #[test]
    fn memory_reservation_freed_on_worker_removal() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 4, 4_000, &[]));
        s.add_worker(2, node("b", 4, 4_000, &[]));
        let mut j = job(4);
        j.mem_mb = 3_000;
        s.submit(j).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 2, "one 3 GB task per 4 GB machine");
        assert_eq!(s.remove_worker(1), 1);
        check_invariants(&s);
        s.add_worker(3, node("c", 4, 4_000, &[]));
        let b = s.schedule();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].worker, 3);
        assert_eq!(s.workers[&3].reserved_mem_mb, 3_000);
        check_invariants(&s);
    }

    #[test]
    fn unknown_memory_worker_only_takes_tasks_without_reservation() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("mystery", 4, 0, &[]));
        let mut j = job(2);
        j.mem_mb = 1;
        let (needs_mem, _) = s.submit(j).unwrap();
        assert!(s.schedule().is_empty());
        assert_eq!(s.unschedulable_jobs(), vec![needs_mem]);
        s.submit(job(2)).unwrap();
        assert_eq!(s.schedule().len(), 2);
        check_invariants(&s);
    }

    #[test]
    fn head_that_fits_nowhere_skips_to_next_job() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 4, 8_000, &[]));
        let mut big = job(2);
        big.mem_mb = 6_000;
        let (big_id, _) = s.submit(big).unwrap();
        let mut small = job(3);
        small.mem_mb = 1_000;
        let (small_id, _) = s.submit(small).unwrap();
        let a = s.schedule();
        // Big job's second task doesn't fit (2 GB left), so the younger
        // small job takes the rest: the documented priority inversion.
        let per_job = |id| a.iter().filter(|x| x.task.job == id).count();
        assert_eq!((per_job(big_id), per_job(small_id)), (1, 2));
        assert_eq!(s.workers[&1].reserved_mem_mb, 8_000);
        check_invariants(&s);
    }

    #[test]
    fn lease_mismatch_is_rejected_even_from_the_same_worker() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 1_000, &[]));
        let mut j = job(1);
        j.max_attempts = 3;
        j.mem_mb = 500;
        s.submit(j).unwrap();
        let first = s.schedule().remove(0);
        accept(&mut s, &first, false);
        let second = s.schedule().remove(0);
        assert_eq!(
            (second.worker, second.task.slot),
            (1, 0),
            "same worker, same task"
        );
        assert!(second.task.lease > first.task.lease);

        // A duplicate of the first run's result (same worker, old lease)...
        assert_eq!(s.complete(1, result(&first, true)), Completion::Stale);
        // ...or a lease that was never issued must change nothing.
        let mut forged = result(&second, true);
        forged.lease += 1_000;
        assert_eq!(s.complete(1, forged), Completion::Stale);
        let t = &s.jobs[&1].tasks[0];
        assert_eq!((t.status, t.attempts), (TaskStatus::Running, 1));
        assert_eq!(s.workers[&1].busy_slots, 1, "resources still held");
        assert_eq!(s.workers[&1].reserved_mem_mb, 500);
        // The right lease from the wrong worker is rejected too.
        s.add_worker(2, node("b", 1, 1_000, &[]));
        assert_eq!(s.complete(2, result(&second, true)), Completion::Stale);
        check_invariants(&s);

        accept(&mut s, &second, true);
        assert_eq!(s.jobs[&1].tasks[0].status, TaskStatus::Succeeded);
        // Replaying the accepted result is stale.
        assert_eq!(s.complete(1, result(&second, true)), Completion::Stale);
        check_invariants(&s);
    }

    #[test]
    fn leases_are_unique_and_seedable() {
        let mut s = Scheduler::with_seeds(10, 500);
        assert_eq!((s.next_job_id(), s.next_lease()), (10, 500));
        s.add_worker(1, node("a", 4, 0, &[]));
        let (id, _) = s.submit(job(4)).unwrap();
        assert_eq!(id, 10);
        let leases: Vec<_> = s.schedule().iter().map(|a| a.task.lease).collect();
        assert_eq!(leases, vec![500, 501, 502, 503]);
        assert_eq!((s.next_job_id(), s.next_lease()), (11, 504));
        let z = Scheduler::with_seeds(0, 0);
        assert_eq!((z.next_job_id(), z.next_lease()), (1, 1));
    }

    #[test]
    fn cancel_drops_pending_work() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        s.submit(job(5)).unwrap();
        let a = s.schedule();
        let aborts = s.cancel(1).unwrap();
        assert_eq!(
            aborts,
            vec![(
                1,
                Abort {
                    job: 1,
                    slot: a[0].task.slot,
                    lease: a[0].task.lease
                }
            )]
        );
        assert!(s.schedule().is_empty());
        let v = s.jobs[&1].view();
        assert_eq!(
            (v.cancelled, v.pending, v.running, v.finished),
            (5, 0, 0, true)
        );
        check_invariants(&s);
        // The aborted run still reports in; resources are freed, status stays.
        assert_eq!(s.complete(1, result(&a[0], true)), Completion::Released);
        let v = s.jobs[&1].view();
        assert_eq!((v.succeeded, v.cancelled, v.finished), (0, 5, true));
        assert_eq!(s.workers[&1].busy_slots, 0);
        assert!(s.jobs[&1].tasks[0].last.is_some());
        assert!(s.cancel(99).is_none());
        check_invariants(&s);
    }

    #[test]
    fn cancel_returns_aborts_and_never_requeues() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 2, 4_000, &[]));
        let mut j = job(2);
        j.mem_mb = 1_000;
        s.submit(j).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 2);
        let aborts = s.cancel(1).unwrap();
        assert_eq!(aborts.len(), 2);
        for (x, (w, ab)) in a.iter().zip(&aborts) {
            assert_eq!(
                (*w, ab.slot, ab.lease),
                (x.worker, x.task.slot, x.task.lease)
            );
            assert!(matches!(Msg::from(*ab), Msg::Abort { .. }));
        }
        // Resources stay reserved until the processes actually stop.
        assert_eq!(s.workers[&1].busy_slots, 2);
        assert_eq!(s.workers[&1].reserved_mem_mb, 2_000);
        // Cancelling again re-reports what is still outstanding.
        assert_eq!(s.cancel(1).unwrap(), aborts);

        // A failure after cancel must not be retried...
        assert_eq!(s.complete(1, result(&a[0], false)), Completion::Released);
        assert_eq!(s.workers[&1].reserved_mem_mb, 1_000);
        assert_eq!(s.cancel(1).unwrap(), aborts[1..].to_vec());
        // ...and losing the worker must not requeue the other task.
        assert_eq!(s.remove_worker(1), 0);
        s.add_worker(2, node("b", 2, 4_000, &[]));
        assert!(s.schedule().is_empty());
        let v = s.jobs[&1].view();
        assert_eq!((v.cancelled, v.failed, v.finished), (2, 0, true));
        assert!(s.cancel(1).unwrap().is_empty());
        check_invariants(&s);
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
    fn reserved_jobs_only_run_once_created() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 4, 0, &[]));
        let (id, n) = s.reserve_job(&job(3)).unwrap();
        assert_eq!((id, n), (1, 3));
        assert!(s.schedule().is_empty(), "reserved job must not run yet");
        assert!(s.reserve_job(&job(0)).is_err(), "validation still applies");
        let (id2, _) = s.reserve_job(&job(1)).unwrap();
        assert_eq!(id2, 2, "failed validation does not consume an id");
        s.restore_job(id, job(3), now_unix_ms(), false, vec![])
            .unwrap();
        assert_eq!(s.schedule().len(), 3);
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

    /// Runs 1,000 complete+schedule rounds on one 4-slot worker with
    /// `queued` tasks waiting, returning the queue elements touched and the
    /// wall time of those rounds.
    fn completion_rounds(queued: i64) -> (u64, Duration) {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 4, 0, &[]));
        s.submit(job(queued + 4)).unwrap();
        let mut running = s.schedule();
        assert_eq!(running.len(), 4);
        let before = s.queue_touches();
        let start = Instant::now();
        for _ in 0..1_000 {
            let a = running.remove(0);
            accept(&mut s, &a, true);
            let next = s.schedule();
            assert_eq!(next.len(), 1);
            running.extend(next);
        }
        let elapsed = start.elapsed();
        assert_eq!(s.jobs[&1].pending_len() as i64, queued - 1_000);
        (s.queue_touches() - before, elapsed)
    }

    /// Regression: `schedule()` used to pop and re-push the whole global
    /// queue on every call (~15 ms per completion with 1,000,000 pending).
    #[test]
    fn scheduling_cost_does_not_grow_with_queue_length() {
        let (small, _) = completion_rounds(2_000);
        let (big, elapsed) = completion_rounds(MAX_TASKS_PER_JOB as i64 - 4);
        eprintln!("1,000 completions, ~1M pending: {big} queue touches, {elapsed:?}");
        assert_eq!(small, 1_000, "one queue element per assignment");
        assert_eq!(big, small, "cost must not depend on queue length");
        assert!(
            elapsed < Duration::from_secs(1),
            "1,000 completions with ~1M pending took {elapsed:?}"
        );
    }

    #[test]
    fn schedule_without_free_slots_touches_no_queue() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 2, 0, &[]));
        for _ in 0..50 {
            s.submit(job(1_000)).unwrap();
        }
        assert_eq!(s.schedule().len(), 2);
        let before = s.queue_touches();
        for _ in 0..100 {
            assert!(s.schedule().is_empty());
        }
        assert_eq!(s.queue_touches(), before);
    }

    #[test]
    fn gc_removes_oldest_beyond_count_and_by_age() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        let ids: Vec<JobId> = (0..4).map(|_| s.submit(job(1)).unwrap().0).collect();
        for _ in 0..4 {
            let a = s.schedule().remove(0);
            accept(&mut s, &a, true);
        }
        let (running, _) = s.submit(job(1)).unwrap();
        s.schedule();
        let hour = Duration::from_secs(3600);
        // Unfinished jobs are never collected; finished ones beyond the
        // limit go oldest first.
        assert_eq!(s.gc(2, hour), vec![ids[0], ids[1]]);
        assert!(s.gc(2, hour).is_empty());
        // Age: job ids[2] finished two hours ago.
        let two_hours_ago = now_unix_ms() - 2 * 3_600_000;
        assert!(s.set_finished_unix_ms(ids[2], two_hours_ago));
        assert!(!s.set_finished_unix_ms(running, two_hours_ago));
        assert_eq!(s.gc(10, hour), vec![ids[2]]);
        assert_eq!(s.gc(0, hour), vec![ids[3]]);
        assert!(s.job(running).is_some());

        // A cancelled job whose task still holds a worker is kept until the
        // worker lets go of it.
        s.cancel(running).unwrap();
        assert!(s.job(running).unwrap().is_finished());
        assert!(s.gc(0, Duration::ZERO).is_empty());
        s.remove_worker(1);
        assert_eq!(s.gc(0, hour), vec![running]);
        assert_eq!(s.jobs().count(), 0);
        check_invariants(&s);
    }

    #[test]
    fn restore_rebuilds_state_and_bumps_counters() {
        let mut s = Scheduler::new();
        let r = |slot: usize, lease: Lease, success: bool| TaskResult {
            job: 7,
            slot,
            index: slot as i64 + 1,
            attempt: 1,
            lease,
            worker: "w".into(),
            success,
            exit_code: Some(0),
            duration_ms: 1,
            stdout_tail: String::new(),
            stderr_tail: String::new(),
            error: None,
            outputs: None,
        };
        let tasks = vec![
            RestoredTask {
                slot: 0,
                status: TaskStatus::Succeeded,
                attempts: 0,
                losses: 0,
                last: Some(r(0, 41, true)),
            },
            RestoredTask {
                slot: 1,
                status: TaskStatus::Failed,
                attempts: 2,
                losses: 0,
                last: Some(r(1, 40, false)),
            },
            RestoredTask {
                slot: 2,
                status: TaskStatus::Running,
                attempts: 1,
                losses: 1,
                last: Some(r(2, 39, false)),
            },
            RestoredTask {
                slot: 3,
                status: TaskStatus::Pending,
                attempts: 1,
                losses: 0,
                last: None,
            },
        ];
        let created = now_unix_ms() - 5_000;
        s.restore_job(7, job(6), created, false, tasks.clone())
            .unwrap();
        let j = s.job(7).unwrap();
        assert_eq!(j.created_unix_ms, created);
        assert!(j.view().elapsed_ms >= 4_000);
        let v = j.view();
        assert_eq!((v.succeeded, v.failed, v.pending, v.running), (1, 1, 4, 0));
        assert_eq!(j.tasks[2].status, TaskStatus::Pending, "running -> pending");
        assert_eq!((j.tasks[2].attempts, j.tasks[2].losses), (1, 1));
        assert_eq!((s.next_job_id(), s.next_lease()), (8, 42));
        // Snapshot round-trips (with Running already turned into Pending).
        let snap = j.snapshot_tasks();
        assert_eq!(snap.len(), 4);
        assert_eq!(snap[2].status, TaskStatus::Pending);
        check_invariants(&s);

        s.add_worker(1, node("a", 8, 0, &[]));
        let a = s.schedule();
        assert_eq!(
            a.iter().map(|x| x.task.slot).collect::<Vec<_>>(),
            vec![2, 3, 4, 5]
        );
        assert!(a.iter().all(|x| x.task.lease >= 42));
        assert_eq!(a[0].task.attempt, 3);
        let (next, _) = s.submit(job(1)).unwrap();
        assert_eq!(next, 8);
        check_invariants(&s);

        // Cancelled job: nothing becomes runnable; finished immediately.
        s.restore_job(3, job(3), created, true, tasks[2..3].to_vec())
            .unwrap();
        let j = s.job(3).unwrap();
        assert!(j.cancelled && j.is_finished());
        assert_eq!(j.view().cancelled, 3);
        assert!(s.set_finished_unix_ms(3, created + 1));
        assert_eq!(s.job(3).unwrap().finished_unix_ms, Some(created + 1));
        assert_eq!(s.next_job_id(), 9, "older ids don't move the counter back");
        check_invariants(&s);

        // Errors.
        assert!(s.restore_job(7, job(6), created, false, vec![]).is_err());
        let bad = RestoredTask {
            slot: 9,
            ..tasks[0].clone()
        };
        assert!(s
            .restore_job(20, job(3), created, false, vec![bad])
            .is_err());
        let dup = vec![tasks[0].clone(), tasks[0].clone()];
        assert!(s.restore_job(21, job(3), created, false, dup).is_err());
        assert!(s.job(20).is_none() && s.job(21).is_none());
    }

    mod props {
        use super::*;
        use proptest::prelude::*;

        #[derive(Debug, Clone, Copy)]
        enum LeaseMode {
            Right,
            Stale,
            Forged,
            OtherWorker,
        }

        #[derive(Debug, Clone)]
        enum Op {
            AddWorker {
                slots: u32,
                mem: u64,
                gpu: bool,
                /// VRAM of each GPU device (empty: none).
                devices: Vec<u64>,
            },
            RemoveWorker(usize),
            Submit {
                n: i64,
                cpus: u32,
                mem: u64,
                gpu: bool,
                attempts: u32,
                gpus: u32,
                vram: u64,
            },
            Schedule,
            Complete {
                pick: usize,
                success: bool,
                mode: LeaseMode,
            },
            Cancel(usize),
        }

        fn op() -> impl Strategy<Value = Op> {
            let mem = prop_oneof![Just(0u64), Just(1_000), Just(4_000)];
            let task_mem = prop_oneof![Just(0u64), Just(500), Just(2_000)];
            let mode = prop_oneof![
                5 => Just(LeaseMode::Right),
                1 => Just(LeaseMode::Stale),
                1 => Just(LeaseMode::Forged),
                1 => Just(LeaseMode::OtherWorker),
            ];
            let vram = prop_oneof![Just(0u64), Just(8_000), Just(24_000)];
            let devices = proptest::collection::vec(vram, 0..=3);
            let gpus = prop_oneof![3 => Just(0u32), 2 => Just(1), 1 => Just(2), 1 => Just(4)];
            let want_vram = prop_oneof![Just(0u64), Just(8_000), Just(24_000)];
            prop_oneof![
                2 => (1u32..=4, mem, any::<bool>(), devices).prop_map(
                    |(slots, mem, gpu, devices)| Op::AddWorker { slots, mem, gpu, devices }
                ),
                1 => any::<usize>().prop_map(Op::RemoveWorker),
                2 => (1i64..=6, 1u32..=3, task_mem, any::<bool>(), 1u32..=3, gpus, want_vram)
                    .prop_map(|(n, cpus, mem, gpu, attempts, gpus, vram)| Op::Submit {
                        n,
                        cpus,
                        mem,
                        gpu,
                        attempts,
                        gpus,
                        vram: if gpus == 0 { 0 } else { vram },
                    }),
                4 => Just(Op::Schedule),
                6 => (any::<usize>(), any::<bool>(), mode)
                    .prop_map(|(pick, success, mode)| Op::Complete { pick, success, mode }),
                1 => any::<usize>().prop_map(Op::Cancel),
            ]
        }

        struct Harness {
            s: Scheduler,
            next_worker: WorkerId,
            live: Vec<WorkerId>,
            jobs: Vec<JobId>,
            issued: Vec<Assignment>,
            leases: HashSet<Lease>,
        }

        impl Harness {
            fn schedule(&mut self) -> Vec<Assignment> {
                let out = self.s.schedule();
                for a in &out {
                    assert!(self.leases.insert(a.task.lease), "lease reused");
                    assert!(self.s.workers.contains_key(&a.worker));
                }
                self.issued.extend(out.iter().cloned());
                out
            }

            fn apply(&mut self, op: Op) {
                match op {
                    Op::AddWorker {
                        slots,
                        mem,
                        gpu,
                        devices,
                    } => {
                        let id = self.next_worker;
                        self.next_worker += 1;
                        let mut info = gpu_node("w", slots, &devices);
                        info.mem_mb = mem;
                        if gpu {
                            info.tags = vec!["gpu".into()];
                        }
                        self.s.add_worker(id, info);
                        self.live.push(id);
                    }
                    Op::RemoveWorker(i) => {
                        if !self.live.is_empty() {
                            let id = self.live.remove(i % self.live.len());
                            self.s.remove_worker(id);
                        }
                    }
                    Op::Submit {
                        n,
                        cpus,
                        mem,
                        gpu,
                        attempts,
                        gpus,
                        vram,
                    } => {
                        let mut j = job(n);
                        j.cpus = cpus;
                        j.mem_mb = mem;
                        j.max_attempts = attempts;
                        j.gpus = gpus;
                        j.vram_mb = vram;
                        if gpu {
                            j.require_tags = vec!["gpu".into()];
                        }
                        self.jobs.push(self.s.submit(j).unwrap().0);
                    }
                    Op::Schedule => {
                        self.schedule();
                    }
                    Op::Complete {
                        pick,
                        success,
                        mode,
                    } => {
                        if self.issued.is_empty() {
                            return;
                        }
                        let a = self.issued[pick % self.issued.len()].clone();
                        let mut r = result(&a, success);
                        let mut from = a.worker;
                        match mode {
                            LeaseMode::Right => {}
                            LeaseMode::Stale => r.lease -= 1,
                            LeaseMode::Forged => r.lease += 1_000_000,
                            LeaseMode::OtherWorker => from = a.worker + 1_000,
                        }
                        let t = &self.s.jobs[&a.task.job].tasks[a.task.slot];
                        let holds = t.worker == Some(a.worker) && t.lease == a.task.lease;
                        let expected = match (mode, holds, t.status) {
                            (LeaseMode::Right, true, TaskStatus::Running) => Completion::Accepted,
                            (LeaseMode::Right, true, TaskStatus::Cancelled) => Completion::Released,
                            _ => Completion::Stale,
                        };
                        let held = |s: &Scheduler| {
                            s.workers
                                .get(&a.worker)
                                .map(|w| (w.busy_slots, w.reserved_mem_mb, w.busy_gpus.clone()))
                        };
                        let busy_before = held(&self.s);
                        assert_eq!(self.s.complete(from, r), expected);
                        if expected == Completion::Stale {
                            assert_eq!(busy_before, held(&self.s), "stale result freed resources");
                        } else if let Some((_, _, gpus)) = held(&self.s) {
                            for g in &a.task.gpus {
                                assert!(!gpus.contains(g), "completed task kept its gpu");
                            }
                        }
                    }
                    Op::Cancel(i) => {
                        if self.jobs.is_empty() {
                            return;
                        }
                        let id = self.jobs[i % self.jobs.len()];
                        let aborts = self.s.cancel(id).unwrap();
                        for (w, ab) in aborts {
                            let t = &self.s.jobs[&id].tasks[ab.slot];
                            assert_eq!(t.status, TaskStatus::Cancelled);
                            assert_eq!((t.worker, t.lease), (Some(w), ab.lease));
                        }
                        assert_eq!(self.s.jobs[&id].pending_len(), 0);
                    }
                }
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(400))]

            #[test]
            fn invariants_hold_and_everything_drains(ops in proptest::collection::vec(op(), 1..150)) {
                let mut h = Harness {
                    s: Scheduler::new(),
                    next_worker: 1,
                    live: Vec::new(),
                    jobs: Vec::new(),
                    issued: Vec::new(),
                    leases: HashSet::new(),
                };
                for op in ops {
                    h.apply(op);
                    check_invariants(&h.s);
                }

                // Events stop. Every outstanding run reports success, and a
                // worker able to run any task joins (none leave any more).
                let issued = std::mem::take(&mut h.issued);
                for a in &issued {
                    h.s.complete(a.worker, result(a, true));
                    check_invariants(&h.s);
                }
                h.apply(Op::AddWorker {
                    slots: 4,
                    mem: 4_000,
                    gpu: true,
                    devices: vec![24_000; 4],
                });
                let mut rounds = 0;
                loop {
                    let batch = h.schedule();
                    check_invariants(&h.s);
                    if batch.is_empty() {
                        break;
                    }
                    for a in &batch {
                        accept(&mut h.s, a, true);
                    }
                    check_invariants(&h.s);
                    rounds += 1;
                    prop_assert!(rounds < 10_000, "did not drain");
                }
                for j in h.s.jobs.values() {
                    prop_assert!(j.is_finished(), "job {} not finished: {:?}", j.id, j.view());
                    prop_assert!(!j.holds_resources());
                }
                for w in h.s.workers.values() {
                    prop_assert_eq!(w.busy_slots, 0);
                    prop_assert_eq!(w.reserved_mem_mb, 0);
                    prop_assert!(w.busy_gpus.is_empty());
                }
                prop_assert!(h.s.ready.is_empty());
            }
        }
    }
}
