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

mod wait;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::isolation::Isolation;
use crate::protocol::{
    features, is_reserved_env, Digest, GpuInfo, JobId, JobSpec, JobView, Lease, Msg, NodeInfo,
    Probe, ReplicaState, TaskResult, TaskSpec, TaskStatus, TaskView, WorkerId, MAX_DEPENDENCIES,
    MAX_DEPENDENCY_ENTRIES, MAX_GPUS, MAX_PROBE_LEN, MAX_REPLICAS, MAX_TASKS_PER_JOB,
    RESERVED_ENV_PREFIX,
};

/// Blocked reason for an artifact job when no connected worker can stage
/// inputs or collect outputs.
pub const NEEDS_ARTIFACTS: &str =
    "needs artifact support: no connected worker runs ComputeMesh 1.1+ with artifacts enabled";

/// Blocked reason for a service when no connected worker can run replicas.
pub const NEEDS_SERVICES: &str =
    "needs service support: no connected worker runs ComputeMesh 1.3 or newer";

/// A task is abandoned after its worker vanishes this many times. Guards
/// against a command that reliably crashes the machine running it.
pub const MAX_LOSSES: u32 = 5;

/// How long a service replica whose start record could not be committed
/// waits before it is dispatched again (CM13-04).
pub const UNSTARTED_RETRY: Duration = Duration::from_secs(1);

/// What [`Scheduler::unstarted`] did with a dispatch that was never sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unstarted {
    /// The job was cancelled meanwhile: the slot is released. `finished`
    /// is true if that finished the job.
    Released { finished: bool },
    /// The replica goes back to pending and is dispatched again after
    /// [`UNSTARTED_RETRY`].
    Retry,
    /// The lease is no longer current (worker lost, slot dispatched again):
    /// nothing changed.
    Stale,
}

/// A service replica that ran at least this long before exiting is
/// restarted after the shortest wait; shorter runs double the wait.
pub const STABLE_RUN: Duration = Duration::from_secs(60);

/// Wait before restarting a replica that exited `streak` times in a row
/// after short runs: 1 s, 2 s, 4 s, ... up to `max_secs`.
pub fn restart_backoff(streak: u32, max_secs: u64) -> Duration {
    let secs = 1u64.checked_shl(streak.min(20)).unwrap_or(u64::MAX);
    Duration::from_secs(secs.min(max_secs.max(1)))
}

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
    /// Attempts that ran to completion with a failure. For a service
    /// replica: every exit, whatever its exit code, but not an attempt
    /// whose process never started (CM13-06).
    pub attempts: u32,
    /// Times the task was lost because its worker disconnected. For a
    /// service replica also every coordinator restart while it ran, but not
    /// a worker lost before its `Assign` was sent (CM13-05).
    pub losses: u32,
    /// Worker currently holding resources for this task: set while the task
    /// is `Running`, and while a `Cancelled` task's process is still alive
    /// (until its result arrives or its worker is removed).
    pub worker: Option<WorkerId>,
    /// Lease of the most recent assignment (`0` = never assigned).
    pub lease: Lease,
    /// Last accepted result (boxed: most tasks of a huge queue have none).
    pub last: Option<Box<TaskResult>>,
    /// Service replicas: health of the current run, as its worker reported.
    pub replica: Option<ReplicaState>,
    /// Service replicas: `host:port` of the current run.
    pub endpoint: Option<String>,
    /// Service replicas: exits in a row after short runs (restart backoff).
    pub crash_streak: u32,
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
            replica: None,
            endpoint: None,
            crash_streak: 0,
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

/// How long retries wait for a worker they have not failed on while none of
/// them gets one. Then a single one goes back to a worker it failed on, and
/// the wait starts again: a broken machine uses up few attempts, and no
/// retry waits for ever beside an idle one.
const RETRY_WAIT: Duration = Duration::from_secs(600);

/// Pending tasks that failed on the same workers.
#[derive(Debug)]
struct Retries {
    queue: VecDeque<usize>,
    /// When one of them was last placed (or the first one queued).
    since: Instant,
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
    /// slots whose status is `Pending` and that are not in `retries`, each
    /// once.
    pending: VecDeque<usize>,
    /// Pending batch tasks that already failed, in queue order, grouped by
    /// the workers they failed on (sorted). Everything in a group can go to
    /// the same workers, so scheduling only looks at its first task.
    retries: BTreeMap<Vec<WorkerId>, Retries>,
    /// Workers each unfinished batch task has failed on, sorted. Not saved:
    /// after a restart workers have new ids anyway.
    failed_on: HashMap<usize, Vec<WorkerId>>,
    /// Task count per status (indexed by `status_idx`).
    counts: [usize; 5],
    /// Tasks whose `worker` is set (resources still reserved).
    held: usize,
    /// Why the scheduler cancelled this job on its own (a dependency did
    /// not succeed, or its dependency inputs could not be prepared).
    pub cancel_reason: Option<String>,
    /// Dependencies that have not finished yet. While non-empty the job's
    /// pending tasks stay out of the ready set.
    waiting_on: BTreeSet<JobId>,
    /// Every dependency succeeded, but the `inputs_from` manifest has not
    /// been provided yet ([`Scheduler::provide_inputs`]).
    needs_inputs: bool,
    /// Effective input manifest of a job with `inputs_from` (its own
    /// inputs plus the dependencies' outputs), once provided.
    resolved_inputs: Option<Digest>,
    /// This unfinished job keeps its dependencies from being garbage
    /// collected (counted in `Scheduler::holders`).
    holds_deps: bool,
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
            retries: BTreeMap::new(),
            failed_on: HashMap::new(),
            counts,
            held: 0,
            cancel_reason: None,
            waiting_on: BTreeSet::new(),
            needs_inputs: false,
            resolved_inputs: None,
            holds_deps: false,
        };
        job.mark_finished_if_done();
        job
    }

    /// Every task succeeded.
    pub fn all_succeeded(&self) -> bool {
        self.count(TaskStatus::Succeeded) == self.tasks.len()
    }

    /// Unfinished and held back by its dependencies: some has not finished
    /// yet, or the `inputs_from` manifest is still being prepared.
    pub fn is_waiting(&self) -> bool {
        !self.is_finished() && (!self.waiting_on.is_empty() || self.needs_inputs)
    }

    /// May its pending tasks be scheduled?
    fn runnable(&self) -> bool {
        !self.cancelled && self.waiting_on.is_empty() && !self.needs_inputs
    }

    /// The input manifest its tasks run with: the spec's `inputs`, or for a
    /// job with `inputs_from` the manifest combining them with the
    /// dependencies' outputs (`None` until provided).
    pub fn inputs(&self) -> Option<Digest> {
        if self.spec.inputs_from.is_empty() {
            self.spec.inputs
        } else {
            self.resolved_inputs
        }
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
            wait_reasons: Vec::new(),
            depends_on: self.spec.dependencies(),
            cancel_reason: self.cancel_reason.clone(),
            service: self.spec.service.is_some(),
            endpoints: self
                .tasks
                .iter()
                .filter(|t| {
                    t.status == TaskStatus::Running && t.replica == Some(ReplicaState::Ready)
                })
                .filter_map(|t| t.endpoint.clone())
                .collect(),
            ready: self
                .tasks
                .iter()
                .filter(|t| {
                    t.status == TaskStatus::Running && t.replica == Some(ReplicaState::Ready)
                })
                .count() as u32,
            // Every restart of a replica: its own exits (`attempts`), lost
            // workers and coordinator restarts (`losses`).
            restarts: if self.spec.service.is_some() {
                self.tasks
                    .iter()
                    .map(|t| t.attempts.saturating_add(t.losses))
                    .fold(0, u32::saturating_add)
            } else {
                0
            },
            isolation: Some(self.spec.isolation.as_str().into()),
            broker_policy: self.spec.broker.as_ref().map(|b| b.policy_digest.clone()),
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
        self.pending.len() + self.retries.values().map(|r| r.queue.len()).sum::<usize>()
    }

    /// Is any task queued?
    fn has_queued(&self) -> bool {
        !self.pending.is_empty() || !self.retries.is_empty()
    }

    /// Queues a pending task: at the front if its worker was lost (it has
    /// already waited once), else at the back.
    fn enqueue(&mut self, slot: usize, front: bool) {
        let q = match self.failed_on.get(&slot) {
            Some(workers) => {
                let new = || Retries {
                    queue: VecDeque::new(),
                    since: Instant::now(),
                };
                &mut self
                    .retries
                    .entry(workers.clone())
                    .or_insert_with(new)
                    .queue
            }
            None => &mut self.pending,
        };
        if front {
            q.push_front(slot);
        } else {
            q.push_back(slot);
        }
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

    /// Records the finish time if the job just finished. Returns true on
    /// that transition (exactly once per job).
    fn mark_finished_if_done(&mut self) -> bool {
        if self.finished_at.is_none() && self.is_finished() {
            self.finished_at = Some(Instant::now());
            self.finished_unix_ms = Some(now_unix_ms());
            return true;
        }
        false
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
    /// A service replica whose `Assign` the coordinator still holds until
    /// its start record commits (CM13-04). Its worker has not been told to
    /// start it, so losing the worker loses nothing that ran (CM13-05).
    pub unsent: bool,
    /// A service replica: it holds its resources until the service stops.
    pub service: bool,
}

/// Picks the worker for a task that has failed on `failed_on` before: the
/// one with the most free slots (then the lowest id) that it has not failed
/// on. If none of those is free, any other, but only if none could take the
/// task even once the batch work there has ended, or if it is `overdue`.
///
/// A worker that has completed other tasks of the job is no exception: it
/// may lack what only some of them need.
///
/// `None` if nothing is free, or it should wait for a better worker.
fn place(
    workers: &HashMap<WorkerId, Worker>,
    spec: &JobSpec,
    failed_on: &[WorkerId],
    overdue: bool,
) -> Option<WorkerId> {
    let fits = || workers.values().filter(|w| w.fits_now(spec));
    let load = |w: &&Worker| (w.free_slots(), Reverse(w.id));
    let new = |w: &&Worker| !failed_on.contains(&w.id);
    if let Some(w) = fits().filter(new).max_by_key(load) {
        return Some(w.id);
    }
    let any = fits().max_by_key(load)?;
    let wait = !overdue && workers.values().any(|w| new(&w) && w.fits_later(spec));
    (!wait).then_some(any.id)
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
    /// Address service clients reach this worker at (its connection's IP),
    /// used for replica endpoints.
    pub host: Option<String>,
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

    /// Could this worker run a task of `spec` once its batch tasks have
    /// ended? Services do not end, so what they hold does not count.
    fn fits_later(&self, spec: &JobSpec) -> bool {
        let services = || self.inflight.values().filter(|f| f.service);
        let slots: u32 = services().map(|f| f.cpus).sum();
        let mem: u64 = services().map(|f| f.mem_mb).sum();
        let gpus = self
            .info
            .usable_gpus()
            .iter()
            .filter(|g| gpu_fits(g, spec) && !services().any(|f| f.gpus.contains(&g.index)));
        self.eligible(spec)
            && self.info.slots.saturating_sub(slots) >= spec.cpus.max(1)
            && (spec.mem_mb == 0 || self.info.mem_mb.saturating_sub(mem) >= spec.mem_mb)
            && (spec.gpus == 0 || gpus.count() >= spec.gpus as usize)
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

/// A change of a job's dependency state that the caller must act on. Taken
/// with [`Scheduler::take_events`] after any call that can finish or create
/// a job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DepEvent {
    /// Every dependency succeeded; the job's tasks are schedulable now.
    Released(JobId),
    /// Every dependency succeeded, but the job stages outputs of some of
    /// them (`inputs_from`): build the combined input manifest from
    /// [`Scheduler::inputs_plan`] and hand it to
    /// [`Scheduler::provide_inputs`]. Until then nothing of it runs.
    NeedsInputs(JobId),
    /// The scheduler cancelled the job (a dependency did not succeed). Like
    /// a user cancel, it must be persisted (`MarkCancelled`).
    Cancelled { job: JobId, reason: String },
}

/// A dependency task's index and output manifest (if it reported one).
pub type TaskOutputs = (i64, Option<Digest>);

/// What a job with `inputs_from` stages, read from the scheduler while its
/// dependencies are retained: its own input manifest plus, per dependency
/// in id order, each task's index and output manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputsPlan {
    pub job: JobId,
    pub base: Option<Digest>,
    pub deps: Vec<(JobId, Vec<TaskOutputs>)>,
}

/// Why `dep` (a finished job) does not satisfy its dependents.
fn unsuccessful_reason(dep: &Job) -> String {
    let id = dep.id;
    if dep.cancel_reason.is_some() {
        format!(
            "dependency job {id} was cancelled because one of its own dependencies did not succeed"
        )
    } else if dep.cancelled {
        format!("dependency job {id} was cancelled")
    } else {
        format!(
            "dependency job {id} failed ({} of {} tasks failed)",
            dep.count(TaskStatus::Failed),
            dep.tasks.len()
        )
    }
}

#[derive(Debug)]
pub struct Scheduler {
    workers: HashMap<WorkerId, Worker>,
    jobs: BTreeMap<JobId, Job>,
    /// Dependency id -> jobs waiting for it to finish. A waiter that
    /// finishes first (cancelled) leaves a stale entry, counted in
    /// `stale_dependents` and compacted away once it is half the list, so
    /// the index stays proportional to the live waiters.
    dependents: HashMap<JobId, Vec<JobId>>,
    /// Stale entries per `dependents` list.
    stale_dependents: HashMap<JobId, usize>,
    /// Job id -> unfinished jobs depending on it. Such a job is never
    /// garbage collected, so dependents can always be re-evaluated after a
    /// restart and `inputs_from` outputs stay available.
    holders: HashMap<JobId, usize>,
    /// Dependency events not yet taken by the caller.
    events: Vec<DepEvent>,
    /// Jobs with a non-empty pending queue, oldest (lowest id) first.
    ready: BTreeSet<JobId>,
    next_job: JobId,
    next_lease: Lease,
    /// Pending-queue elements examined by `schedule` (cost probe for tests
    /// and metrics; never reset).
    queue_touches: u64,
    /// [`RETRY_WAIT`], shorter in tests.
    retry_wait: Duration,
    /// Service replicas waiting out their restart backoff: `Pending`, but
    /// not in their job's queue until the time passes.
    delayed: BTreeSet<(Instant, JobId, usize)>,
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
    if let Some(svc) = &spec.service {
        if spec.task_count() > MAX_REPLICAS as u64 {
            return Err(format!("at most {MAX_REPLICAS} replicas per service"));
        }
        if spec.timeout_secs.is_some() {
            return Err("a service has no timeout: its replicas run until stopped".into());
        }
        if !spec.collect.is_empty() {
            return Err("a service cannot collect outputs (--collect)".into());
        }
        if let Some(h) = &svc.health {
            let text = match &h.probe {
                Probe::Http { path } => {
                    if !path.starts_with('/')
                        || path.chars().any(|c| c.is_whitespace() || c.is_control())
                    {
                        return Err(format!("invalid health check path {path:?}"));
                    }
                    path.as_str()
                }
                Probe::Exec { command } => {
                    if command.trim().is_empty() {
                        return Err("the health check command is empty".into());
                    }
                    command.as_str()
                }
                Probe::Tcp => "",
            };
            if text.len() > MAX_PROBE_LEN {
                return Err(format!("health check longer than {MAX_PROBE_LEN} bytes"));
            }
            if !svc.port && !matches!(h.probe, Probe::Exec { .. }) {
                return Err("an http or tcp health check needs --port".into());
            }
            if h.interval_secs == 0 || h.timeout_secs == 0 || h.failure_threshold == 0 {
                return Err(
                    "health check interval, timeout and threshold must be at least 1".into(),
                );
            }
        }
    }
    match (spec.isolation, &spec.broker) {
        (Isolation::Native, Some(_)) => {
            return Err("broker grants (--broker-*) need --isolation broker".into());
        }
        (Isolation::Native, None) => {}
        (Isolation::Broker, None) => {
            return Err(
                "--isolation broker needs --broker-policy (from `broker capabilities`)".into(),
            );
        }
        (Isolation::Broker, Some(g)) => {
            g.validate()?;
            if spec.cwd.is_some() {
                return Err("broker tasks run in their own workspace; --cwd cannot be used".into());
            }
            if spec.service.is_some() {
                // Replicas restart, take ports and are health-checked from
                // the worker: none of that is defined for `broker exec`
                // yet. Refused rather than run in a weaker tier.
                return Err("services cannot run under --isolation broker yet".into());
            }
            if spec.gpus > 0 {
                return Err(
                    "the broker does not isolate GPUs: a broker job cannot reserve them (--gpus)"
                        .into(),
                );
            }
            // What Sandbox's broker would refuse on every attempt.
            crate::isolation::check_request_bounds(&spec.command, &spec.env)?;
        }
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
        && (spec.service.is_none() || n.has_feature(features::SERVICES))
        && isolation_served(n, spec)
}

/// The worker runs the job's isolation tier (1.3): any worker runs
/// `native`; `broker` needs a broker serving the job's policy digest, and
/// a workspace (the `artifacts` feature). Never a weaker tier.
fn isolation_served(n: &NodeInfo, spec: &JobSpec) -> bool {
    match spec.isolation {
        Isolation::Native => true,
        Isolation::Broker => {
            n.has_feature(features::ARTIFACTS)
                && spec
                    .broker
                    .as_ref()
                    .zip(n.broker.as_ref())
                    .is_some_and(|(g, b)| b.serves(g))
        }
    }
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
    if spec.service.is_some() && !workers.iter().any(|n| n.has_feature(features::SERVICES)) {
        reasons.push(NEEDS_SERVICES.into());
    }
    if !spec.isolation.is_native() && !workers.iter().any(|n| isolation_served(n, spec)) {
        let digest = spec
            .broker
            .as_ref()
            .map(|g| g.policy_digest.as_str())
            .unwrap_or("?");
        reasons.push(format!(
            "needs {} isolation with broker policy {digest}: no connected worker offers it \
             (start one with `cmesh worker --broker <path>`; `cmesh status` shows each worker's policy)",
            spec.isolation.as_str()
        ));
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
        if spec.service.is_some() {
            want.push("service support".into());
        }
        if spec.gpus > 0 {
            want.push(gpu_want(spec));
        }
        if !spec.isolation.is_native() {
            want.push(format!("{} isolation", spec.isolation.as_str()));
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
            dependents: HashMap::new(),
            stale_dependents: HashMap::new(),
            holders: HashMap::new(),
            events: Vec::new(),
            ready: BTreeSet::new(),
            next_job: next_job.max(1),
            next_lease: next_lease.max(1),
            queue_touches: 0,
            retry_wait: RETRY_WAIT,
            delayed: BTreeSet::new(),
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
                host: None,
            },
        );
    }

    /// Records the address service clients reach worker `id` at (an IP
    /// address, as the coordinator sees its connection).
    pub fn set_worker_host(&mut self, id: WorkerId, ip: std::net::IpAddr) {
        if let Some(w) = self.workers.get_mut(&id) {
            w.host = Some(match ip {
                std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                    Some(v4) => v4.to_string(),
                    None => format!("[{v6}]"),
                },
                v4 => v4.to_string(),
            });
        }
    }

    /// Applies a worker's report on a replica's health. Like a result, it
    /// counts only from the worker holding that replica under `lease`.
    /// Returns true if anything changed.
    pub fn set_replica_status(
        &mut self,
        from: WorkerId,
        job: JobId,
        slot: usize,
        lease: Lease,
        state: ReplicaState,
        port: Option<u16>,
    ) -> bool {
        let Some(w) = self.workers.get(&from) else {
            return false;
        };
        let Some(j) = self.jobs.get_mut(&job) else {
            return false;
        };
        if j.spec.service.is_none() {
            return false;
        }
        let Some(t) = j.tasks.get_mut(slot) else {
            return false;
        };
        if t.worker != Some(from) || t.lease != lease || t.status != TaskStatus::Running {
            return false;
        }
        let endpoint = match (port, &w.host) {
            (Some(p), Some(h)) => Some(format!("{h}:{p}")),
            _ => t.endpoint.clone(),
        };
        let changed = t.replica != Some(state) || t.endpoint != endpoint;
        t.replica = Some(state);
        t.endpoint = endpoint;
        changed
    }

    /// When the next delayed replica restart is due, if any. The caller
    /// should run [`Self::schedule`] then.
    pub fn next_restart_due(&self) -> Option<Instant> {
        self.delayed.first().map(|&(at, _, _)| at)
    }

    /// Undoes the dispatch of a service replica under `lease` on `worker`
    /// whose `Assign` was never sent (CM13-04): the worker never started it,
    /// so no counter changes.
    ///
    /// - If the job was cancelled meanwhile, the slot is released, as the
    ///   worker's abort report would have done.
    /// - Otherwise, if `retry` (its start record could not be committed),
    ///   the replica goes back to pending behind [`UNSTARTED_RETRY`].
    ///
    /// Anything else, including a lease that is no longer current, is
    /// [`Unstarted::Stale`] and changes nothing.
    pub fn unstarted(
        &mut self,
        worker: WorkerId,
        job: JobId,
        slot: usize,
        lease: Lease,
        retry: bool,
    ) -> Unstarted {
        let key = (job, slot);
        let Some(w) = self.workers.get_mut(&worker) else {
            return Unstarted::Stale;
        };
        if !w.inflight.get(&key).is_some_and(|f| f.lease == lease) {
            return Unstarted::Stale;
        }
        let Some(j) = self.jobs.get_mut(&job) else {
            return Unstarted::Stale;
        };
        if j.spec.service.is_none() {
            return Unstarted::Stale;
        }
        let Some(t) = j.tasks.get(slot) else {
            return Unstarted::Stale;
        };
        if t.worker != Some(worker) || t.lease != lease {
            return Unstarted::Stale;
        }
        let outcome = match t.status {
            TaskStatus::Cancelled => {
                w.release(key);
                j.unhold(slot);
                Unstarted::Released {
                    finished: j.mark_finished_if_done(),
                }
            }
            TaskStatus::Running if retry => {
                w.release(key);
                j.unhold(slot);
                let t = &mut j.tasks[slot];
                t.replica = None;
                t.endpoint = None;
                j.set_status(slot, TaskStatus::Pending);
                self.delayed
                    .insert((Instant::now() + UNSTARTED_RETRY, job, slot));
                Unstarted::Retry
            }
            _ => Unstarted::Stale,
        };
        if outcome == (Unstarted::Released { finished: true }) {
            self.settle(job);
        }
        outcome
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
        let mut finished = Vec::new();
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
                // A replica whose start was never sent did not run: it is
                // started again elsewhere without counting a restart.
                if !f.unsent {
                    job.tasks[slot].losses += 1;
                }
                job.tasks[slot].replica = None;
                job.tasks[slot].endpoint = None;
                // A service keeps its replicas whatever happens to workers.
                if job.tasks[slot].losses >= MAX_LOSSES && job.spec.service.is_none() {
                    job.set_status(slot, TaskStatus::Failed);
                    job.failed_on.remove(&slot);
                } else if job.cancelled {
                    job.set_status(slot, TaskStatus::Cancelled);
                } else {
                    job.set_status(slot, TaskStatus::Pending);
                    job.enqueue(slot, true);
                    self.ready.insert(job_id);
                    requeued += 1;
                }
            }
            if job.mark_finished_if_done() {
                finished.push(job_id);
            }
        }
        for id in finished {
            self.settle(id);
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
        self.validate_dependencies(spec)?;
        let id = self.next_job;
        self.next_job += 1;
        Ok((id, n))
    }

    pub fn submit(&mut self, mut spec: JobSpec) -> Result<(JobId, usize), String> {
        let indices = validate_new(&spec)?;
        self.validate_dependencies(&spec)?;
        spec.normalize_dependencies();
        let id = self.next_job;
        self.next_job += 1;
        let n = indices.len();
        let tasks = indices.into_iter().map(Task::new).collect();
        self.jobs
            .insert(id, Job::new(id, spec, tasks, now_unix_ms()));
        self.wire_dependencies(id);
        Ok((id, n))
    }

    /// Dependency checks for a new submission: at most
    /// [`MAX_DEPENDENCIES`], every dependency is an existing job (so it is
    /// older than the new one, which rules out self-dependencies and
    /// cycles), none has already finished without succeeding, and every
    /// `inputs_from` job collects outputs.
    pub fn validate_dependencies(&self, spec: &JobSpec) -> Result<(), String> {
        let raw = spec.after.len() + spec.inputs_from.len();
        if raw > MAX_DEPENDENCY_ENTRIES {
            return Err(format!(
                "too many dependency entries: {raw} (at most {MAX_DEPENDENCY_ENTRIES} \
                 --after/--inputs-from entries, {MAX_DEPENDENCIES} distinct jobs)"
            ));
        }
        let deps = spec.dependencies();
        if deps.len() > MAX_DEPENDENCIES {
            return Err(format!(
                "too many dependencies: {} (limit is {MAX_DEPENDENCIES})",
                deps.len()
            ));
        }
        for &d in &deps {
            if d >= self.next_job {
                return Err(format!(
                    "job {d} does not exist yet: a job can only depend on jobs submitted before it"
                ));
            }
            let Some(dj) = self.jobs.get(&d) else {
                return Err(format!(
                    "no job {d} (unknown, or already deleted by retention)"
                ));
            };
            if dj.is_finished() && !dj.all_succeeded() {
                return Err(format!(
                    "job {d} already finished without succeeding ({} failed, {} cancelled of {} \
                     tasks); a job depending on it would never run",
                    dj.count(TaskStatus::Failed),
                    dj.count(TaskStatus::Cancelled),
                    dj.tasks.len()
                ));
            }
        }
        for d in &spec.inputs_from {
            if self
                .jobs
                .get(d)
                .is_some_and(|dj| dj.spec.collect.is_empty())
            {
                return Err(format!(
                    "inputs from job {d}: it collects no outputs (submit it with --collect)"
                ));
            }
        }
        Ok(())
    }

    /// Hooks a newly inserted job into the dependency graph: an unfinished
    /// job holds its dependencies against GC, waits for the unfinished
    /// ones, and is cancelled at once if one is missing, not older than it,
    /// or finished without succeeding. Otherwise it is released (made
    /// schedulable, or asked for its `inputs_from` manifest).
    fn wire_dependencies(&mut self, id: JobId) {
        let Some(job) = self.jobs.get(&id) else {
            return;
        };
        if job.is_finished() {
            return;
        }
        let deps = job.spec.dependencies();
        if deps.is_empty() {
            if job.has_queued() && job.runnable() {
                self.ready.insert(id);
            }
            return;
        }
        let mut waiting = BTreeSet::new();
        let mut problem = None;
        for &d in &deps {
            if d >= id {
                problem = Some(format!("dependency job {d} is not older than this job"));
                break;
            }
            match self.jobs.get(&d) {
                None => {
                    problem = Some(format!("dependency job {d} no longer exists"));
                    break;
                }
                Some(dj) if dj.is_finished() => {
                    if !dj.all_succeeded() {
                        problem = Some(unsuccessful_reason(dj));
                        break;
                    }
                }
                Some(_) => {
                    waiting.insert(d);
                }
            }
        }
        if let Some(reason) = problem {
            self.cancel_for_dependency(id, reason);
            self.settle(id);
            return;
        }
        for &d in &deps {
            *self.holders.entry(d).or_default() += 1;
        }
        for &d in &waiting {
            self.dependents.entry(d).or_default().push(id);
        }
        let job = self.jobs.get_mut(&id).expect("job exists");
        job.holds_deps = true;
        let done = waiting.is_empty();
        job.waiting_on = waiting;
        if done {
            self.release(id);
        }
    }

    /// Every dependency of `id` succeeded: make it schedulable, or ask for
    /// its `inputs_from` manifest first.
    fn release(&mut self, id: JobId) {
        let Some(job) = self.jobs.get_mut(&id) else {
            return;
        };
        if job.inputs().is_none() && !job.spec.inputs_from.is_empty() {
            job.needs_inputs = true;
            self.events.push(DepEvent::NeedsInputs(id));
            return;
        }
        if job.has_queued() && job.runnable() {
            self.ready.insert(id);
        }
        self.events.push(DepEvent::Released(id));
    }

    /// Cancels a job that has not run (it is waiting) because of its
    /// dependencies. The caller must [`Self::settle`] it.
    fn cancel_for_dependency(&mut self, id: JobId, reason: String) {
        let Some(job) = self.jobs.get_mut(&id) else {
            return;
        };
        job.cancel_reason = Some(reason.clone());
        job.needs_inputs = false;
        self.stop_waiting(id);
        let aborts = self.cancel_inner(id);
        debug_assert!(
            aborts.is_some_and(|(a, _)| a.is_empty()),
            "a waiting job has nothing running"
        );
        self.events.push(DepEvent::Cancelled { job: id, reason });
    }

    /// Bookkeeping once job `first` has finished: it stops holding its own
    /// dependencies, and every job waiting for it is released (when it was
    /// the last dependency and every task succeeded) or cancelled, which
    /// cascades. Costs `O(dependencies + dependents)` of the jobs involved.
    fn settle(&mut self, first: JobId) {
        let mut work = vec![first];
        while let Some(id) = work.pop() {
            let Some(job) = self.jobs.get_mut(&id) else {
                continue;
            };
            job.needs_inputs = false;
            let deps = std::mem::take(&mut job.holds_deps).then(|| job.spec.dependencies());
            // A job cancelled while waiting waits for nothing any more.
            self.stop_waiting(id);
            if let Some(deps) = deps {
                for d in deps {
                    if let Some(n) = self.holders.get_mut(&d) {
                        *n -= 1;
                        if *n == 0 {
                            self.holders.remove(&d);
                        }
                    }
                }
            }
            self.stale_dependents.remove(&id);
            let Some(waiters) = self.dependents.remove(&id) else {
                continue;
            };
            let job = &self.jobs[&id];
            let failure = (!job.all_succeeded()).then(|| unsuccessful_reason(job));
            for w in waiters {
                let Some(wj) = self.jobs.get_mut(&w) else {
                    continue;
                };
                if wj.is_finished() || !wj.waiting_on.remove(&id) {
                    continue;
                }
                match &failure {
                    None if wj.waiting_on.is_empty() => self.release(w),
                    None => {}
                    Some(reason) => {
                        self.cancel_for_dependency(w, reason.clone());
                        work.push(w);
                    }
                }
            }
        }
    }

    /// Job `id` no longer waits for anything (it finished before its
    /// dependencies did): its entries in their `dependents` lists become
    /// stale. A list is compacted once half of it is stale, so each entry
    /// is dropped in amortized O(1) and the index never holds more than
    /// twice the live waiters.
    fn stop_waiting(&mut self, id: JobId) {
        let Some(job) = self.jobs.get_mut(&id) else {
            return;
        };
        let waited = std::mem::take(&mut job.waiting_on);
        for d in waited {
            let Some(list) = self.dependents.get_mut(&d) else {
                continue;
            };
            let stale = self.stale_dependents.entry(d).or_default();
            *stale += 1;
            if *stale * 2 >= list.len() {
                let jobs = &self.jobs;
                list.retain(|w| jobs.get(w).is_some_and(|wj| wj.waiting_on.contains(&d)));
                if list.is_empty() {
                    self.dependents.remove(&d);
                    self.stale_dependents.remove(&d);
                } else {
                    *stale = 0;
                }
            }
        }
    }

    /// Dependency events since the last call, in the order they happened.
    pub fn take_events(&mut self) -> Vec<DepEvent> {
        std::mem::take(&mut self.events)
    }

    /// What job `id` stages from its dependencies, if it is waiting for its
    /// `inputs_from` manifest. `Err` if a dependency is gone (cannot happen
    /// while dependencies are retained, but a caller must not assume it).
    pub fn inputs_plan(&self, id: JobId) -> Option<Result<InputsPlan, String>> {
        let job = self.jobs.get(&id)?;
        if !job.needs_inputs {
            return None;
        }
        let mut from = job.spec.inputs_from.clone();
        from.sort_unstable();
        from.dedup();
        let mut deps = Vec::with_capacity(from.len());
        for d in from {
            let Some(dj) = self.jobs.get(&d) else {
                return Some(Err(format!("dependency job {d} no longer exists")));
            };
            let outs = dj
                .tasks
                .iter()
                .map(|t| (t.index, t.last.as_ref().and_then(|r| r.outputs)))
                .collect();
            deps.push((d, outs));
        }
        Some(Ok(InputsPlan {
            job: id,
            base: job.spec.inputs,
            deps,
        }))
    }

    /// Supplies the `inputs_from` manifest of a job that
    /// [`DepEvent::NeedsInputs`] asked for: `Ok` makes it schedulable,
    /// `Err` cancels it with that reason (a [`DepEvent::Cancelled`]).
    /// Returns false (and changes nothing) if the job no longer waits for
    /// it (cancelled or deleted meanwhile).
    pub fn provide_inputs(&mut self, id: JobId, inputs: Result<Digest, String>) -> bool {
        let Some(job) = self.jobs.get_mut(&id) else {
            return false;
        };
        if !job.needs_inputs || job.is_finished() {
            return false;
        }
        match inputs {
            Ok(d) => {
                job.resolved_inputs = Some(d);
                job.needs_inputs = false;
                self.release(id);
            }
            Err(e) => {
                self.cancel_for_dependency(
                    id,
                    format!("cannot stage the outputs of its dependencies: {e}"),
                );
                self.settle(id);
            }
        }
        true
    }

    /// Cancels a job: pending tasks become `Cancelled` and leave the queue,
    /// running tasks become `Cancelled` too and are returned as aborts for
    /// the coordinator to send. Their resources stay reserved until their
    /// result arrives or their worker is removed. A cancelled job never
    /// requeues anything. Calling it again re-reports the aborts that are
    /// still outstanding. `None` if the job does not exist.
    ///
    /// Jobs depending on it are cancelled too (see [`Self::take_events`]).
    pub fn cancel(&mut self, id: JobId) -> Option<Vec<(WorkerId, Abort)>> {
        let (aborts, finished) = self.cancel_inner(id)?;
        if finished {
            self.settle(id);
        }
        Some(aborts)
    }

    /// [`Self::cancel`] without settling dependents; the bool is true if the
    /// job finished just now.
    fn cancel_inner(&mut self, id: JobId) -> Option<(Vec<(WorkerId, Abort)>, bool)> {
        let job = self.jobs.get_mut(&id)?;
        job.cancelled = true;
        let retries = std::mem::take(&mut job.retries);
        let retries = retries.into_values().flat_map(|r| r.queue);
        for slot in std::mem::take(&mut job.pending).into_iter().chain(retries) {
            job.set_status(slot, TaskStatus::Cancelled);
        }
        job.failed_on.clear();
        if job.spec.service.is_some() {
            // Replicas waiting out a restart backoff are pending but not
            // queued; their `delayed` entries are skipped once cancelled.
            for slot in 0..job.tasks.len() {
                if job.tasks[slot].status == TaskStatus::Pending {
                    job.set_status(slot, TaskStatus::Cancelled);
                }
            }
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
        let finished = job.mark_finished_if_done();
        Some((aborts, finished))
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
        if let Some(svc) = &job.spec.service {
            // A replica that exits, however it exits, is started again.
            if r.success {
                w.completed += 1;
            } else {
                w.failed += 1;
            }
            let t = &mut job.tasks[slot];
            // An attempt whose process never started is not a restart
            // (CM13-06); it still backs off like a quick exit, so a failure
            // that lasts does not spin.
            if r.started != Some(false) {
                t.attempts = t.attempts.saturating_add(1);
            }
            t.replica = None;
            t.endpoint = None;
            if r.duration_ms >= STABLE_RUN.as_millis() as u64 {
                t.crash_streak = 0;
            } else {
                t.crash_streak = t.crash_streak.saturating_add(1);
            }
            // 1 s after a stable run or a first quick exit, then doubling.
            let wait = restart_backoff(t.crash_streak.saturating_sub(1), svc.max_backoff_secs);
            t.last = Some(Box::new(r));
            job.set_status(slot, TaskStatus::Pending);
            self.delayed.insert((Instant::now() + wait, job.id, slot));
            return Completion::Accepted;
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
                let on = job.failed_on.entry(slot).or_default();
                if let Err(i) = on.binary_search(&from) {
                    on.insert(i, from);
                }
                job.enqueue(slot, false);
                self.ready.insert(r.job);
            }
        }
        if matches!(
            job.tasks[slot].status,
            TaskStatus::Succeeded | TaskStatus::Failed | TaskStatus::Cancelled
        ) {
            job.failed_on.remove(&slot);
        }
        job.tasks[slot].last = Some(Box::new(r));
        if job.mark_finished_if_done() {
            let id = job.id;
            self.settle(id);
        }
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
    /// A task that failed goes to a worker it has not failed on, as long as
    /// one is connected that could take it once the batch work there ends:
    /// a machine that lacks a tool fails tasks at once, so it is usually the
    /// least loaded one, and would otherwise use up every attempt. It does
    /// not wait for ever ([`RETRY_WAIT`]).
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
        let now = Instant::now();
        while let Some(&first) = self.delayed.first() {
            if first.0 > now {
                break;
            }
            self.delayed.pop_first();
            let (_, job_id, slot) = first;
            if let Some(job) = self.jobs.get_mut(&job_id) {
                if !job.cancelled && job.tasks[slot].status == TaskStatus::Pending {
                    job.enqueue(slot, false);
                    self.ready.insert(job_id);
                }
            }
        }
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
            let inputs = job.inputs();
            // Tasks that never failed first, then retries.
            let mut group: Option<Vec<WorkerId>> = None;
            loop {
                while free > 0 {
                    let failed_on = group.as_deref().unwrap_or(&[]);
                    let mut retries = group.as_ref().and_then(|g| job.retries.get_mut(g));
                    let front = match &retries {
                        None => job.pending.front(),
                        Some(r) => r.queue.front(),
                    };
                    let Some(&slot) = front else {
                        break;
                    };
                    let overdue = retries
                        .as_ref()
                        .is_some_and(|r| now.saturating_duration_since(r.since) >= self.retry_wait);
                    self.queue_touches += 1;
                    let Some(wid) = place(&self.workers, &job.spec, failed_on, overdue) else {
                        break;
                    };
                    match &mut retries {
                        None => job.pending.pop_front(),
                        Some(r) => {
                            r.since = now;
                            r.queue.pop_front()
                        }
                    };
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
                            service: job.spec.service.is_some(),
                            unsent: job.spec.service.is_some(),
                        },
                    );
                    free -= need as u64;
                    job.set_status(slot, TaskStatus::Running);
                    job.held += 1;
                    let task = &mut job.tasks[slot];
                    task.worker = Some(wid);
                    task.lease = lease;
                    task.replica = None;
                    task.endpoint = None;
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
                            inputs,
                            collect: spec.collect.clone(),
                            max_output_bytes: spec.max_output_bytes,
                            gpus,
                            service: spec.service.clone(),
                            isolation: spec.isolation,
                            broker: spec.broker.clone(),
                        },
                    });
                }
                // Next group of retries.
                let after = match &group {
                    None => Bound::Unbounded,
                    Some(g) => Bound::Excluded(g.clone()),
                };
                if let Some(g) = &group {
                    if job.retries.get(g).is_some_and(|r| r.queue.is_empty()) {
                        job.retries.remove(g);
                    }
                }
                let next = job.retries.range((after, Bound::Unbounded)).next();
                group = next.map(|(g, _)| g.clone());
                if group.is_none() || free == 0 {
                    break;
                }
            }
            if !job.has_queued() {
                self.ready.remove(&job_id);
            }
        }
        out
    }

    /// Drops finished jobs: every finished job whose finish is older than
    /// `max_age`, then the oldest remaining finished jobs beyond
    /// `max_finished_jobs`. Jobs still holding worker resources (a cancelled
    /// task whose result has not arrived) are kept until released, and so
    /// are jobs an unfinished job depends on (`after` / `inputs_from`),
    /// until that job finishes. Returns the removed ids, oldest first.
    ///
    /// Ages use the wall-clock `finished_unix_ms`, so they survive a
    /// restart (see [`Self::set_finished_unix_ms`]).
    pub fn gc(&mut self, max_finished_jobs: usize, max_age: Duration) -> Vec<JobId> {
        let now = now_unix_ms();
        let max_age_ms = u64::try_from(max_age.as_millis()).unwrap_or(u64::MAX);
        let mut done: Vec<(u64, JobId)> = self
            .jobs
            .values()
            .filter(|j| {
                j.is_finished() && !j.holds_resources() && !self.holders.contains_key(&j.id)
            })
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
            self.dependents.remove(id);
            self.stale_dependents.remove(id);
        }
        removed
    }

    /// Re-creates a job from storage. `tasks` lists only tasks that left the
    /// initial state; every other task starts `Pending` with its index from
    /// `spec`. Restored `Running` tasks become `Pending` (their worker is
    /// gone). For a batch task this does not count as a loss; a service
    /// replica counts it, so the service's `restarts` include it. In a
    /// cancelled job every
    /// unfinished task becomes `Cancelled`. Bumps the next job id and next
    /// lease past anything restored. A job that is already finished gets
    /// "now" as its finish time; use [`Self::set_finished_unix_ms`] to
    /// restore the original.
    ///
    /// Dependencies are re-evaluated against the jobs already restored (so
    /// restore in id order): an unfinished job waits for unfinished
    /// dependencies, is released if all succeeded, and is cancelled if one
    /// is missing or did not succeed (a [`DepEvent::Cancelled`] the caller
    /// must persist: the dependency's finish may have been committed
    /// without the cancel that should have followed it).
    pub fn restore_job(
        &mut self,
        id: JobId,
        spec: JobSpec,
        created_unix_ms: u64,
        cancelled: bool,
        tasks: Vec<RestoredTask>,
    ) -> Result<(), String> {
        self.restore_job_with_reason(id, spec, created_unix_ms, cancelled, None, tasks)
    }

    /// [`Self::restore_job`] with the stored `cancel_reason` of a job the
    /// scheduler cancelled on its own (persisted with the cancel since 1.2).
    /// A cancelled job without one (a row written before reasons were
    /// stored) falls back to a reason re-derived from a retained dependency
    /// that did not succeed, if there is one.
    pub fn restore_job_with_reason(
        &mut self,
        id: JobId,
        spec: JobSpec,
        created_unix_ms: u64,
        cancelled: bool,
        cancel_reason: Option<String>,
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
            if rt.status == TaskStatus::Running && !cancelled && spec.service.is_some() {
                // The replica is started again: a restart, like a lost worker.
                t.losses = t.losses.saturating_add(1);
            }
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
        if cancelled {
            // The stored reason; re-deriving it from a retained dependency
            // that did not succeed is only a fallback (see
            // docs/failure-semantics.md).
            job.cancel_reason = cancel_reason.or_else(|| {
                job.spec
                    .dependencies()
                    .iter()
                    .filter_map(|d| self.jobs.get(d))
                    .find(|dj| dj.is_finished() && !dj.all_succeeded())
                    .map(unsuccessful_reason)
            });
        }
        self.jobs.insert(id, job);
        self.next_job = self.next_job.max(id.saturating_add(1));
        self.next_lease = self.next_lease.max(max_lease.saturating_add(1));
        self.wire_dependencies(id);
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

    /// Whether `worker` holds any task whose time is limited while it fetches
    /// its inputs: by `--timeout`, or by the start period of a service with a
    /// health check that is not ready yet.
    pub fn runs_time_limited(&self, worker: WorkerId) -> bool {
        let limited = |&(job, slot): &(JobId, usize)| {
            let Some(j) = self.jobs.get(&job) else {
                return false;
            };
            let checked = j.spec.service.as_ref().is_some_and(|s| s.health.is_some());
            let ready = (j.tasks.get(slot)).is_some_and(|t| t.replica == Some(ReplicaState::Ready));
            j.spec.timeout_secs.is_some() || (checked && !ready)
        };
        self.workers
            .get(&worker)
            .is_some_and(|w| w.inflight.keys().any(limited))
    }

    /// Records that a held service replica's `Assign` was sent to its
    /// worker (after its start record committed). From now on losing the
    /// worker counts as a restart. No effect on any other lease.
    pub fn mark_sent(&mut self, worker: WorkerId, lease: Lease) {
        if let Some(w) = self.workers.get_mut(&worker) {
            if let Some(f) = w.inflight.values_mut().find(|f| f.lease == lease) {
                f.unsent = false;
            }
        }
    }

    /// The worker currently holding `lease` (running or cancelled-but-alive),
    /// if any.
    pub fn lease_holder(&self, lease: Lease) -> Option<WorkerId> {
        self.workers
            .values()
            .find(|w| w.inflight.values().any(|f| f.lease == lease))
            .map(|w| w.id)
    }

    /// Have some retries waited so long for another worker that
    /// [`Self::schedule`] may now send one back to a worker it failed on?
    /// Nothing else may trigger that, so the coordinator asks regularly.
    pub fn retry_overdue(&self) -> bool {
        self.ready
            .iter()
            .filter_map(|id| self.jobs.get(id))
            .flat_map(|j| j.retries.values())
            .any(|r| r.since.elapsed() >= self.retry_wait)
    }

    /// Jobs that were cancelled because `id` was, directly or through other
    /// jobs, oldest first. None if `id` succeeded: whatever cancelled them
    /// was something else, which may not be saved.
    pub fn cancelled_dependents(&self, id: JobId) -> Vec<&Job> {
        if self.jobs.get(&id).is_none_or(Job::all_succeeded) {
            return Vec::new();
        }
        let mut young: Vec<&Job> = self
            .jobs
            .values()
            .filter(|j| j.id > id && j.cancelled && j.cancel_reason.is_some())
            .collect();
        young.sort_unstable_by_key(|j| j.id);
        let mut gone = HashSet::from([id]);
        // A job only depends on older ones, so one pass finds them all.
        young.retain(|j| {
            j.spec.dependencies().iter().any(|d| gone.contains(d)) && gone.insert(j.id)
        });
        young
    }

    /// Unfinished jobs that no connected worker could ever run.
    pub fn unschedulable_jobs(&self) -> Vec<JobId> {
        if self.workers.is_empty() {
            return Vec::new();
        }
        self.jobs
            .values()
            .filter(|j| !j.is_finished() && !j.is_waiting())
            .filter(|j| !self.workers.values().any(|w| w.eligible(&j.spec)))
            .map(|j| j.id)
            .collect()
    }

    /// Why job `id` cannot make progress right now (see [`blocked_reasons`]).
    /// Empty for finished or unknown jobs, for jobs some connected worker
    /// can run, and for jobs with nothing queued. A job waiting for its
    /// dependencies reports only those (`waiting for job 12 (3/10 tasks
    /// done)`), never worker eligibility.
    pub fn job_blocked_reasons(&self, id: JobId) -> Vec<String> {
        let Some(job) = self.jobs.get(&id) else {
            return Vec::new();
        };
        if job.is_finished() {
            return Vec::new();
        }
        if !job.waiting_on.is_empty() {
            return job
                .waiting_on
                .iter()
                .map(|d| match self.jobs.get(d) {
                    Some(dj) => format!(
                        "waiting for job {d} ({}/{} tasks done)",
                        dj.count(TaskStatus::Succeeded),
                        dj.tasks.len()
                    ),
                    None => format!("waiting for job {d}"),
                })
                .collect();
        }
        if job.needs_inputs {
            let mut from = job.spec.inputs_from.clone();
            from.sort_unstable();
            from.dedup();
            let from: Vec<String> = from.iter().map(|d| d.to_string()).collect();
            return vec![format!(
                "preparing the outputs of job {} as inputs",
                from.join(", ")
            )];
        }
        if !job.has_queued() {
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
                replica: t.replica.filter(|_| t.status == TaskStatus::Running),
                endpoint: t
                    .endpoint
                    .clone()
                    .filter(|_| t.status == TaskStatus::Running),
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

    pub(super) fn node(name: &str, slots: u32, mem_mb: u64, tags: &[&str]) -> NodeInfo {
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
            cpu_model: None,
            broker: None,
        }
    }

    /// A 1.2 worker with one GPU per entry of `vram` (index = position).
    pub(super) fn gpu_node(name: &str, slots: u32, vram: &[u64]) -> NodeInfo {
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
                ..Default::default()
            })
            .collect();
        n
    }

    pub(super) fn job(n: i64) -> JobSpec {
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
            after: vec![],
            inputs_from: vec![],
            service: None,
            isolation: Default::default(),
            broker: None,
        }
    }

    pub(super) fn result(a: &Assignment, success: bool) -> TaskResult {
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
            started: None,
            usage: None,
        }
    }

    pub(super) fn accept(s: &mut Scheduler, a: &Assignment, success: bool) {
        assert_eq!(
            s.complete(a.worker, result(a, success)),
            Completion::Accepted
        );
    }

    pub(super) fn service(n: i64) -> JobSpec {
        JobSpec {
            service: Some(crate::protocol::ServiceSpec {
                port: true,
                health: None,
                max_backoff_secs: 300,
            }),
            max_attempts: 1,
            ..job(n)
        }
    }

    pub(super) fn service_node(name: &str, slots: u32) -> NodeInfo {
        let mut n = node(name, slots, 1024, &[]);
        n.features.push(features::SERVICES.into());
        n
    }

    #[test]
    fn service_replicas_restart_with_backoff_and_stop_when_cancelled() {
        let mut s = Scheduler::new();
        s.add_worker(1, service_node("a", 4));
        let (id, n) = s.submit(service(2)).unwrap();
        assert_eq!(n, 2);
        let a = s.schedule();
        assert_eq!(a.len(), 2);
        assert!(a.iter().all(|x| x.task.service.is_some()));
        // A replica that exits, even successfully, is not finished: it waits
        // out its backoff, then runs again with a new lease.
        accept(&mut s, &a[0], true);
        check_invariants(&s);
        let v = s.job(id).unwrap().view();
        assert!(!v.finished && v.service);
        assert_eq!((v.pending, v.running, v.restarts), (1, 1, 1));
        assert!(s.schedule().is_empty(), "restarted before its backoff");
        let due = s.next_restart_due().unwrap();
        assert!(due > Instant::now() && due <= Instant::now() + Duration::from_secs(1));
        // Let the backoff pass.
        let entry = s.delayed.pop_first().unwrap();
        s.delayed.insert((Instant::now(), entry.1, entry.2));
        let again = s.schedule();
        assert_eq!(again.len(), 1);
        assert!(again[0].task.lease > a[0].task.lease);
        check_invariants(&s);
        // A second quick exit doubles the wait.
        accept(&mut s, &again[0], false);
        let due = s.next_restart_due().unwrap();
        assert!(due > Instant::now() + Duration::from_millis(1500));
        // Stopping cancels the waiting replica and kills the running one.
        let aborts = s.cancel(id).unwrap();
        assert_eq!(aborts.len(), 1);
        check_invariants(&s);
        s.complete(a[1].worker, result(&a[1], false));
        assert!(s.job(id).unwrap().is_finished());
        assert!(s.schedule().is_empty());
        check_invariants(&s);
    }

    /// CM13-06: a replica attempt whose process never started is retried
    /// with the same backoff as a quick exit but counts no restart. An
    /// unknown `started` (older workers) counts, as before.
    #[test]
    fn service_attempts_that_never_started_are_not_restarts() {
        let mut s = Scheduler::new();
        s.add_worker(1, service_node("a", 4));
        let (id, _) = s.submit(service(1)).unwrap();
        let mut a = s.schedule().pop().unwrap();
        let mut last_due = Instant::now();
        for i in 0..3 {
            let r = result(&a, false).not_started();
            assert!(s.complete(a.worker, r).is_accepted());
            check_invariants(&s);
            let v = s.job(id).unwrap().view();
            assert_eq!((v.pending, v.running, v.restarts), (1, 0, 0), "try {i}");
            assert_eq!(s.job(id).unwrap().tasks[0].attempts, 0);
            // Backs off like a quick exit, doubling.
            let due = s.next_restart_due().unwrap();
            assert!(due > last_due, "no backoff on try {i}");
            last_due = due;
            assert!(s.schedule().is_empty(), "retried before its backoff");
            let entry = s.delayed.pop_first().unwrap();
            s.delayed.insert((Instant::now(), entry.1, entry.2));
            let again = s.schedule().pop().unwrap();
            assert!(again.task.lease > a.task.lease, "a new lease");
            assert_eq!(again.task.attempt, a.task.attempt, "the same attempt again");
            a = again;
        }
        // A run that started and exited counts, and so does an unknown one.
        let mut r = result(&a, false);
        r.started = Some(true);
        assert!(s.complete(a.worker, r).is_accepted());
        assert_eq!(s.job(id).unwrap().view().restarts, 1);
        let entry = s.delayed.pop_first().unwrap();
        s.delayed.insert((Instant::now(), entry.1, entry.2));
        let a = s.schedule().pop().unwrap();
        assert!(s.complete(a.worker, result(&a, false)).is_accepted());
        assert_eq!(s.job(id).unwrap().view().restarts, 2);
        // Batch tasks are unchanged: a failed start is a failed attempt.
        let mut s = Scheduler::new();
        s.add_worker(1, service_node("a", 4));
        let (id, _) = s.submit(job(1)).unwrap();
        let a = s.schedule().pop().unwrap();
        assert!(s
            .complete(a.worker, result(&a, false).not_started())
            .is_accepted());
        assert_eq!(s.job(id).unwrap().tasks[0].attempts, 1);
    }

    #[test]
    fn restart_backoff_doubles_up_to_the_cap() {
        assert_eq!(restart_backoff(0, 300), Duration::from_secs(1));
        assert_eq!(restart_backoff(3, 300), Duration::from_secs(8));
        assert_eq!(restart_backoff(30, 300), Duration::from_secs(300));
        assert_eq!(restart_backoff(5, 0), Duration::from_secs(1));
    }

    #[test]
    fn replicas_survive_any_number_of_worker_losses() {
        let mut s = Scheduler::new();
        let (id, _) = s.submit(service(1)).unwrap();
        for i in 0..(MAX_LOSSES + 2) as u64 {
            s.add_worker(i, service_node("w", 1));
            assert_eq!(s.schedule().len(), 1);
            assert_eq!(s.remove_worker(i), 1, "loss {i} requeues the replica");
        }
        assert_eq!(s.job(id).unwrap().view().pending, 1);
        check_invariants(&s);
    }

    /// D-1 (Chronos rc.3 campaign): `restarts` counts every restart of a
    /// replica, including after a lost worker and after a coordinator
    /// restart, not only after the replica's own exits.
    #[test]
    fn unstarted_dispatches_free_their_slot_and_count_nothing() {
        // The job is cancelled while the start record commits. Like any
        // cancelled-but-alive task, the job is finished at once; the
        // worker's slot is freed when the dispatch is undone.
        let mut s = Scheduler::new();
        let (id, _) = s.submit(service(1)).unwrap();
        s.add_worker(1, service_node("a", 1));
        let a = s.schedule().pop().unwrap();
        let (slot, lease) = (a.task.slot, a.task.lease);
        let aborts = s.cancel(id).unwrap();
        assert_eq!(aborts.len(), 1, "the worker is told, and ignores it");
        assert!(s.job(id).unwrap().is_finished());
        assert_eq!(s.worker(1).unwrap().inflight.len(), 1);
        assert_eq!(
            s.unstarted(1, id, slot, lease, false),
            Unstarted::Released { finished: false }
        );
        assert_eq!(s.worker(1).unwrap().inflight.len(), 0);
        assert_eq!(s.unstarted(1, id, slot, lease, false), Unstarted::Stale);

        // The start record could not be committed: back to pending, retried
        // later, and no restart is counted.
        let mut s = Scheduler::new();
        let (id, _) = s.submit(service(1)).unwrap();
        s.add_worker(1, service_node("a", 1));
        let a = s.schedule().pop().unwrap();
        // Committed, still current: nothing to undo.
        assert_eq!(s.unstarted(1, id, 0, a.task.lease, false), Unstarted::Stale);
        assert_eq!(s.unstarted(1, id, 0, a.task.lease, true), Unstarted::Retry);
        let j = s.job(id).unwrap();
        assert_eq!(j.tasks[0].status, TaskStatus::Pending);
        assert_eq!(j.view().restarts, 0);
        assert!(s.schedule().is_empty(), "retried only after the delay");
        assert!(s.next_restart_due().is_some());
        let entry = s.delayed.pop_first().unwrap();
        s.delayed.insert((Instant::now(), entry.1, entry.2));
        let again = s.schedule().pop().unwrap();
        assert!(again.task.lease > a.task.lease, "a new lease");
        // The old lease is fenced.
        assert_eq!(s.unstarted(1, id, 0, a.task.lease, true), Unstarted::Stale);

        // A lost worker already requeued the slot: the old lease is stale.
        assert_eq!(s.remove_worker(1), 1);
        assert_eq!(
            s.unstarted(1, id, 0, again.task.lease, true),
            Unstarted::Stale
        );

        // Never for batch tasks.
        let mut s = Scheduler::new();
        let (id, _) = s.submit(job(1)).unwrap();
        s.add_worker(1, service_node("a", 1));
        let a = s.schedule().pop().unwrap();
        assert_eq!(
            s.unstarted(1, id, a.task.slot, a.task.lease, true),
            Unstarted::Stale
        );
    }

    #[test]
    fn service_restarts_count_lost_workers_and_coordinator_restarts() {
        let mut s = Scheduler::new();
        let (id, _) = s.submit(service(1)).unwrap();
        s.add_worker(1, service_node("a", 1));
        s.add_worker(2, service_node("b", 1));
        let a = s.schedule().pop().unwrap();
        assert_eq!(s.job(id).unwrap().view().restarts, 0);
        // CM13-05: a worker lost before the replica's start was sent to it
        // ran nothing, so the replica moves on without counting a restart.
        assert_eq!(s.remove_worker(a.worker), 1);
        assert_eq!(s.job(id).unwrap().view().restarts, 0, "never sent");
        let b = s.schedule().pop().unwrap();
        assert_ne!(b.worker, a.worker);
        // Sent: losing the worker now counts.
        s.mark_sent(b.worker, b.task.lease);
        assert_eq!(s.remove_worker(b.worker), 1);
        assert_eq!(s.job(id).unwrap().view().restarts, 1, "lost worker");
        // mark_sent ignores other and stale leases.
        s.mark_sent(b.worker, b.task.lease);
        s.mark_sent(a.worker, 999);

        // A replica running when the coordinator stopped is started again.
        let mut s = Scheduler::new();
        let running = RestoredTask {
            slot: 0,
            status: TaskStatus::Running,
            attempts: 2,
            losses: 1,
            last: None,
        };
        s.restore_job(5, service(1), now_unix_ms(), false, vec![running.clone()])
            .unwrap();
        let j = s.job(5).unwrap();
        assert_eq!((j.tasks[0].attempts, j.tasks[0].losses), (2, 2));
        assert_eq!(
            j.view().restarts,
            4,
            "2 exits + 1 lost worker + 1 coordinator restart"
        );

        // A batch task restored from Running still does not count a loss.
        s.restore_job(6, job(1), now_unix_ms(), false, vec![running])
            .unwrap();
        assert_eq!(s.job(6).unwrap().tasks[0].losses, 1);
        check_invariants(&s);
    }

    #[test]
    fn services_need_service_workers() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("old", 4, 1024, &[]));
        let (id, _) = s.submit(service(1)).unwrap();
        assert!(s.schedule().is_empty(), "a 1.2 worker cannot run a replica");
        assert!(!s.job_blocked_reasons(id).is_empty());
        s.add_worker(2, service_node("new", 4));
        assert_eq!(s.schedule()[0].worker, 2);
    }

    #[test]
    fn replica_status_is_lease_fenced_and_builds_endpoints() {
        let mut s = Scheduler::new();
        s.add_worker(1, service_node("a", 4));
        s.set_worker_host(1, "::ffff:10.0.0.5".parse().unwrap());
        let (id, _) = s.submit(service(1)).unwrap();
        let a = s.schedule().remove(0);
        let t = &a.task;
        assert!(!s.set_replica_status(2, id, 0, t.lease, ReplicaState::Ready, Some(8080)));
        assert!(!s.set_replica_status(1, id, 0, t.lease + 1, ReplicaState::Ready, Some(8080)));
        assert!(s.set_replica_status(1, id, 0, t.lease, ReplicaState::Starting, Some(8080)));
        assert!(
            s.job(id).unwrap().view().endpoints.is_empty(),
            "not ready yet"
        );
        assert!(s.set_replica_status(1, id, 0, t.lease, ReplicaState::Ready, None));
        assert_eq!(s.job(id).unwrap().view().endpoints, vec!["10.0.0.5:8080"]);
        assert!(s.set_replica_status(1, id, 0, t.lease, ReplicaState::Unhealthy, None));
        assert!(s.job(id).unwrap().view().endpoints.is_empty());
        // Plain jobs ignore replica reports.
        let (plain, _) = s.submit(job(1)).unwrap();
        let p = s.schedule().remove(0);
        assert!(!s.set_replica_status(1, plain, 0, p.task.lease, ReplicaState::Ready, Some(1)));
    }

    /// O-1 (rc.9 Windows verification): `ready` counted endpoints, so a
    /// service without `--port` showed 0 ready replicas while serving.
    #[test]
    fn ready_counts_replicas_without_an_endpoint() {
        let mut s = Scheduler::new();
        s.add_worker(1, service_node("a", 4));
        let (id, _) = s.submit(service(2)).unwrap();
        let a = s.schedule();
        assert_eq!(a.len(), 2);
        let v = s.job(id).unwrap().view();
        assert_eq!((v.ready, v.ready_replicas()), (0, 0));
        for x in &a {
            let t = &x.task;
            assert!(s.set_replica_status(1, id, t.slot, t.lease, ReplicaState::Ready, None));
        }
        let v = s.job(id).unwrap().view();
        assert!(v.endpoints.is_empty(), "no --port, no endpoint");
        assert_eq!((v.ready, v.ready_replicas()), (2, 2));
        let t = &a[0].task;
        assert!(s.set_replica_status(1, id, t.slot, t.lease, ReplicaState::Unhealthy, None));
        assert_eq!(s.job(id).unwrap().view().ready_replicas(), 1);
    }

    #[test]
    fn service_specs_are_validated() {
        let mut s = Scheduler::new();
        let mut bad = service(MAX_REPLICAS as i64 + 1);
        assert!(s.submit(bad.clone()).unwrap_err().contains("replicas"));
        bad = service(1);
        bad.timeout_secs = Some(5);
        assert!(s.submit(bad).unwrap_err().contains("timeout"));
        let mut bad = service(1);
        bad.service.as_mut().unwrap().health = Some(crate::protocol::HealthCheck {
            probe: Probe::Http {
                path: "/x\r\nEvil: 1".into(),
            },
            interval_secs: 5,
            timeout_secs: 3,
            failure_threshold: 3,
            start_period_secs: 0,
        });
        assert!(s.submit(bad).unwrap_err().contains("path"));
        let mut bad = service(1);
        let svc = bad.service.as_mut().unwrap();
        svc.port = false;
        svc.health = Some(crate::protocol::HealthCheck {
            probe: Probe::Tcp,
            interval_secs: 5,
            timeout_secs: 3,
            failure_threshold: 3,
            start_period_secs: 0,
        });
        assert!(s.submit(bad).unwrap_err().contains("--port"));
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
                assert!(!job.failed_on.contains_key(&slot), "retry in wrong queue");
            }
            for (on, r) in &job.retries {
                assert!(!r.queue.is_empty(), "empty retry group kept");
                for slot in &r.queue {
                    assert!(queued.insert(*slot), "slot queued twice");
                    assert_eq!(job.tasks[*slot].status, TaskStatus::Pending);
                    assert_eq!(job.failed_on.get(slot), Some(on));
                }
            }
            for slot in job.failed_on.keys() {
                let t = &job.tasks[*slot];
                assert!(
                    matches!(t.status, TaskStatus::Pending | TaskStatus::Running),
                    "finished task remembers workers"
                );
            }
            // Service replicas waiting out a restart backoff are pending but
            // not queued; each is in `delayed` once.
            let waiting: HashSet<usize> = s
                .delayed
                .iter()
                .filter(|&&(_, j, slot)| {
                    j == job.id && job.tasks[slot].status == TaskStatus::Pending
                })
                .map(|&(_, _, slot)| slot)
                .collect();
            assert!(
                waiting.is_disjoint(&queued),
                "replica both queued and delayed"
            );
            assert_eq!(queued.len() + waiting.len(), job.count(TaskStatus::Pending));
            assert_eq!(
                s.ready.contains(&job.id),
                job.has_queued() && job.runnable()
            );
            assert_eq!(job.finished_at.is_some(), job.is_finished());
            assert_eq!(job.finished_unix_ms.is_some(), job.is_finished());
            if job.cancelled {
                assert!(!job.has_queued(), "cancelled job has queued work");
            }
            // Dependencies.
            if job.is_finished() {
                assert!(job.waiting_on.is_empty() && !job.needs_inputs && !job.holds_deps);
            }
            if job.is_waiting() {
                assert_eq!((held, job.count(TaskStatus::Running)), (0, 0));
                assert!(job.holds_deps);
            }
            if !job.waiting_on.is_empty() {
                assert!(!job.needs_inputs);
            }
            for d in &job.waiting_on {
                let dj = s.jobs.get(d).expect("awaited dependency exists");
                assert!(!dj.is_finished(), "waiting for a finished job");
                assert!(s.dependents[d].contains(&job.id));
            }
            if !job.is_finished() && !job.spec.dependencies().is_empty() && !job.cancelled {
                assert!(
                    job.holds_deps,
                    "unfinished dependent holds its dependencies"
                );
            }
        }
        let mut holders: HashMap<JobId, usize> = HashMap::new();
        for job in s.jobs.values().filter(|j| j.holds_deps) {
            for d in job.spec.dependencies() {
                assert!(s.jobs.contains_key(&d), "held dependency exists");
                *holders.entry(d).or_default() += 1;
            }
        }
        assert_eq!(holders, s.holders, "dependency hold counts");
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

    /// Runs everything until nothing is left to do. Tasks fail on the
    /// workers in `broken`, which answer before the others do.
    fn run_with_broken(s: &mut Scheduler, broken: &[WorkerId]) {
        let mut running = Vec::new();
        loop {
            running.extend(s.schedule());
            check_invariants(s);
            if running.is_empty() {
                return;
            }
            let i = running
                .iter()
                .position(|a: &Assignment| broken.contains(&a.worker))
                .unwrap_or(0);
            let a = running.remove(i);
            accept(s, &a, !broken.contains(&a.worker));
        }
    }

    #[test]
    fn broken_worker_does_not_use_up_the_attempts() {
        for broken in [vec![1], vec![2], vec![1, 3]] {
            let mut s = Scheduler::new();
            for id in 1..=3 {
                s.add_worker(id, node("w", 4, 0, &[]));
            }
            let mut spec = job(100);
            spec.max_attempts = 3;
            let (id, _) = s.submit(spec).unwrap();
            run_with_broken(&mut s, &broken);
            let v = s.job(id).unwrap().view();
            assert_eq!((v.succeeded, v.failed), (100, 0), "broken {broken:?}");
        }
    }

    #[test]
    fn task_that_fails_everywhere_still_fails() {
        for workers in 1..=3 {
            let mut s = Scheduler::new();
            for id in 1..=workers {
                s.add_worker(id, node("w", 2, 0, &[]));
            }
            let mut spec = job(10);
            spec.max_attempts = 5;
            let (id, _) = s.submit(spec).unwrap();
            let all: Vec<_> = (1..=workers).collect();
            run_with_broken(&mut s, &all);
            let j = s.job(id).unwrap();
            assert_eq!(j.view().failed, 10);
            assert!(j.tasks.iter().all(|t| t.attempts == 5));
        }
    }

    #[test]
    fn retry_waits_for_another_worker_only_while_there_is_one() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("bad", 4, 0, &[]));
        s.add_worker(2, node("good", 1, 0, &[]));
        // Batch work fills worker 2; it will end, so the retry waits for it.
        let mut on_good = job(1);
        on_good.max_attempts = 1;
        let blocker = {
            s.workers.get_mut(&1).unwrap().busy_slots = 4;
            s.submit(on_good).unwrap();
            let a = s.schedule();
            s.workers.get_mut(&1).unwrap().busy_slots = 0;
            a.into_iter().next().unwrap()
        };
        assert_eq!(blocker.worker, 2);
        s.submit(job(1)).unwrap();
        let a = s.schedule().remove(0);
        assert_eq!(a.worker, 1);
        accept(&mut s, &a, false);
        assert!(s.schedule().is_empty(), "worker 1 failed it already");
        check_invariants(&s);
        // Another job is not held up by the waiting retry.
        s.submit(job(1)).unwrap();
        assert_eq!(s.schedule()[0].worker, 1);
        // Worker 2 leaves: back to worker 1 rather than waiting for ever.
        s.remove_worker(2);
        let a = s.schedule();
        assert!(a.iter().any(|a| a.task.attempt == 2 && a.worker == 1));
        check_invariants(&s);
    }

    #[test]
    fn retry_does_not_wait_for_a_worker_full_of_services() {
        let mut s = Scheduler::new();
        s.add_worker(2, service_node("host", 1));
        s.submit(service(1)).unwrap();
        assert_eq!(s.schedule()[0].worker, 2);
        s.add_worker(1, node("w", 1, 0, &[]));
        s.submit(job(1)).unwrap();
        let a = s.schedule().remove(0);
        accept(&mut s, &a, false);
        assert_eq!(s.schedule()[0].worker, 1, "worker 2 never gets free");
        check_invariants(&s);
    }

    /// Worker 2 always has some batch work, so it could take the retry
    /// "later" but never has the room. Worker 1, where it failed, is idle.
    #[test]
    fn retry_does_not_wait_for_ever_beside_an_idle_worker() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("idle", 4, 0, &[]));
        s.add_worker(2, node("busy", 4, 0, &["x"]));
        let stream = |s: &mut Scheduler| {
            let mut j = job(1);
            j.require_tags = vec!["x".into()];
            s.submit(j).unwrap();
        };
        for _ in 0..8 {
            stream(&mut s);
        }
        let mut running: VecDeque<_> = s.schedule().into();
        let mut big = job(1);
        big.cpus = 4;
        let (id, _) = s.submit(big).unwrap();
        let a = s.schedule().remove(0);
        assert_eq!((a.worker, a.task.job), (1, id));
        accept(&mut s, &a, false);
        for _ in 0..100 {
            running.extend(s.schedule());
            assert!(running.iter().all(|a| a.task.job != id));
            let a = running.pop_front().unwrap();
            accept(&mut s, &a, true);
            stream(&mut s);
        }
        assert!(!s.retry_overdue());
        s.retry_wait = Duration::ZERO;
        assert!(s.retry_overdue());
        let again = s.schedule().into_iter().find(|a| a.task.job == id);
        assert_eq!(again.expect("waited long enough").worker, 1);
        assert!(!s.retry_overdue());
        check_invariants(&s);
    }

    /// Only one retry per wait goes back to a broken worker.
    #[test]
    fn overdue_retries_go_back_one_at_a_time() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("bad", 4, 0, &[]));
        s.add_worker(2, node("good", 1, 0, &[]));
        s.submit(job(20)).unwrap();
        let mut n = 0;
        loop {
            let bad: Vec<_> = s.schedule().into_iter().filter(|a| a.worker == 1).collect();
            if bad.is_empty() {
                break;
            }
            for a in bad {
                accept(&mut s, &a, false);
                n += 1;
            }
        }
        assert_eq!(n, 19, "every task but the one on worker 2 failed once");
        s.retry_wait = Duration::from_millis(5);
        std::thread::sleep(Duration::from_millis(10));
        assert_eq!(s.schedule().len(), 1);
        s.retry_wait = RETRY_WAIT;
        assert!(s.schedule().is_empty());
        check_invariants(&s);
    }

    /// Worker 1 has many slots but lacks a tool that every other task
    /// needs. Worker 2 is healthy, and busy until worker 1 has nothing left
    /// to do.
    #[test]
    fn partly_broken_worker_does_not_use_up_the_attempts() {
        let mut s = Scheduler::new();
        s.add_worker(2, node("good", 1, 0, &[]));
        s.submit(job(1)).unwrap();
        let busy = s.schedule().remove(0);
        s.add_worker(1, node("partly", 32, 0, &[]));
        let (id, _) = s.submit(job(100)).unwrap();
        let ok = |a: &Assignment| a.worker == 2 || a.task.slot.is_multiple_of(2);
        let mut running: VecDeque<_> = s.schedule().into();
        while let Some(a) = running.pop_front() {
            accept(&mut s, &a, ok(&a));
            running.extend(s.schedule());
        }
        assert_eq!(s.job(id).unwrap().count(TaskStatus::Pending), 50);
        accept(&mut s, &busy, true);
        running.extend(s.schedule());
        while let Some(a) = running.pop_front() {
            accept(&mut s, &a, ok(&a));
            running.extend(s.schedule());
        }
        assert!(s.job(id).unwrap().all_succeeded());
        check_invariants(&s);
    }

    /// Job 3 runs after jobs 1 and 2. Job 1 succeeded and job 2 was
    /// cancelled, so only job 2 may answer for the cancel of job 3.
    #[test]
    fn successful_dependency_did_not_cancel_its_dependents() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        let (a, _) = s.submit(job(1)).unwrap();
        let run = s.schedule().remove(0);
        let (b, _) = s.submit(job(1)).unwrap();
        let (c, _) = s.submit(after(1, &[a, b])).unwrap();
        let (d, _) = s.submit(after(1, &[c])).unwrap();
        accept(&mut s, &run, true);
        s.cancel(b);
        let ids = |s: &Scheduler, id| -> Vec<JobId> {
            s.cancelled_dependents(id).iter().map(|j| j.id).collect()
        };
        assert_eq!(ids(&s, b), [c, d]);
        assert!(ids(&s, a).is_empty());
    }

    /// A long queue of waiting retries must not be walked on every event.
    #[test]
    fn waiting_retries_cost_nothing_per_event() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("bad", 8, 0, &[]));
        s.add_worker(2, node("good", 1, 0, &[]));
        s.submit(job(20_000)).unwrap();
        let mut good = None;
        let mut bad = Vec::new();
        for _ in 0..15_000 {
            for a in s.schedule() {
                if a.worker == 2 {
                    good = Some(a);
                } else {
                    bad.push(a);
                }
            }
            accept(&mut s, &bad.pop().unwrap(), false);
        }
        let before = s.queue_touches();
        accept(&mut s, &good.unwrap(), true);
        s.schedule();
        assert!(s.queue_touches() - before < 20);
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
    fn a_service_waits_for_a_worker_that_runs_services_and_says_so() {
        let mut s = Scheduler::new();
        s.add_worker(1, artifact_node("old", 4));
        let (id, _) = s.submit(service(1)).unwrap();
        assert!(s.schedule().is_empty(), "a 1.2 worker must never get it");
        assert_eq!(s.job_blocked_reasons(id), vec![NEEDS_SERVICES.to_string()]);
        // Combined requirements name service support too.
        let mut tagged = service(1);
        tagged.require_tags = vec!["gpu".into()];
        let refs = [&node("gpu-box", 2, 0, &["gpu"]), &service_node("n", 2)];
        assert_eq!(
            blocked_reasons(&tagged, &refs),
            vec!["no single connected worker has all of: 1 cpus, tag gpu, service support"]
        );
        s.add_worker(2, service_node("new", 1));
        assert!(s.job_blocked_reasons(id).is_empty());
        assert_eq!(s.schedule()[0].worker, 2);
        check_invariants(&s);
    }

    #[test]
    fn runs_time_limited_only_while_such_a_task_is_there() {
        let mut s = Scheduler::new();
        s.add_worker(1, artifact_node("a", 2));
        let mut j = job(1);
        j.timeout_secs = None;
        s.submit(j.clone()).unwrap();
        s.schedule();
        assert!(!s.runs_time_limited(1));
        j.timeout_secs = Some(5);
        s.submit(j).unwrap();
        let timed = s.schedule().remove(0);
        assert!(s.runs_time_limited(1));
        accept(&mut s, &timed, true);
        assert!(!s.runs_time_limited(1) && !s.runs_time_limited(99));
    }

    /// The start period of a health check includes the download.
    #[test]
    fn a_service_is_time_limited_until_its_health_check_passes() {
        let mut s = Scheduler::new();
        s.add_worker(1, service_node("a", 4));
        s.submit(service(1)).unwrap();
        s.schedule();
        assert!(!s.runs_time_limited(1), "nothing checks it");
        let mut j = service(1);
        j.service.as_mut().unwrap().health = Some(crate::protocol::HealthCheck {
            probe: Probe::Tcp,
            interval_secs: 5,
            timeout_secs: 3,
            failure_threshold: 3,
            start_period_secs: 60,
        });
        let (id, _) = s.submit(j).unwrap();
        let a = s.schedule().remove(0);
        assert!(s.runs_time_limited(1));
        for (state, limited) in [(ReplicaState::Starting, true), (ReplicaState::Ready, false)] {
            s.set_replica_status(1, id, 0, a.task.lease, state, Some(8080));
            assert_eq!(s.runs_time_limited(1), limited);
        }
        // Its next start counts again.
        accept(&mut s, &a, false);
        let entry = s.delayed.pop_first().unwrap();
        s.delayed.insert((Instant::now(), entry.1, entry.2));
        assert_eq!(s.schedule().len(), 1);
        assert!(s.runs_time_limited(1));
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
            started: None,
            usage: None,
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

    fn after(n: i64, deps: &[JobId]) -> JobSpec {
        let mut j = job(n);
        j.after = deps.to_vec();
        j
    }

    /// Runs every task of job `id` to completion with `success`, retrying
    /// failures until the job finishes. Other jobs' assignments are
    /// completed successfully along the way.
    fn drive(s: &mut Scheduler, id: JobId, success: bool) {
        for _ in 0..100 {
            if s.job(id).unwrap().is_finished() {
                return;
            }
            let a = s.schedule();
            assert!(!a.is_empty(), "job {id} cannot progress");
            for x in &a {
                accept(s, x, x.task.job != id || success);
            }
            check_invariants(s);
        }
        panic!("job {id} did not finish");
    }

    #[test]
    fn dependent_waits_until_every_dependency_succeeds() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 8, 0, &[]));
        let (a, _) = s.submit(job(2)).unwrap();
        let (b, _) = s.submit(job(1)).unwrap();
        let (c, _) = s.submit(after(3, &[a, b, a])).unwrap();
        assert_eq!(s.job(c).unwrap().view().depends_on, vec![a, b]);
        let first = s.schedule();
        assert_eq!(first.len(), 3, "only the dependencies run");
        assert!(first.iter().all(|x| x.task.job != c));
        assert!(s.job(c).unwrap().is_waiting());
        assert_eq!(
            s.job_blocked_reasons(c),
            vec![
                format!("waiting for job {a} (0/2 tasks done)"),
                format!("waiting for job {b} (0/1 tasks done)"),
            ]
        );
        check_invariants(&s);
        accept(&mut s, &first[0], true);
        accept(&mut s, &first[2], true);
        assert_eq!(
            s.job_blocked_reasons(c),
            vec![format!("waiting for job {a} (1/2 tasks done)")]
        );
        assert!(s.schedule().is_empty());
        assert!(s.take_events().is_empty());
        accept(&mut s, &first[1], true);
        assert_eq!(s.take_events(), vec![DepEvent::Released(c)]);
        assert!(s.job_blocked_reasons(c).is_empty());
        let next = s.schedule();
        assert_eq!(next.len(), 3);
        assert!(next.iter().all(|x| x.task.job == c));
        check_invariants(&s);
    }

    #[test]
    fn waiting_job_is_not_reported_unschedulable() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 2, 0, &[]));
        let (a, _) = s.submit(job(1)).unwrap();
        let mut gpu = after(1, &[a]);
        gpu.require_tags = vec!["gpu".into()];
        let (b, _) = s.submit(gpu).unwrap();
        assert!(s.unschedulable_jobs().is_empty());
        assert_eq!(
            s.job_blocked_reasons(b),
            vec![format!("waiting for job {a} (0/1 tasks done)")]
        );
        drive(&mut s, a, true);
        // Released: now its own requirements are what blocks it.
        assert_eq!(s.unschedulable_jobs(), vec![b]);
        assert_eq!(
            s.job_blocked_reasons(b),
            vec!["requires tag gpu: no connected worker has it"]
        );
    }

    #[test]
    fn dependency_failure_cancels_dependents_transitively() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 4, 0, &[]));
        let (a, _) = s.submit(job(2)).unwrap();
        let (ok, _) = s.submit(job(1)).unwrap();
        let (b, _) = s.submit(after(3, &[a, ok])).unwrap();
        let (c, _) = s.submit(after(2, &[b])).unwrap();
        let (d, _) = s.submit(after(1, &[ok])).unwrap();
        drive(&mut s, a, false);
        let events = s.take_events();
        let reason_b = format!("dependency job {a} failed (2 of 2 tasks failed)");
        assert!(events.contains(&DepEvent::Cancelled {
            job: b,
            reason: reason_b.clone()
        }));
        assert!(events.contains(&DepEvent::Cancelled {
            job: c,
            reason: format!(
                "dependency job {b} was cancelled because one of its own dependencies did not succeed"
            )
        }));
        assert!(events.contains(&DepEvent::Released(d)), "{events:?}");
        let vb = s.job(b).unwrap().view();
        assert!(vb.finished && s.job(b).unwrap().cancelled);
        assert_eq!((vb.cancelled, vb.cancel_reason), (3, Some(reason_b)));
        assert!(s.job(c).unwrap().is_finished());
        assert!(s.job(d).unwrap().view().cancel_reason.is_none());
        check_invariants(&s);
        // Nothing holds the failed job or the cancelled ones any more.
        let gone = s.gc(0, Duration::from_secs(3600));
        for j in [a, b, c] {
            assert!(gone.contains(&j), "{gone:?}");
        }
        check_invariants(&s);
    }

    #[test]
    fn cancelling_a_dependency_cancels_dependents() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        let (a, _) = s.submit(job(2)).unwrap();
        let (b, _) = s.submit(after(1, &[a])).unwrap();
        let running = s.schedule();
        assert_eq!(running.len(), 1);
        let aborts = s.cancel(a).unwrap();
        assert_eq!(
            aborts.len(),
            1,
            "the running task of the dependency is aborted"
        );
        assert_eq!(
            s.take_events(),
            vec![DepEvent::Cancelled {
                job: b,
                reason: format!("dependency job {a} was cancelled")
            }]
        );
        assert!(s.job(b).unwrap().is_finished());
        // Cancelling a waiting job directly: no reason, nothing to abort.
        let (c, _) = s.submit(job(1)).unwrap();
        let (e, _) = s.submit(after(1, &[c])).unwrap();
        assert!(s.cancel(e).unwrap().is_empty());
        assert!(s.job(e).unwrap().view().cancel_reason.is_none());
        assert!(s.take_events().is_empty());
        check_invariants(&s);
        // Its dependency is no longer held by it.
        s.remove_worker(1);
        s.add_worker(2, node("b", 1, 0, &[]));
        drive(&mut s, c, true);
        assert!(s.gc(0, Duration::ZERO).contains(&c));
        check_invariants(&s);
    }

    #[test]
    fn dependency_validation_at_submit() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 4, 0, &[]));
        let (a, _) = s.submit(job(1)).unwrap();
        // Unknown, future (self) and deleted ids are rejected; no id is
        // consumed by a rejected submission.
        let next = s.next_job_id();
        assert!(s
            .submit(after(1, &[99]))
            .unwrap_err()
            .contains("does not exist yet"));
        assert!(s
            .reserve_job(&after(1, &[next]))
            .unwrap_err()
            .contains("does not exist yet"));
        assert_eq!(s.next_job_id(), next);
        assert!(s.submit(after(1, &[0])).unwrap_err().contains("no job 0"));
        let many: Vec<JobId> = (0..=MAX_DEPENDENCIES as u64).collect();
        assert!(s.submit(after(1, &many)).unwrap_err().contains("too many"));
        // inputs_from needs a collecting dependency.
        let mut from = job(1);
        from.inputs_from = vec![a];
        assert!(s.submit(from).unwrap_err().contains("collects no outputs"));
        // An already successful dependency is satisfied at once.
        drive(&mut s, a, true);
        let (b, _) = s.submit(after(2, &[a])).unwrap();
        assert_eq!(s.take_events(), vec![DepEvent::Released(b)]);
        assert_eq!(s.schedule().len(), 2);
        // An already failed one is refused.
        let (f, _) = s.submit(job(1)).unwrap();
        drive(&mut s, f, false);
        let err = s.submit(after(1, &[f])).unwrap_err();
        assert!(err.contains("already finished without succeeding"), "{err}");
        check_invariants(&s);
    }

    #[test]
    fn gc_keeps_dependencies_of_unfinished_jobs() {
        let mut s = Scheduler::new();
        s.add_worker(1, node("a", 1, 0, &[]));
        let (a, _) = s.submit(job(1)).unwrap();
        drive(&mut s, a, true);
        let (b, _) = s.submit(after(2, &[a])).unwrap();
        let hour = Duration::from_secs(3600);
        assert!(s.gc(0, Duration::ZERO).is_empty(), "a is needed by b");
        assert!(s.set_finished_unix_ms(a, 0));
        assert!(s.gc(0, hour).is_empty(), "even past its age limit");
        drive(&mut s, b, true);
        assert_eq!(s.gc(0, hour), vec![a, b]);
        check_invariants(&s);
    }

    #[test]
    fn inputs_from_waits_for_its_manifest() {
        let mut s = Scheduler::new();
        s.add_worker(1, artifact_node("a", 4));
        let mut render = job(2);
        render.collect = vec!["out/*".into()];
        let (r, _) = s.submit(render).unwrap();
        let mut combine = job(1);
        combine.inputs_from = vec![r];
        combine.inputs = Some(Digest::of_bytes(b"own inputs"));
        let (c, _) = s.submit(combine.clone()).unwrap();
        assert!(s.inputs_plan(c).is_none(), "not released yet");
        let a = s.schedule();
        assert_eq!(a.len(), 2);
        for (i, x) in a.iter().enumerate() {
            let mut res = result(x, true);
            res.outputs = Some(Digest::of_bytes(&[i as u8]));
            assert!(s.complete(x.worker, res).is_accepted());
        }
        assert_eq!(s.take_events(), vec![DepEvent::NeedsInputs(c)]);
        assert!(s.schedule().is_empty(), "nothing runs before the manifest");
        assert_eq!(
            s.job_blocked_reasons(c),
            vec![format!("preparing the outputs of job {r} as inputs")]
        );
        assert!(s.unschedulable_jobs().is_empty());
        let plan = s.inputs_plan(c).unwrap().unwrap();
        assert_eq!(plan.base, combine.inputs);
        assert_eq!(
            plan.deps,
            vec![(
                r,
                vec![
                    (1, Some(Digest::of_bytes(&[0]))),
                    (2, Some(Digest::of_bytes(&[1])))
                ]
            )]
        );
        check_invariants(&s);
        let md = Digest::of_bytes(b"combined");
        assert!(s.provide_inputs(c, Ok(md)));
        assert!(!s.provide_inputs(c, Ok(md)), "only once");
        assert_eq!(s.take_events(), vec![DepEvent::Released(c)]);
        assert_eq!(s.job(c).unwrap().inputs(), Some(md));
        let a = s.schedule();
        assert_eq!(a.len(), 1);
        assert_eq!(
            a[0].task.inputs,
            Some(md),
            "tasks stage the combined manifest"
        );
        check_invariants(&s);

        // A manifest that cannot be built cancels the job and its
        // dependents.
        let (c2, _) = s.submit(combine).unwrap();
        let (d, _) = s.submit(after(1, &[c2])).unwrap();
        assert_eq!(s.take_events(), vec![DepEvent::NeedsInputs(c2)]);
        assert!(s.provide_inputs(c2, Err("too many files".into())));
        let ev = s.take_events();
        assert_eq!(ev.len(), 2, "{ev:?}");
        assert_eq!(
            s.job(c2).unwrap().cancel_reason.as_deref(),
            Some("cannot stage the outputs of its dependencies: too many files")
        );
        assert!(s.job(d).unwrap().is_finished());
        check_invariants(&s);
    }

    #[test]
    fn inputs_from_jobs_only_go_to_artifact_workers() {
        let mut spec = job(1);
        spec.inputs_from = vec![1];
        assert!(spec.uses_artifacts());
        assert!(!node_eligible(&node("old", 4, 0, &[]), &spec));
        assert!(node_eligible(&artifact_node("new", 4), &spec));
    }

    #[test]
    fn restore_reevaluates_dependencies() {
        let created = now_unix_ms();
        let failed = |slot| RestoredTask {
            slot,
            status: TaskStatus::Failed,
            attempts: 2,
            losses: 0,
            last: None,
        };
        let ok = |slot| RestoredTask {
            slot,
            status: TaskStatus::Succeeded,
            attempts: 0,
            losses: 0,
            last: None,
        };
        let mut s = Scheduler::new();
        // Job 1 failed and its finish was committed, but the crash came
        // before the cancel of job 3 (which depends on it) was.
        s.restore_job(1, job(1), created, false, vec![failed(0)])
            .unwrap();
        // Job 2 succeeded.
        s.restore_job(2, job(2), created, false, vec![ok(0), ok(1)])
            .unwrap();
        s.restore_job(3, after(1, &[1, 2]), created, false, vec![])
            .unwrap();
        // Job 4 waits for 2 only: released. Job 5 waits for 4: waiting.
        s.restore_job(4, after(2, &[2]), created, false, vec![ok(0)])
            .unwrap();
        s.restore_job(5, after(1, &[4]), created, false, vec![])
            .unwrap();
        // Job 7 depends on job 6, which no longer exists.
        s.restore_job(7, after(1, &[6]), created, false, vec![])
            .unwrap();
        // A corrupt edge to a younger job is refused, too.
        s.restore_job(8, after(1, &[9]), created, false, vec![])
            .unwrap();
        // A cancelled dependent shows why (re-derived).
        s.restore_job(10, after(1, &[1]), created, true, vec![])
            .unwrap();
        let ev = s.take_events();
        assert_eq!(
            ev,
            vec![
                DepEvent::Cancelled {
                    job: 3,
                    reason: "dependency job 1 failed (1 of 1 tasks failed)".into()
                },
                DepEvent::Released(4),
                DepEvent::Cancelled {
                    job: 7,
                    reason: "dependency job 6 no longer exists".into()
                },
                DepEvent::Cancelled {
                    job: 8,
                    reason: "dependency job 9 is not older than this job".into()
                },
            ]
        );
        assert!(s.job(3).unwrap().cancelled && s.job(3).unwrap().is_finished());
        assert!(s.job(5).unwrap().is_waiting());
        assert_eq!(
            s.job(10).unwrap().cancel_reason.as_deref(),
            Some("dependency job 1 failed (1 of 1 tasks failed)")
        );
        check_invariants(&s);
        s.add_worker(1, node("a", 8, 0, &[]));
        let a = s.schedule();
        assert_eq!(
            a.iter()
                .map(|x| (x.task.job, x.task.slot))
                .collect::<Vec<_>>(),
            vec![(4, 1)]
        );
        accept(&mut s, &a[0], true);
        assert_eq!(s.take_events(), vec![DepEvent::Released(5)]);
        // Job 2 is held by nothing any more, job 4 by job 5.
        let gone = s.gc(0, Duration::ZERO);
        assert!(gone.contains(&2) && !gone.contains(&4), "{gone:?}");
        check_invariants(&s);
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
                /// Depend on these earlier jobs (picked modulo the count).
                deps: Vec<usize>,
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
                2 => (
                    1i64..=6,
                    1u32..=3,
                    task_mem,
                    any::<bool>(),
                    1u32..=3,
                    gpus,
                    want_vram,
                    prop_oneof![
                        2 => Just(vec![]),
                        1 => proptest::collection::vec(any::<usize>(), 1..=3),
                    ],
                )
                    .prop_map(|(n, cpus, mem, gpu, attempts, gpus, vram, deps)| Op::Submit {
                        n,
                        cpus,
                        mem,
                        gpu,
                        attempts,
                        gpus,
                        vram: if gpus == 0 { 0 } else { vram },
                        deps,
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
                        deps,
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
                        if !self.jobs.is_empty() {
                            j.after = deps
                                .iter()
                                .map(|i| self.jobs[i % self.jobs.len()])
                                .collect();
                        }
                        // A dependency that already failed is refused.
                        match self.s.submit(j) {
                            Ok((id, _)) => self.jobs.push(id),
                            Err(e) => assert!(e.contains("without succeeding"), "{e}"),
                        }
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

    /// Review 1.2: tests that probe interactions the existing property test
    /// does not cover (GC, restart, `inputs_from`).
    mod review12 {
        use super::*;
        use proptest::prelude::*;

        fn art_node(slots: u32) -> NodeInfo {
            let mut n = node("w", slots, 0, &[]);
            n.features = vec![features::ARTIFACTS.into(), features::GPUS.into()];
            n
        }

        /// Rebuilds a scheduler the way `persist::restore` does: every job in
        /// id order from its spec, cancelled flag, stored cancel reason and
        /// non-initial tasks, then the finish time. Workers are gone (as after a coordinator restart).
        fn restart(s: &Scheduler) -> Scheduler {
            let mut n = Scheduler::with_seeds(s.next_job_id(), s.next_lease());
            for j in s.jobs.values() {
                n.restore_job_with_reason(
                    j.id,
                    j.spec.clone(),
                    j.created_unix_ms,
                    j.cancelled,
                    j.cancel_reason.clone(),
                    j.snapshot_tasks(),
                )
                .unwrap();
                if let Some(ms) = j.finished_unix_ms {
                    n.set_finished_unix_ms(j.id, ms);
                }
            }
            n
        }

        /// A job cancelled because its `inputs_from` manifest could not be
        /// built keeps that reason only until the next restart: the restore
        /// re-derives reasons only from unsuccessful dependencies, and here
        /// every dependency succeeded. `cmesh wait` then exits 0 for a job
        /// that never ran (exit_code() keys on cancel_reason).
        #[test]
        fn inputs_failure_cancel_reason_survives_restart() {
            let mut s = Scheduler::new();
            s.add_worker(1, art_node(4));
            let mut d = job(1);
            d.collect = vec!["out/*".into()];
            let (d, _) = s.submit(d).unwrap();
            let mut j = job(1);
            j.inputs_from = vec![d];
            let (j, _) = s.submit(j).unwrap();
            drive(&mut s, d, true);
            assert_eq!(s.take_events(), vec![DepEvent::NeedsInputs(j)]);
            assert!(s.provide_inputs(j, Err("too many files".into())));
            let before = s.job(j).unwrap().cancel_reason.clone();
            assert!(before.is_some());
            let s2 = restart(&s);
            assert_eq!(
                s2.job(j).unwrap().cancel_reason,
                before,
                "a dependency-cancelled job lost its cancel_reason across a restart"
            );
        }

        /// A job cancelled because a dependency failed keeps its reason
        /// across a restart only while that dependency is retained. Once the
        /// dependent is finished nothing holds the dependency, so retention
        /// deletes it, and after a restart the dependent reports no reason
        /// (and `cmesh wait` exits 0 for it).
        #[test]
        fn dependency_cancel_reason_survives_gc_and_restart() {
            let mut s = Scheduler::new();
            s.add_worker(1, art_node(4));
            let mut f = job(1);
            f.max_attempts = 1;
            let (f, _) = s.submit(f).unwrap();
            let (g, _) = s.submit(after(1, &[f])).unwrap();
            drive(&mut s, f, false);
            assert!(s.job(g).unwrap().cancel_reason.is_some());
            // Retention: keep at most one finished job (g, the newest).
            let gone = s.gc(1, Duration::from_secs(3600));
            assert_eq!(gone, vec![f]);
            let s2 = restart(&s);
            assert!(
                s2.job(g).unwrap().cancel_reason.is_some(),
                "dependency-cancelled job looks user-cancelled after GC + restart"
            );
        }

        /// `dependents` keeps an entry for every job that ever waited on a
        /// long-running dependency, even after that dependent was cancelled
        /// and garbage collected: memory grows with the number of
        /// submissions for as long as the dependency runs.
        #[test]
        fn dependents_index_does_not_grow_with_gced_dependents() {
            let mut s = Scheduler::new();
            let (d, _) = s.submit(job(1)).unwrap();
            for _ in 0..1000 {
                let (w, _) = s.submit(after(1, &[d])).unwrap();
                s.cancel(w).unwrap();
                s.take_events();
                s.gc(0, Duration::ZERO);
            }
            let n = s.dependents.get(&d).map_or(0, Vec::len);
            assert!(
                n < 10,
                "dependents[{d}] holds {n} entries for jobs that no longer exist"
            );
        }

        /// MAX_DEPENDENCIES only bounds *distinct* dependencies: the raw
        /// `after` list is unbounded (up to the 16 MiB frame), stored as is,
        /// and sorted + deduplicated again on every `view()` (every
        /// `status`/`job` request, under the state lock) and every settle.
        #[test]
        fn raw_dependency_list_is_bounded() {
            let mut s = Scheduler::new();
            let (d, _) = s.submit(job(1)).unwrap();
            let r = s.submit(after(1, &vec![d; 1_000_000]));
            if let Ok((id, _)) = r {
                let t = std::time::Instant::now();
                for _ in 0..10 {
                    let _ = s.job(id).unwrap().view();
                }
                panic!(
                    "accepted a job with {} raw dependency entries; 10 views took {:?}",
                    s.job(id).unwrap().spec.after.len(),
                    t.elapsed()
                );
            }
        }

        #[derive(Debug, Clone)]
        enum Op {
            AddWorker(u32, Vec<u64>),
            RemoveWorker(usize),
            Submit {
                n: i64,
                gpus: u32,
                deps: Vec<usize>,
                from: bool,
                attempts: u32,
            },
            Schedule,
            Complete(usize, bool),
            Cancel(usize),
            Provide(usize, bool),
            Gc(usize),
            Restart,
        }

        fn op() -> impl Strategy<Value = Op> {
            prop_oneof![
                2 => (1u32..=3, proptest::collection::vec(prop_oneof![Just(0u64), Just(8_000)], 0..=2))
                    .prop_map(|(s, d)| Op::AddWorker(s, d)),
                1 => any::<usize>().prop_map(Op::RemoveWorker),
                3 => (1i64..=3, prop_oneof![3 => Just(0u32), 1 => Just(1)],
                      prop_oneof![1 => Just(vec![]), 2 => proptest::collection::vec(any::<usize>(), 1..=3)],
                      any::<bool>(), 1u32..=2)
                    .prop_map(|(n, gpus, deps, from, attempts)| Op::Submit { n, gpus, deps, from, attempts }),
                4 => Just(Op::Schedule),
                5 => (any::<usize>(), any::<bool>()).prop_map(|(p, ok)| Op::Complete(p, ok)),
                1 => any::<usize>().prop_map(Op::Cancel),
                2 => (any::<usize>(), prop_oneof![4 => Just(true), 1 => Just(false)]).prop_map(|(p, ok)| Op::Provide(p, ok)),
                1 => (0usize..4).prop_map(Op::Gc),
                1 => Just(Op::Restart),
            ]
        }

        struct H {
            s: Scheduler,
            next_worker: WorkerId,
            live: Vec<WorkerId>,
            jobs: Vec<JobId>,
            issued: Vec<Assignment>,
            /// Jobs that asked for their inputs and did not get them yet.
            needs: Vec<JobId>,
            /// Reasons the scheduler gave, by job (compared across restarts
            /// only when CHECK_REASONS is set, see the unit tests above).
            reasons: HashMap<JobId, String>,
        }

        const CHECK_REASONS: bool = true;

        impl H {
            fn events(&mut self) {
                for e in self.s.take_events() {
                    match e {
                        DepEvent::NeedsInputs(j) => {
                            assert!(self.s.inputs_plan(j).is_some());
                            self.needs.push(j)
                        }
                        DepEvent::Cancelled { job, reason } => {
                            self.reasons.insert(job, reason);
                        }
                        DepEvent::Released(_) => {}
                    }
                }
            }

            fn apply(&mut self, op: Op) {
                match op {
                    Op::AddWorker(slots, devices) => {
                        let id = self.next_worker;
                        self.next_worker += 1;
                        let mut info = gpu_node("w", slots, &devices);
                        info.features.push(features::ARTIFACTS.into());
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
                        gpus,
                        deps,
                        from,
                        attempts,
                    } => {
                        let mut j = job(n);
                        j.gpus = gpus;
                        j.max_attempts = attempts;
                        j.collect = vec!["o".into()];
                        let live: Vec<JobId> = self
                            .jobs
                            .iter()
                            .copied()
                            .filter(|j| self.s.job(*j).is_some())
                            .collect();
                        if !live.is_empty() {
                            let d: Vec<JobId> = deps.iter().map(|i| live[i % live.len()]).collect();
                            if from {
                                j.inputs_from = d;
                            } else {
                                j.after = d;
                            }
                        }
                        match self.s.submit(j) {
                            Ok((id, _)) => self.jobs.push(id),
                            Err(e) => assert!(e.contains("without succeeding"), "{e}"),
                        }
                    }
                    Op::Schedule => {
                        let out = self.s.schedule();
                        self.issued.extend(out);
                    }
                    Op::Complete(p, ok) => {
                        if self.issued.is_empty() {
                            return;
                        }
                        let a = self.issued.remove(p % self.issued.len());
                        let mut r = result(&a, ok);
                        if ok {
                            r.outputs =
                                Some(Digest::of_bytes(format!("{}", a.task.lease).as_bytes()));
                        }
                        self.s.complete(a.worker, r);
                    }
                    Op::Cancel(i) => {
                        if self.jobs.is_empty() {
                            return;
                        }
                        let id = self.jobs[i % self.jobs.len()];
                        let _ = self.s.cancel(id);
                    }
                    Op::Provide(i, ok) => {
                        if self.needs.is_empty() {
                            return;
                        }
                        let j = self.needs.remove(i % self.needs.len());
                        let r = if ok {
                            Ok(Digest::of_bytes(format!("m{j}").as_bytes()))
                        } else {
                            Err("x".to_string())
                        };
                        self.s.provide_inputs(j, r);
                    }
                    Op::Gc(max) => {
                        for id in self.s.gc(max, Duration::from_secs(3600)) {
                            self.reasons.remove(&id);
                        }
                    }
                    Op::Restart => {
                        let before: BTreeMap<JobId, (bool, bool, [usize; 5])> = self
                            .s
                            .jobs
                            .values()
                            .map(|j| (j.id, (j.is_finished(), j.cancelled, j.counts)))
                            .collect();
                        let s2 = restart(&self.s);
                        self.s = s2;
                        self.live.clear();
                        self.issued.clear();
                        self.needs.clear();
                        self.events();
                        // A finished job stays finished with the same outcome.
                        for (id, (fin, canc, counts)) in before {
                            let j = self.s.job(id).unwrap();
                            if fin {
                                assert!(j.is_finished(), "job {id} unfinished after restart");
                                assert_eq!(j.cancelled, canc);
                                assert_eq!(j.counts, counts, "job {id} counts changed");
                            }
                        }
                        if CHECK_REASONS {
                            for (id, r) in &self.reasons {
                                if let Some(j) = self.s.job(*id) {
                                    assert!(j.cancel_reason.is_some(), "job {id} lost {r:?}");
                                }
                            }
                        }
                        return;
                    }
                }
                self.events();
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(600))]
            #[test]
            fn gc_restart_and_inputs_keep_invariants(ops in proptest::collection::vec(op(), 1..120)) {
                let mut h = H {
                    s: Scheduler::new(),
                    next_worker: 1,
                    live: vec![],
                    jobs: vec![],
                    issued: vec![],
                    needs: vec![],
                    reasons: HashMap::new(),
                };
                for op in ops {
                    h.apply(op);
                    check_invariants(&h.s);
                }
                // Drain: provide every input, finish every run, add a big worker.
                let mut info = gpu_node("big", 4, &[8_000; 2]);
                info.features.push(features::ARTIFACTS.into());
                h.s.add_worker(10_000, info);
                for _ in 0..10_000 {
                    while let Some(j) = h.needs.pop() {
                        h.s.provide_inputs(j, Ok(Digest::of_bytes(b"m")));
                        h.events();
                    }
                    for a in std::mem::take(&mut h.issued) {
                        let mut r = result(&a, true);
                        r.outputs = Some(Digest::of_bytes(b"o"));
                        h.s.complete(a.worker, r);
                        h.events();
                    }
                    check_invariants(&h.s);
                    let out = h.s.schedule();
                    if out.is_empty() && h.needs.is_empty() {
                        break;
                    }
                    h.issued.extend(out);
                }
                for j in h.s.jobs.values() {
                    prop_assert!(j.is_finished(), "job {} not finished: {:?} waiting={:?} needs={}", j.id, j.view(), j.waiting_on, j.needs_inputs);
                }
            }
        }
    }
}
