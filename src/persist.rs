//! Glue between the in-memory [`Scheduler`] and durable [`Storage`].
//!
//! The scheduler stays a pure state machine. After each state transition the
//! coordinator describes what changed as a list of storage [`Op`]s and hands
//! it to a [`Persister`], which owns the SQLite connection on a dedicated
//! thread:
//!
//! * SQLite calls never block the async runtime.
//! * Ops are sent while the scheduler lock is held, so they reach the database
//!   in exactly the order the transitions happened.
//! * Whatever is queued when the thread wakes up is committed in a single
//!   transaction (group commit), so throughput doesn't depend on fsync count.
//! * A submission is only acknowledged to the client after its batch commits.
//! * A change that already happened in memory and cannot be saved is tried
//!   again until it can, and nothing later of the same job overtakes it.
//!
//! Only state that must survive a restart is stored: job specs, cancel marks
//! (with the reason of a cancel the coordinator decided), finish marks, and task rows that left the initial state. Running tasks are
//! never persisted as running: after a restart their worker connections are
//! gone, so they are pending again (at-least-once execution).

use std::collections::{HashMap, HashSet};
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio::sync::oneshot;
use tracing::{error, info, warn};

use crate::protocol::{JobId, JobSpec, TaskResult, TaskStatus};
use crate::scheduler::{Job, RestoredTask, Scheduler};
use crate::storage::{Op, Storage, StoredStatus};

/// Most batches merged into one transaction.
const MAX_GROUP: usize = 1024;

/// Leases are numbered `epoch << LEASE_EPOCH_SHIFT | counter`, so a restarted
/// coordinator can never hand out a lease that an older incarnation already
/// used, without having to persist every lease it issues.
pub const LEASE_EPOCH_SHIFT: u32 = 40;

/// `meta` key holding the next job id to hand out.
pub const NEXT_JOB_KEY: &str = "next_job";

/// How often changes that could not be saved are tried again.
const RETRY_INTERVAL: Duration = Duration::from_secs(1);

pub type Ack = oneshot::Receiver<Result<(), String>>;

/// Answers of [`Persister::send_kept`].
pub struct Kept {
    /// Outcome of the first attempt to commit.
    pub tried: Ack,
    /// Resolves once the batch is committed, however many attempts that
    /// takes. An error means it never will be.
    pub saved: Ack,
}

struct Batch {
    ops: Vec<Op>,
    /// The change already happened in memory, so a failed commit is tried
    /// again until it succeeds. Otherwise the sender is told about the
    /// failure and the batch is dropped.
    keep: bool,
    /// Fails if anything sent earlier is still unsaved.
    flush: bool,
    /// Its failure is in the log already.
    logged: bool,
    tried: Option<oneshot::Sender<Result<(), String>>>,
    saved: Option<oneshot::Sender<Result<(), String>>>,
}

impl Batch {
    fn jobs(&self) -> impl Iterator<Item = JobId> + '_ {
        self.ops.iter().filter_map(Op::job_id)
    }

    fn touches(&self, jobs: &HashSet<JobId>) -> bool {
        !jobs.is_empty() && self.jobs().any(|j| jobs.contains(&j))
    }

    fn committed(self) {
        self.finish(Ok(()));
    }

    fn finish(mut self, r: Result<(), String>) {
        if let Some(t) = self.tried.take() {
            let _ = t.send(r.clone());
        }
        if let Some(t) = self.saved.take() {
            let _ = t.send(r);
        }
    }
}

#[derive(Clone)]
pub struct Persister {
    tx: std_mpsc::Sender<Batch>,
}

impl Persister {
    pub fn spawn(storage: Storage) -> Result<Self> {
        Self::spawn_guarded(storage, ())
    }

    /// [`Self::spawn`] that drops `guard` only once every change has been
    /// written and the database is closed.
    pub fn spawn_guarded<G: Send + 'static>(storage: Storage, guard: G) -> Result<Self> {
        let (tx, rx) = std_mpsc::channel::<Batch>();
        thread::Builder::new()
            .name("cmesh-storage".into())
            .spawn(move || {
                run(storage, rx);
                drop(guard);
            })
            .context("starting storage thread")?;
        Ok(Self { tx })
    }

    /// Queues ops without waiting for the commit. If it fails it is tried
    /// again until it succeeds.
    pub fn send(&self, ops: Vec<Op>) {
        if !ops.is_empty() {
            self.queue(Batch {
                ops,
                keep: true,
                flush: false,
                logged: false,
                tried: None,
                saved: None,
            });
        }
    }

    /// [`Self::send`] that also tells how it went.
    pub fn send_kept(&self, ops: Vec<Op>) -> Kept {
        let (tried, tried_rx) = oneshot::channel();
        let (saved, saved_rx) = oneshot::channel();
        self.queue(Batch {
            ops,
            keep: true,
            flush: false,
            logged: false,
            tried: Some(tried),
            saved: Some(saved),
        });
        Kept {
            tried: tried_rx,
            saved: saved_rx,
        }
    }

    /// Queues ops and returns a receiver that resolves once they are
    /// committed or have failed. A failed batch is **not** tried again: the
    /// caller must undo the change or report that it was not saved.
    pub fn send_acked(&self, ops: Vec<Op>) -> Ack {
        self.acked(ops, false)
    }

    /// [`Self::send_acked`] that also fails if anything sent before it could
    /// not be saved.
    pub fn flush(&self, ops: Vec<Op>) -> Ack {
        self.acked(ops, true)
    }

    fn acked(&self, ops: Vec<Op>, flush: bool) -> Ack {
        let (tried, rx) = oneshot::channel();
        self.queue(Batch {
            ops,
            keep: false,
            flush,
            logged: false,
            tried: Some(tried),
            saved: None,
        });
        rx
    }

    fn queue(&self, b: Batch) {
        if let Err(e) = self.tx.send(b) {
            error!("storage thread is gone; state change not persisted");
            e.0.finish(Err("storage thread is gone".into()));
        }
    }
}

fn run(storage: Storage, rx: std_mpsc::Receiver<Batch>) {
    let mut w = Writer {
        storage,
        unsaved: Vec::new(),
        retry_at: Instant::now(),
        down: None,
    };
    loop {
        let first = if w.unsaved.is_empty() {
            match rx.recv() {
                Ok(b) => Some(b),
                Err(_) => break,
            }
        } else {
            match rx.recv_timeout(w.retry_at.saturating_duration_since(Instant::now())) {
                Ok(b) => Some(b),
                Err(std_mpsc::RecvTimeoutError::Timeout) => None,
                Err(std_mpsc::RecvTimeoutError::Disconnected) => break,
            }
        };
        let mut batches: Vec<Batch> = first.into_iter().collect();
        while !batches.is_empty() && batches.len() < MAX_GROUP {
            match rx.try_recv() {
                Ok(b) => batches.push(b),
                Err(_) => break,
            }
        }
        // Someone waiting for an answer deserves a real attempt now;
        // everything else can wait for the next retry.
        let due = Instant::now() >= w.retry_at;
        if due || batches.iter().any(|b| !b.keep) {
            w.retry(due);
        }
        w.write(batches);
    }
    w.retry(true);
    if !w.unsaved.is_empty() {
        error!(
            batches = w.unsaved.len(),
            "stopping with state changes that could not be saved; the tasks they \
             belong to run again after a restart"
        );
        for b in w.unsaved {
            b.finish(Err("not saved before the coordinator stopped".into()));
        }
    }
}

/// Writes batches in the order they were sent, per job: a batch is never
/// committed while an earlier one of the same job is unsaved. So a job's
/// finish mark can never be on disk without all of its results.
struct Writer {
    storage: Storage,
    /// Kept batches that failed, oldest first.
    unsaved: Vec<Batch>,
    retry_at: Instant,
    /// Why storage as a whole refused the last write, if it did.
    down: Option<String>,
}

enum Outcome {
    Committed,
    /// This batch cannot be written (now); others may well be.
    Failed(String),
    /// Nothing can be written now (locked, full, broken).
    Down(String),
}

/// Commits `ops` in one transaction, remembering in `down` whether storage
/// works at all.
fn try_apply<'a>(
    storage: &mut Storage,
    down: &mut Option<String>,
    ops: impl IntoIterator<Item = &'a Op>,
) -> Outcome {
    let e = match storage.apply(ops) {
        Ok(()) => {
            *down = None;
            return Outcome::Committed;
        }
        Err(e) => e,
    };
    let msg = format!("{e:#}");
    if crate::storage::is_unavailable(&e) {
        *down = Some(msg.clone());
        Outcome::Down(msg)
    } else {
        *down = None;
        Outcome::Failed(msg)
    }
}

impl Writer {
    /// Tries to save what failed earlier. Changes that fail for reasons of
    /// their own are only tried one by one if `each` is set.
    fn retry(&mut self, each: bool) {
        if self.unsaved.is_empty() {
            return;
        }
        let mut saved = 0;
        while !self.unsaved.is_empty() {
            // In groups: a nearly full disk may have room for some of them.
            let n = self.unsaved.len().min(MAX_GROUP);
            let group = self.unsaved[..n].iter().flat_map(|b| &b.ops);
            match try_apply(&mut self.storage, &mut self.down, group) {
                Outcome::Committed => {
                    saved += n;
                    self.unsaved.drain(..n).for_each(Batch::committed);
                }
                Outcome::Down(_) => break,
                Outcome::Failed(_) => {
                    if !each {
                        // Leaves `retry_at` alone, or a steady stream of
                        // requests would put off trying them one by one.
                        return;
                    }
                    let batches = std::mem::take(&mut self.unsaved);
                    self.write_each(batches);
                    break;
                }
            }
        }
        if saved > 0 {
            info!(
                batches = saved,
                "storage works again; earlier state changes are saved"
            );
        }
        self.retry_at = Instant::now() + RETRY_INTERVAL;
    }

    fn write(&mut self, batches: Vec<Batch>) {
        if batches.is_empty() {
            return;
        }
        // The common case: everything in one transaction.
        if self.unsaved.is_empty() {
            let all = batches.iter().flat_map(|b| &b.ops);
            match try_apply(&mut self.storage, &mut self.down, all) {
                Outcome::Committed => {
                    batches.into_iter().for_each(Batch::committed);
                    return;
                }
                // One bad op must not discard unrelated transitions.
                Outcome::Failed(_) => {
                    warn!("group commit failed; retrying batches individually");
                }
                Outcome::Down(e) => error!("storage refuses writes: {e}"),
            }
        }
        self.write_each(batches);
    }

    /// Commits each batch on its own. Kept batches that fail, or that follow
    /// an unsaved one of the same job, end up in `unsaved`.
    fn write_each(&mut self, batches: Vec<Batch>) {
        let mut behind: HashSet<JobId> = self.unsaved.iter().flat_map(Batch::jobs).collect();
        for mut b in batches {
            let r = if let Some(e) = &self.down {
                Err(e.clone())
            } else if b.touches(&behind) {
                Err("an earlier change of the same job is not saved yet".to_string())
            } else if b.flush && !self.unsaved.is_empty() {
                Err("earlier state changes are not saved".to_string())
            } else {
                self.write_one(&mut b)
            };
            match r {
                Ok(()) => b.committed(),
                Err(e) if b.keep => {
                    behind.extend(b.jobs());
                    if let Some(t) = b.tried.take() {
                        let _ = t.send(Err(e));
                    }
                    if self.unsaved.is_empty() {
                        self.retry_at = Instant::now() + RETRY_INTERVAL;
                    }
                    self.unsaved.push(b);
                }
                Err(e) => b.finish(Err(e)),
            }
        }
    }

    fn write_one(&mut self, b: &mut Batch) -> Result<(), String> {
        let e = match try_apply(&mut self.storage, &mut self.down, &b.ops) {
            Outcome::Committed => return Ok(()),
            Outcome::Down(e) => return Err(e),
            Outcome::Failed(e) => e,
        };
        if !std::mem::replace(&mut b.logged, true) {
            error!("failed to persist state change: {e}");
        }
        if !b.keep {
            return Err(e);
        }
        // Rows of a job that is not in the database can never be written.
        // Give up on those, not on the rest of the batch.
        let storage = &self.storage;
        let before = b.ops.len();
        b.ops.retain(|op| {
            op.job_id()
                .is_none_or(|j| storage.has_job(j).unwrap_or(true))
        });
        if b.ops.len() == before {
            return Err(e);
        }
        if let Some(t) = b.saved.take() {
            let _ = t.send(Err(e));
        }
        match try_apply(&mut self.storage, &mut self.down, &b.ops) {
            Outcome::Committed => Ok(()),
            Outcome::Failed(e) | Outcome::Down(e) => Err(e),
        }
    }
}

pub fn to_stored(s: TaskStatus) -> StoredStatus {
    match s {
        TaskStatus::Pending => StoredStatus::Pending,
        TaskStatus::Running => StoredStatus::Running,
        TaskStatus::Succeeded => StoredStatus::Succeeded,
        TaskStatus::Failed => StoredStatus::Failed,
        TaskStatus::Cancelled => StoredStatus::Cancelled,
    }
}

pub fn from_stored(s: StoredStatus) -> TaskStatus {
    match s {
        StoredStatus::Pending => TaskStatus::Pending,
        StoredStatus::Running => TaskStatus::Running,
        StoredStatus::Succeeded => TaskStatus::Succeeded,
        StoredStatus::Failed => TaskStatus::Failed,
        StoredStatus::Cancelled => TaskStatus::Cancelled,
    }
}

/// Row describing one task's current durable state.
pub fn task_op(job: &Job, slot: usize) -> Op {
    let t = &job.tasks[slot];
    // A running batch task is persisted as pending: on restart it must run
    // again. A running service replica is persisted as running, so a
    // coordinator restart can count the restart it causes (see
    // `Scheduler::restore_job`).
    let status = match t.status {
        TaskStatus::Running if job.spec.service.is_none() => StoredStatus::Pending,
        s => to_stored(s),
    };
    Op::UpsertTask {
        job_id: job.id,
        slot: slot as u64,
        status,
        attempts: t.attempts,
        losses: t.losses,
        last_json: t
            .last
            .as_ref()
            .and_then(|r| serde_json::to_string(r.as_ref()).ok()),
    }
}

/// [`task_op`] for a dispatch that ended without its process ever starting.
/// If the job was cancelled meanwhile the task is stored as pending, not
/// cancelled: should the cancel itself turn out not to be stored, [`restore`]
/// then starts the replica without counting a restart. With the cancel
/// stored, a pending task restores as cancelled anyway.
pub fn unstarted_task_op(job: &Job, slot: usize) -> Op {
    let mut op = task_op(job, slot);
    if let Op::UpsertTask { status, .. } = &mut op {
        if *status == StoredStatus::Cancelled {
            *status = StoredStatus::Pending;
        }
    }
    op
}

/// Status to restore a stored task with. Tasks are only ever cancelled with
/// their job, so a cancelled task in a job without a cancel mark is one that
/// a cancel stopped whose own commit failed (the client was told so). That
/// cancel does not survive the restart, so the task was merely interrupted:
/// like a running one it runs again, and for a service replica that counts
/// as a restart.
///
/// A job with a finish mark is left alone: up to 1.4.0 such a job could
/// finish with the task still cancelled, and an outcome reported as durable
/// must not change.
fn restored_status(stored: StoredStatus, cancelled: bool, finished: bool) -> TaskStatus {
    match from_stored(stored) {
        TaskStatus::Cancelled if !cancelled && !finished => TaskStatus::Running,
        s => s,
    }
}

/// Tracks what must be on disk before a finished job is reported with
/// `JobView.durable = true`:
///
/// 1. its finish mark. `sent` means the `MarkFinished` op was queued (so it
///    is written once), `durable` that it has committed. The storage thread
///    never commits it before an earlier change of the same job, so every
///    result of the job is committed too;
/// 2. the outputs of its accepted results, which are published after the
///    commit (`publishing` counts those still under way).
#[derive(Default)]
pub struct FinishMarks {
    sent: HashSet<JobId>,
    durable: HashSet<JobId>,
    publishing: HashMap<JobId, usize>,
}

impl FinishMarks {
    /// Appends a `MarkFinished` op if `job` just finished. Returns true if
    /// it did: the caller must then queue `ops` with
    /// [`Persister::send_kept`] or [`Persister::send_acked`] and call
    /// [`Self::mark_durable`] once they are committed.
    pub fn check(&mut self, job: &Job, ops: &mut Vec<Op>) -> bool {
        if job.is_finished() && self.sent.insert(job.id) {
            ops.push(Op::MarkFinished {
                id: job.id,
                finished_ms: job
                    .finished_unix_ms
                    .unwrap_or_else(crate::scheduler::now_unix_ms),
            });
            return true;
        }
        false
    }

    /// The finish mark of `id` has committed. Ignored if no mark was sent
    /// (e.g. the job was garbage-collected while the commit was in flight).
    pub fn mark_durable(&mut self, id: JobId) {
        if self.sent.contains(&id) {
            self.durable.insert(id);
        }
    }

    /// Like [`Self::check`] for a job that is being cancelled, but repeats a
    /// mark that has not committed: it may have been sent with an earlier
    /// cancel that failed, and is then gone. (Only a cancel may repeat it.
    /// The mark without the cancel would make a lost cancel permanent.)
    pub fn check_cancel(&mut self, job: &Job, ops: &mut Vec<Op>) -> bool {
        if !self.durable.contains(&job.id) {
            self.sent.remove(&job.id);
        }
        self.check(job, ops)
    }

    /// Outputs of `id` are about to be published.
    pub fn publication_started(&mut self, id: JobId) {
        *self.publishing.entry(id).or_default() += 1;
    }

    /// One publication of `id` is over.
    pub fn publication_ended(&mut self, id: JobId) {
        if let Some(n) = self.publishing.get_mut(&id) {
            *n -= 1;
            if *n == 0 {
                self.publishing.remove(&id);
            }
        }
    }

    /// Is the finish mark of `id` committed?
    pub fn is_marked(&self, id: JobId) -> bool {
        self.durable.contains(&id)
    }

    /// Is the finish mark of `id` committed, and are its outputs published?
    pub fn is_durable(&self, id: JobId) -> bool {
        self.durable.contains(&id) && !self.publishing.contains_key(&id)
    }

    /// Forgets a deleted job (its publications still end on their own).
    pub fn forget(&mut self, id: JobId) {
        self.sent.remove(&id);
        self.durable.remove(&id);
    }
}

/// Rebuilds the scheduler from storage. Returns it plus the finish marks
/// already on disk. Jobs that cannot be decoded are skipped with an error log
/// rather than preventing the coordinator from starting.
pub fn restore(storage: &Storage, epoch: u64) -> Result<(Scheduler, FinishMarks)> {
    let jobs = storage.load_all()?;
    let max_id = jobs.iter().map(|j| j.id).max().unwrap_or(0);
    // The counter is persisted on every submit, so ids stay unique even after
    // garbage collection has deleted the jobs that used them.
    let stored_next = match storage.get_meta(NEXT_JOB_KEY)? {
        Some(v) => v
            .parse::<u64>()
            .with_context(|| format!("meta {NEXT_JOB_KEY} = {v:?} is not a number"))?,
        None => 1,
    };
    let next_job = stored_next.max(max_id + 1);
    let next_lease = (epoch << LEASE_EPOCH_SHIFT).max(1);
    let mut sched = Scheduler::with_seeds(next_job, next_lease);
    let mut marks = FinishMarks::default();

    for stored in jobs {
        let restored = (|| -> Result<()> {
            let spec: JobSpec = stored.spec()?;
            let mut tasks = Vec::with_capacity(stored.tasks.len());
            for t in &stored.tasks {
                tasks.push(RestoredTask {
                    slot: t.slot as usize,
                    status: restored_status(
                        t.status,
                        stored.cancelled,
                        stored.finished_ms.is_some(),
                    ),
                    attempts: t.attempts,
                    losses: t.losses,
                    last: t.last::<TaskResult>()?,
                });
            }
            sched
                .restore_job_with_reason(
                    stored.id,
                    spec,
                    stored.created_ms,
                    stored.cancelled,
                    stored.cancel_reason.clone(),
                    tasks,
                )
                .map_err(anyhow::Error::msg)?;
            // Up to 1.4.1 a finish mark could be saved although a result was
            // not. Such a job is not finished: the task runs again, and the
            // job gets a new mark after that.
            let finished = sched.job(stored.id).is_some_and(Job::is_finished);
            if stored.finished_ms.is_some() && !finished {
                warn!(
                    job = stored.id,
                    "job was marked finished but results are missing; running those tasks again"
                );
            }
            if let Some(ms) = stored.finished_ms.filter(|_| finished) {
                sched.set_finished_unix_ms(stored.id, ms);
                // Read back from disk, so already committed.
                marks.sent.insert(stored.id);
                marks.durable.insert(stored.id);
            }
            Ok(())
        })();
        if let Err(e) = restored {
            error!(
                job = stored.id,
                "skipping job that could not be restored: {e:#}"
            );
        }
    }
    Ok((sched, marks))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::NodeInfo;

    fn spec(n: i64) -> JobSpec {
        serde_json::from_value(serde_json::json!({
            "name": "t", "command": "echo {i}", "start": 1, "end": n
        }))
        .unwrap()
    }

    fn node() -> NodeInfo {
        NodeInfo {
            name: "w".into(),
            os: "t".into(),
            arch: "t".into(),
            cpus: 4,
            slots: 4,
            mem_mb: 0,
            tags: vec![],
            features: vec![],
            gpus: vec![],
            cpu_model: None,
            broker: None,
        }
    }

    #[test]
    fn status_mapping_roundtrips() {
        for s in [
            TaskStatus::Pending,
            TaskStatus::Running,
            TaskStatus::Succeeded,
            TaskStatus::Failed,
            TaskStatus::Cancelled,
        ] {
            assert_eq!(from_stored(to_stored(s)), s);
        }
    }

    #[test]
    fn restart_preserves_results_and_requeues_running_work() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        {
            let mut st = Storage::open(&path).unwrap();
            let epoch = st.bump_epoch().unwrap();
            let (mut s, mut marks) = restore(&st, epoch).unwrap();
            let (id, _) = s.submit(spec(3)).unwrap();
            let mut ops = vec![Op::insert_job_spec(id, &s.job(id).unwrap().spec, 1).unwrap()];
            s.add_worker(1, node());
            let a = s.schedule();
            assert_eq!(a.len(), 3);
            // Task 0 succeeds; tasks 1 and 2 are running when we "crash".
            let r = TaskResult {
                job: id,
                slot: 0,
                index: 1,
                attempt: 1,
                lease: a[0].task.lease,
                worker: "w".into(),
                success: true,
                exit_code: Some(0),
                duration_ms: 1,
                stdout_tail: "ok".into(),
                stderr_tail: String::new(),
                error: None,
                outputs: None,
                started: None,
                usage: None,
            };
            assert!(s.complete(1, r).is_accepted());
            let job = s.job(id).unwrap();
            ops.push(task_op(job, 0));
            ops.push(task_op(job, 1));
            marks.check(job, &mut ops);
            st.apply(&ops).unwrap();
        }
        let mut st = Storage::open(&path).unwrap();
        let epoch = st.bump_epoch().unwrap();
        assert_eq!(epoch, 2);
        let (mut s, _) = restore(&st, epoch).unwrap();
        let job = s.job(1).unwrap();
        assert_eq!(job.tasks[0].status, TaskStatus::Succeeded);
        assert_eq!(
            job.tasks[0].last.as_ref().unwrap().stdout_tail,
            "ok",
            "committed output survives restart"
        );
        assert_eq!(job.tasks[1].status, TaskStatus::Pending);
        assert_eq!(job.tasks[2].status, TaskStatus::Pending);
        // New ids never collide with the previous incarnation.
        let (id2, _) = s.submit(spec(1)).unwrap();
        assert_eq!(id2, 2);
        s.add_worker(7, node());
        let a = s.schedule();
        assert!(a.iter().all(|x| x.task.lease >= 2 << LEASE_EPOCH_SHIFT));
    }

    #[test]
    fn job_ids_are_not_reused_after_gc_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        {
            let mut st = Storage::open(&path).unwrap();
            // Jobs 1..=3 were submitted, then all deleted by GC.
            for id in 1..=3 {
                st.apply(&[
                    Op::insert_job_spec(id, &spec(1), 1).unwrap(),
                    Op::SetMeta {
                        key: NEXT_JOB_KEY.into(),
                        value: (id + 1).to_string(),
                    },
                ])
                .unwrap();
            }
            for id in 1..=3 {
                st.delete_job(id).unwrap();
            }
        }
        let st = Storage::open(&path).unwrap();
        let (mut s, _) = restore(&st, 2).unwrap();
        assert_eq!(s.jobs().count(), 0);
        let (id, _) = s.submit(spec(1)).unwrap();
        assert_eq!(id, 4, "a deleted job's id must never be handed out again");
    }

    #[test]
    fn cancelled_and_finished_jobs_restore_as_such() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        {
            let mut st = Storage::open(&path).unwrap();
            st.apply(&[
                Op::insert_job_spec(1, &spec(5), 10).unwrap(),
                Op::MarkCancelled {
                    id: 1,
                    reason: None,
                },
                Op::MarkFinished {
                    id: 1,
                    finished_ms: 20,
                },
            ])
            .unwrap();
        }
        let st = Storage::open(&path).unwrap();
        let (s, _) = restore(&st, 3).unwrap();
        let v = s.job(1).unwrap().view();
        assert_eq!((v.cancelled, v.finished), (5, true));
        assert_eq!(s.job(1).unwrap().finished_unix_ms, Some(20));
    }

    fn task(slot: u64, status: StoredStatus) -> Op {
        Op::UpsertTask {
            job_id: 1,
            slot,
            status,
            attempts: 0,
            losses: 0,
            last_json: None,
        }
    }

    fn restored(ops: &[Op]) -> Scheduler {
        let dir = tempfile::tempdir().unwrap();
        let mut st = Storage::open(&dir.path().join("s.db")).unwrap();
        st.apply(ops).unwrap();
        restore(&st, 2).unwrap().0
    }

    /// A cancel whose commit failed leaves tasks it stopped stored as
    /// cancelled in a job that is not (1.4.0 and earlier wrote the same
    /// rows). They run again; finished tasks keep their outcome.
    #[test]
    fn tasks_of_a_cancel_that_was_not_stored_run_again() {
        let job = Op::insert_job_spec(1, &spec(3), 1).unwrap();
        let rows = [
            task(0, StoredStatus::Succeeded),
            task(1, StoredStatus::Cancelled),
        ];
        let mut ops = vec![job];
        ops.extend(rows);
        let v = restored(&ops).job(1).unwrap().view();
        assert_eq!((v.succeeded, v.pending, v.cancelled), (1, 2, 0));
        assert_eq!(v.restarts, 0);

        // With the cancel stored, everything unfinished stays cancelled.
        ops.push(Op::MarkCancelled {
            id: 1,
            reason: None,
        });
        let v = restored(&ops).job(1).unwrap().view();
        assert_eq!((v.succeeded, v.pending, v.cancelled), (1, 0, 2));
        ops.pop();

        // Finished under 1.4.0 with the task still cancelled: that outcome
        // was reported as durable, so it stands.
        ops.push(task(2, StoredStatus::Succeeded));
        ops.push(Op::MarkFinished {
            id: 1,
            finished_ms: 5,
        });
        let v = restored(&ops).job(1).unwrap().view();
        assert_eq!((v.succeeded, v.pending, v.cancelled), (2, 0, 1));
        assert!(v.finished);
    }

    /// The same for a service: a replica that ran counts a restart (as
    /// `restarts` never undercounts), one that never started does not.
    #[test]
    fn service_replicas_of_a_cancel_that_was_not_stored_run_again() {
        let service: JobSpec = serde_json::from_value(serde_json::json!({
            "name": "s", "command": "serve", "start": 1, "end": 1, "service": {}
        }))
        .unwrap();
        let mut s = Scheduler::new();
        let (id, _) = s.submit(service.clone()).unwrap();
        let mut n = node();
        n.features = vec![crate::protocol::features::SERVICES.into()];
        s.add_worker(1, n);
        assert_eq!(s.schedule().len(), 1);
        s.cancel(id).unwrap();
        let j = s.job(id).unwrap();

        for (op, restarts) in [(task_op(j, 0), 1), (unstarted_task_op(j, 0), 0)] {
            let mut ops = vec![Op::insert_job_spec(1, &service, 1).unwrap(), op];
            let v = restored(&ops).job(1).unwrap().view();
            assert_eq!((v.pending, v.cancelled, v.restarts), (1, 0, restarts));
            ops.push(Op::MarkCancelled {
                id: 1,
                reason: None,
            });
            let v = restored(&ops).job(1).unwrap().view();
            assert_eq!((v.pending, v.cancelled, v.restarts), (0, 1, 0));
        }
    }

    /// Review 1.2: a cancel reason is stored with the cancel, so it
    /// survives a restart after retention deleted the dependency it came
    /// from, and for an `inputs_from` staging failure (nothing to re-derive
    /// it from). A cancelled job without a stored reason still gets one
    /// re-derived from a retained failed dependency.
    #[test]
    fn stored_cancel_reasons_survive_restart_without_their_dependency() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        let mut after = spec(1);
        after.after = vec![1];
        {
            let mut st = Storage::open(&path).unwrap();
            st.apply(&[
                // Job 1 failed and was deleted by retention later.
                Op::insert_job_spec(1, &spec(1), 1).unwrap(),
                Op::insert_job_spec(2, &after, 1).unwrap(),
                Op::MarkCancelled {
                    id: 2,
                    reason: Some("dependency job 1 failed (1 of 1 tasks failed)".into()),
                },
                Op::MarkFinished {
                    id: 2,
                    finished_ms: 5,
                },
                Op::insert_job_spec(3, &after, 1).unwrap(),
                Op::MarkCancelled {
                    id: 3,
                    reason: Some("cannot stage the outputs of its dependencies: x".into()),
                },
                Op::MarkFinished {
                    id: 3,
                    finished_ms: 5,
                },
                Op::DeleteJob { id: 1 },
            ])
            .unwrap();
        }
        let st = Storage::open(&path).unwrap();
        let (mut s, _) = restore(&st, 2).unwrap();
        assert_eq!(
            s.job(2).unwrap().view().cancel_reason.as_deref(),
            Some("dependency job 1 failed (1 of 1 tasks failed)")
        );
        assert_eq!(
            s.job(3).unwrap().cancel_reason.as_deref(),
            Some("cannot stage the outputs of its dependencies: x")
        );
        assert!(
            s.take_events().is_empty(),
            "finished jobs are not re-decided"
        );
    }

    #[test]
    fn finish_marks_become_durable_only_after_commit() {
        let mut s = Scheduler::new();
        let (id, _) = s.submit(spec(1)).unwrap();
        let mut marks = FinishMarks::default();
        let mut ops = Vec::new();
        assert!(!marks.check(s.job(id).unwrap(), &mut ops), "not finished");
        assert!(ops.is_empty());

        s.cancel(id).unwrap(); // finishes the job
        assert!(marks.check(s.job(id).unwrap(), &mut ops));
        assert!(matches!(ops[..], [Op::MarkFinished { id: i, .. }] if i == id));
        assert!(!marks.is_durable(id), "queued is not durable");
        assert!(!marks.check(s.job(id).unwrap(), &mut ops), "written once");
        assert_eq!(ops.len(), 1);

        marks.mark_durable(id);
        assert!(marks.is_durable(id));
        marks.forget(id);
        assert!(!marks.is_durable(id));
        // A commit that resolves after GC forgot the job is ignored.
        marks.mark_durable(id);
        assert!(!marks.is_durable(id));
        marks.mark_durable(12345);
        assert!(!marks.is_durable(12345));
    }

    #[test]
    fn restored_finished_jobs_are_durable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        {
            let mut st = Storage::open(&path).unwrap();
            st.apply(&[
                Op::insert_job_spec(1, &spec(1), 10).unwrap(),
                Op::MarkCancelled {
                    id: 1,
                    reason: None,
                },
                Op::MarkFinished {
                    id: 1,
                    finished_ms: 20,
                },
                Op::insert_job_spec(2, &spec(1), 10).unwrap(),
            ])
            .unwrap();
        }
        let st = Storage::open(&path).unwrap();
        let (_, marks) = restore(&st, 2).unwrap();
        assert!(marks.is_durable(1));
        assert!(!marks.is_durable(2));
    }

    #[test]
    fn persister_acks_after_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        let p = Persister::spawn(Storage::open(&path).unwrap()).unwrap();
        let ack = p.send_acked(vec![Op::insert_job_spec(4, &spec(2), 1).unwrap()]);
        ack.blocking_recv().unwrap().unwrap();
        // A failing batch is reported, and later batches still commit.
        let bad = p.send_acked(vec![Op::MarkFinished {
            id: 99,
            finished_ms: 1,
        }]);
        assert!(bad.blocking_recv().unwrap().is_err());
        let ok = p.send_acked(vec![Op::MarkCancelled {
            id: 4,
            reason: None,
        }]);
        ok.blocking_recv().unwrap().unwrap();
        let st = Storage::open(&path).unwrap();
        let jobs = st.load_all().unwrap();
        assert_eq!(jobs.len(), 1);
        assert!(jobs[0].cancelled);
    }

    fn result(job_id: JobId, slot: u64, output: &str) -> Op {
        Op::UpsertTask {
            job_id,
            slot,
            status: StoredStatus::Succeeded,
            attempts: 0,
            losses: 0,
            last_json: Some(format!("\"{output}\"")),
        }
    }

    /// Job 1 has a change that can never be saved, job 2 was only caught by
    /// a lock. Client requests keep arriving faster than the retry interval.
    #[test]
    fn steady_requests_do_not_put_off_retries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        let mut st = Storage::open(&path).unwrap();
        for id in [1, 2] {
            st.apply(&[Op::insert_job_spec(id, &spec(2), 1).unwrap()])
                .unwrap();
        }
        let p = Persister::spawn(st).unwrap();
        let other = rusqlite::Connection::open(&path).unwrap();
        other.busy_timeout(Duration::from_secs(10)).unwrap();
        other
            .execute_batch(
                "CREATE TRIGGER t BEFORE INSERT ON tasks WHEN NEW.job_id = 1
                 BEGIN SELECT RAISE(ABORT, 'injected'); END;
                 BEGIN IMMEDIATE;",
            )
            .unwrap();
        let _bad = p.send_kept(vec![result(1, 0, "x")]);
        let mut good = p.send_kept(vec![result(2, 0, "x")]);
        // Longer than a commit waits for a lock.
        thread::sleep(Duration::from_millis(5500));
        other.execute_batch("ROLLBACK").unwrap();
        let start = Instant::now();
        while good.saved.try_recv().is_err() {
            assert!(start.elapsed() < Duration::from_secs(10), "never saved");
            let ack = p.send_acked(vec![Op::SetMeta {
                key: "k".into(),
                value: "v".into(),
            }]);
            ack.blocking_recv().unwrap().unwrap();
            thread::sleep(Duration::from_millis(200));
        }
    }

    /// A damaged page stops the writes that touch it, not all of them, and
    /// the error a client gets does not quote another job's output.
    #[test]
    fn a_damaged_page_stops_only_its_own_job() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        let long = |mark: &str| format!("{mark}{}", "z".repeat(400));
        {
            let mut st = Storage::open(&path).unwrap();
            let mut ops: Vec<Op> = (1..=2)
                .map(|i| Op::insert_job_spec(i, &spec(400), 1).unwrap())
                .collect();
            ops.extend((0..300).map(|s| result(1, s, &long("JOB1MARK"))));
            ops.extend((0..300).map(|s| result(2, s, &long("JOB2MARK"))));
            st.apply(&ops).unwrap();
        }
        let c = rusqlite::Connection::open(&path).unwrap();
        let size: u32 = c.query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
        let size = size as usize;
        c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();
        drop(c);
        let mut bytes = std::fs::read(&path).unwrap();
        let page = bytes
            .chunks(size)
            // A leaf of the index: an inner page would affect job 2 as well.
            .position(|p| p[0] == 0x0a && p.windows(8).any(|w| w == b"JOB1MARK"))
            .unwrap();
        bytes[page * size] = 0x55;
        std::fs::write(&path, &bytes).unwrap();
        let p = Persister::spawn(Storage::open(&path).unwrap()).unwrap();
        let bad = p.send_kept((0..300).map(|s| result(1, s, "SECRET")).collect());
        let e = bad.tried.blocking_recv().unwrap().unwrap_err();
        assert!(!e.contains("SECRET"), "{e}");
        for id in 10..13 {
            let good = p.send_kept(vec![result(2, id, "new")]);
            let submit = p.send_acked(vec![Op::insert_job_spec(id, &spec(1), 1).unwrap()]);
            good.tried.blocking_recv().unwrap().unwrap();
            submit.blocking_recv().unwrap().unwrap();
        }
    }

    /// Random batches, faults and retries against the real database. After
    /// every step the database holds exactly the batches that were
    /// committed, whole and in order per job, and no kept batch is lost.
    mod random_faults {
        use super::*;
        use proptest::prelude::*;
        use std::collections::BTreeMap;

        const JOBS: u64 = 3;

        #[derive(Debug, Clone, Copy)]
        enum Change {
            Result(JobId, u64),
            Finish(JobId),
            Cancel(JobId),
            Delete(JobId),
        }

        #[derive(Debug, Clone, Copy, PartialEq)]
        enum How {
            Kept,
            Acked,
            Flush,
        }

        #[derive(Debug, Clone)]
        enum Step {
            Write(Vec<(How, Vec<Change>)>),
            Retry(bool),
            /// Writes of this job to `tasks` (or its finish marks) fail.
            Block(JobId, bool),
            Unblock,
            /// The whole database refuses writes.
            Down(bool),
        }

        fn change() -> impl Strategy<Value = Change> {
            let id = 1..=JOBS;
            prop_oneof![
                12 => (id.clone(), 0u64..3).prop_map(|(j, s)| Change::Result(j, s)),
                4 => id.clone().prop_map(Change::Finish),
                2 => id.prop_map(Change::Cancel),
            ]
        }

        fn step() -> impl Strategy<Value = Step> {
            let how = prop_oneof![
                5 => Just(How::Kept),
                2 => Just(How::Acked),
                1 => Just(How::Flush),
            ];
            // As in the coordinator, deletes are kept and never share a batch
            // with other changes.
            let batch = prop_oneof![
                12 => (how, proptest::collection::vec(change(), 0..4)),
                1 => proptest::collection::vec((1..=JOBS).prop_map(Change::Delete), 1..3)
                    .prop_map(|c| (How::Kept, c)),
            ];
            prop_oneof![
                8 => proptest::collection::vec(batch, 1..5).prop_map(Step::Write),
                3 => any::<bool>().prop_map(Step::Retry),
                2 => (1..=JOBS, any::<bool>()).prop_map(|(j, r)| Step::Block(j, r)),
                1 => Just(Step::Unblock),
                2 => any::<bool>().prop_map(Step::Down),
            ]
        }

        struct Sent {
            how: How,
            changes: Vec<Change>,
            tried: Ack,
            saved: Option<Ack>,
            /// Last answer of `tried` and `saved`.
            answers: [Option<bool>; 2],
        }

        /// What the database holds per job: cancelled, finish mark, results.
        type Rows = BTreeMap<JobId, (bool, Option<u64>, BTreeMap<u64, u32>)>;

        struct H {
            w: Writer,
            sent: Vec<Sent>,
        }

        fn job_of(c: &Change) -> JobId {
            match *c {
                Change::Result(j, _) | Change::Finish(j) | Change::Cancel(j) => j,
                Change::Delete(j) => j,
            }
        }

        impl H {
            /// Every batch also writes a row of its own, which tells whether
            /// it was committed, and stamps its number on what it changes.
            fn batch(&mut self, how: How, changes: Vec<Change>) -> Batch {
                let n = self.sent.len() as u32;
                let mut ops: Vec<Op> = changes
                    .iter()
                    .map(|c| match *c {
                        Change::Result(job_id, slot) => Op::UpsertTask {
                            job_id,
                            slot,
                            status: StoredStatus::Succeeded,
                            attempts: n,
                            losses: 0,
                            last_json: None,
                        },
                        Change::Finish(id) => Op::MarkFinished {
                            id,
                            finished_ms: u64::from(n),
                        },
                        Change::Cancel(id) => Op::MarkCancelled { id, reason: None },
                        Change::Delete(id) => Op::DeleteJob { id },
                    })
                    .collect();
                ops.push(Op::SetMeta {
                    key: format!("batch{n}"),
                    value: String::new(),
                });
                let (tried_tx, tried) = oneshot::channel();
                let (saved_tx, saved) = oneshot::channel();
                let kept = how == How::Kept;
                self.sent.push(Sent {
                    how,
                    changes,
                    tried,
                    saved: kept.then_some(saved),
                    answers: [None; 2],
                });
                Batch {
                    ops,
                    keep: kept,
                    flush: how == How::Flush,
                    logged: false,
                    tried: Some(tried_tx),
                    saved: kept.then_some(saved_tx),
                }
            }

            /// Runs `s` even while the database refuses writes.
            fn sql(&self, s: &str) {
                let c = self.w.storage.conn();
                let down: bool = c.query_row("PRAGMA query_only", [], |r| r.get(0)).unwrap();
                self.down(false);
                c.execute_batch(s).unwrap();
                self.down(down);
            }

            fn apply(&mut self, step: Step) {
                match step {
                    Step::Write(batches) => {
                        let first = self.sent.len();
                        let batches = batches
                            .into_iter()
                            .map(|(how, c)| self.batch(how, c))
                            .collect();
                        self.w.write(batches);
                        self.answers();
                        for s in &self.sent[first..] {
                            assert!(s.answers[0].is_some(), "no answer: {:?}", s.changes);
                        }
                    }
                    Step::Retry(each) => self.w.retry(each),
                    Step::Block(j, results) => {
                        let on = if results {
                            format!("INSERT ON tasks WHEN NEW.job_id = {j}")
                        } else {
                            format!("UPDATE OF finished_ms ON jobs WHEN NEW.id = {j}")
                        };
                        self.sql(&format!(
                            "CREATE TRIGGER IF NOT EXISTS b{j}{results} BEFORE {on}
                             BEGIN SELECT RAISE(ABORT, 'injected'); END;"
                        ));
                    }
                    Step::Unblock => self.unblock(),
                    Step::Down(on) => self.down(on),
                }
                self.answers();
                self.check();
            }

            fn down(&self, on: bool) {
                let c = self.w.storage.conn();
                c.pragma_update(None, "query_only", on).unwrap();
            }

            fn unblock(&self) {
                for j in 1..=JOBS {
                    self.sql(&format!(
                        "DROP TRIGGER IF EXISTS b{j}true; DROP TRIGGER IF EXISTS b{j}false;"
                    ));
                }
            }

            fn answers(&mut self) {
                for s in &mut self.sent {
                    if let Ok(r) = s.tried.try_recv() {
                        s.answers[0] = Some(r.is_ok());
                    }
                    if let Some(Ok(r)) = s.saved.as_mut().map(Ack::try_recv) {
                        s.answers[1] = Some(r.is_ok());
                    }
                }
            }

            fn check(&self) {
                let committed: Vec<bool> = (0..self.sent.len())
                    .map(|n| {
                        let v = self.w.storage.get_meta(&format!("batch{n}")).unwrap();
                        v.is_some()
                    })
                    .collect();

                // Exactly the committed batches, in the order they were sent.
                let mut want: Rows = (1..=JOBS).map(|j| (j, Default::default())).collect();
                for (n, s) in self.sent.iter().enumerate().filter(|(n, _)| committed[*n]) {
                    for c in &s.changes {
                        let Some(row) = want.get_mut(&job_of(c)) else {
                            let kept = s.how == How::Kept;
                            assert!(kept, "batch {n} was confirmed although its job is gone");
                            continue;
                        };
                        match *c {
                            Change::Result(_, slot) => {
                                row.2.insert(slot, n as u32);
                            }
                            Change::Finish(_) => row.1 = Some(n as u64),
                            Change::Cancel(_) => row.0 = true,
                            Change::Delete(j) => {
                                want.remove(&j);
                            }
                        }
                    }
                }
                let jobs = self.w.storage.load_all().unwrap();
                let have: Rows = jobs
                    .iter()
                    .map(|j| {
                        let tasks = j.tasks.iter().map(|t| (t.slot, t.attempts)).collect();
                        (j.id, (j.cancelled, j.finished_ms, tasks))
                    })
                    .collect();
                assert_eq!(have, want);

                let waiting: HashSet<&str> = self
                    .w
                    .unsaved
                    .iter()
                    .filter_map(|b| match b.ops.last() {
                        Some(Op::SetMeta { key, .. }) => Some(key.as_str()),
                        _ => None,
                    })
                    .collect();
                let mut behind = HashSet::new();
                for (n, s) in self.sent.iter().enumerate() {
                    // Changes of a deleted job are dropped, so they have no order.
                    let jobs = || {
                        let ids = s.changes.iter().map(job_of);
                        ids.filter(|j| have.contains_key(j))
                    };
                    let kept = s.how == How::Kept;
                    assert_eq!(
                        waiting.contains(format!("batch{n}").as_str()),
                        kept && !committed[n],
                        "batch {n} is lost, or saved and still waiting"
                    );
                    if committed[n] {
                        assert!(
                            !jobs().any(|j| behind.contains(&j)),
                            "batch {n} overtook an earlier one of the same job"
                        );
                    } else if kept {
                        behind.extend(jobs());
                    }
                    if s.how == How::Flush && committed[n] {
                        let earlier = (0..n).filter(|&k| self.sent[k].how == How::Kept);
                        for k in earlier {
                            assert!(committed[k], "flush {n} did not wait for batch {k}");
                        }
                    }
                    match (kept, s.answers) {
                        (false, [ok, _]) => assert_eq!(ok, Some(committed[n]), "batch {n}"),
                        (true, [_, Some(true)]) => assert!(committed[n], "batch {n}"),
                        (true, [_, None]) => assert!(!committed[n], "batch {n}: not told"),
                        (true, _) => {}
                    }
                }
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(150))]
            #[test]
            fn database_holds_what_was_confirmed(steps in proptest::collection::vec(step(), 1..40)) {
                let dir = tempfile::tempdir().unwrap();
                let mut storage = Storage::open(&dir.path().join("s.db")).unwrap();
                for id in 1..=JOBS {
                    storage.apply(&[Op::insert_job_spec(id, &spec(3), 1).unwrap()]).unwrap();
                }
                let mut h = H {
                    w: Writer {
                        storage,
                        unsaved: Vec::new(),
                        retry_at: Instant::now(),
                        down: None,
                    },
                    sent: Vec::new(),
                };
                for s in steps {
                    h.apply(s);
                }
                // Once nothing fails any more, one retry saves everything.
                h.down(false);
                h.unblock();
                h.apply(Step::Retry(true));
                prop_assert!(h.w.unsaved.is_empty());
            }
        }
    }
}
