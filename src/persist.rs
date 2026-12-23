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
//!
//! Only state that must survive a restart is stored: job specs, cancel marks
//! (with the reason of a cancel the coordinator decided), finish marks, and task rows that left the initial state. Running tasks are
//! never persisted as running: after a restart their worker connections are
//! gone, so they are pending again (at-least-once execution).

use std::collections::HashSet;
use std::sync::mpsc as std_mpsc;
use std::thread;

use anyhow::{Context, Result};
use tokio::sync::oneshot;
use tracing::{error, warn};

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

pub type Ack = oneshot::Receiver<Result<(), String>>;

struct Batch {
    ops: Vec<Op>,
    ack: Option<oneshot::Sender<Result<(), String>>>,
}

#[derive(Clone)]
pub struct Persister {
    tx: std_mpsc::Sender<Batch>,
}

impl Persister {
    pub fn spawn(storage: Storage) -> Result<Self> {
        let (tx, rx) = std_mpsc::channel::<Batch>();
        thread::Builder::new()
            .name("cmesh-storage".into())
            .spawn(move || run(storage, rx))
            .context("starting storage thread")?;
        Ok(Self { tx })
    }

    /// Queues ops without waiting for the commit.
    pub fn send(&self, ops: Vec<Op>) {
        if !ops.is_empty() && self.tx.send(Batch { ops, ack: None }).is_err() {
            error!("storage thread is gone; state change not persisted");
        }
    }

    /// Queues ops and returns a receiver that resolves once they are durable.
    pub fn send_acked(&self, ops: Vec<Op>) -> Ack {
        let (ack, rx) = oneshot::channel();
        if let Err(e) = self.tx.send(Batch {
            ops,
            ack: Some(ack),
        }) {
            if let Some(ack) = e.0.ack {
                let _ = ack.send(Err("storage thread is gone".into()));
            }
        }
        rx
    }
}

fn run(mut storage: Storage, rx: std_mpsc::Receiver<Batch>) {
    while let Ok(first) = rx.recv() {
        let mut batches = vec![first];
        while batches.len() < MAX_GROUP {
            match rx.try_recv() {
                Ok(b) => batches.push(b),
                Err(_) => break,
            }
        }
        let all: Vec<Op> = batches.iter().flat_map(|b| b.ops.iter().cloned()).collect();
        if storage.apply(&all).is_ok() {
            for b in batches {
                if let Some(ack) = b.ack {
                    let _ = ack.send(Ok(()));
                }
            }
            continue;
        }
        // One bad op must not discard unrelated transitions: retry each
        // batch on its own so only the offending one is lost.
        warn!("group commit failed; retrying batches individually");
        for b in batches {
            let r = storage.apply(&b.ops).map_err(|e| format!("{e:#}"));
            if let Err(e) = &r {
                error!("failed to persist state change: {e}");
            }
            if let Some(ack) = b.ack {
                let _ = ack.send(r);
            }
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

/// Tracks each job's finish mark through two states:
///
/// 1. **sent**: the `MarkFinished` op was queued (so it is written exactly
///    once), and
/// 2. **durable**: the batch holding it has committed. Ops are committed in
///    the order they were queued, so every result of the job queued before
///    the mark is committed too (unless its own batch failed, which is
///    logged).
///
/// Only durable jobs are reported with `JobView.durable = true`.
#[derive(Default)]
pub struct FinishMarks {
    sent: HashSet<JobId>,
    durable: HashSet<JobId>,
}

impl FinishMarks {
    /// Appends a `MarkFinished` op if `job` just finished. Returns true if
    /// it did: the caller must then queue `ops` with
    /// [`Persister::send_acked`] and call [`Self::mark_durable`] once the
    /// commit succeeds.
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

    /// Is the finish mark of `id` committed?
    pub fn is_durable(&self, id: JobId) -> bool {
        self.durable.contains(&id)
    }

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
            if let Some(ms) = stored.finished_ms {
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
}
