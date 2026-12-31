//! The coordinator: accepts workers and clients over TLS, owns the
//! [`Scheduler`], persists every state transition and pushes assignments to
//! workers.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{ReadHalf, WriteHalf};
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};
use tokio::sync::{mpsc, watch, Notify, Semaphore};
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};

use crate::artifacts::{BlobStore, Digest, GlobPattern, StoreConfig};
use crate::hub::{self, Hub, HubConfig, LeaseInfo, Leases, OutputsCheck, Principal, Publication};
use crate::persist::{self, Ack, FinishMarks, Kept, Persister};
use crate::protocol::{
    features, generate_token, read_msg, read_msg_max, send_msg, token_eq, DataPurpose, JobId,
    JobSpec, JobView, Lease, Msg, NodeInfo, TaskStatus, WorkerId, WorkerView, MAX_COLLECT_PATTERNS,
    MAX_HELLO_FRAME, MAX_REQUEST_ID, PROTOCOL_VERSION,
};
use crate::scheduler::{Assignment, Completion, DepEvent, InputsPlan, Scheduler, Unstarted};
use crate::storage::{Op, OpenOptions, Storage};
use crate::tokens::{self, Credential, Registry, TokenRef, WorkerRef};
use crate::transport::{self, ServerIdentity, ServerStream, TlsAcceptor};
use crate::util::AbortOnDrop;

/// Connections allowed to sit in the unauthenticated handshake at once, in
/// total and per source IP (so one host cannot lock everyone else out).
const MAX_PENDING_HANDSHAKES: usize = 256;

/// Most `inputs_from` manifests built at once. Each build reads every
/// dependency output manifest and can hold hundreds of MiB, and after a
/// restart every released job asks for one at the same moment.
const MAX_CONCURRENT_INPUT_BUILDS: usize = 2;
const MAX_PENDING_PER_IP: usize = 16;
/// How long a new connection waits for a free handshake slot.
const HANDSHAKE_QUEUE_WAIT: Duration = Duration::from_secs(2);
/// Everything before authentication (TLS handshake + hello) must finish in
/// this time.
const PRE_AUTH_DEADLINE: Duration = Duration::from_secs(5);
/// Task rows per job report (fewer when output tails are included) so a
/// report always fits in one frame.
const REPORT_LIMIT: usize = 10_000;
const REPORT_LIMIT_WITH_OUTPUT: usize = 500;
/// Byte budget for one job report, well under the 16 MiB frame limit even
/// after JSON escaping.
const REPORT_BYTES: usize = 8 * 1024 * 1024;
/// Jobs listed in a status reply: all unfinished ones up to the first cap,
/// then recent finished ones up to the second.
const STATUS_UNFINISHED: usize = 1000;
const STATUS_FINISHED: usize = 100;
/// Waiting jobs a status reply explains, oldest first (a job report always
/// does): the state is locked meanwhile.
const STATUS_WAIT_REASONS: usize = 100;
/// Workers are not trusted to trim what they send: results are cut to these
/// sizes on arrival.
const MAX_TAIL: usize = crate::worker::OUTPUT_TAIL;
const MAX_ERROR: usize = 1024;
const MAX_WORKER_NAME: usize = 256;
/// Output kept per job. Past it, new results keep only a short tail, so a
/// million-task job cannot hold gigabytes of logs in memory and on disk.
const JOB_OUTPUT_BUDGET: u64 = 64 * 1024 * 1024;
const OVER_BUDGET_TAIL: usize = 256;

/// How long `token revoke` waits for the revoked sessions to be torn down
/// (their tasks requeued) before answering.
const REVOKE_SETTLE: Duration = Duration::from_secs(5);

/// How often finished jobs are garbage-collected.
const GC_INTERVAL: Duration = Duration::from_secs(10);

/// Locked by the running coordinator, inside the state directory. The file
/// stays behind; only the lock counts, and the system drops it with the
/// process.
pub const LOCK_FILE: &str = "coordinator.lock";
/// How long a start waits for a previous coordinator to let go of the state
/// directory (a restart can overlap with the old process shutting down).
const LOCK_WAIT: Duration = Duration::from_secs(5);

pub const STATE_DB: &str = "state.db";
pub const CREDENTIALS_FILE: &str = "credentials.json";
/// Directory of the hub artifact store, inside the state directory.
pub const ARTIFACTS_DIR: &str = "artifacts";

#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    /// Holds the TLS identity, credentials and the SQLite database.
    pub state_dir: PathBuf,
    /// A worker silent for this long is considered dead and its tasks requeued.
    pub heartbeat_timeout: Duration,
    /// Generate new credentials, invalidating every existing worker and
    /// admin token (the way to revoke a leaked token).
    pub rotate_credentials: bool,
    /// Finished jobs kept in memory and on disk, newest first.
    pub max_finished_jobs: usize,
    /// Finished jobs older than this are deleted.
    pub finished_job_ttl: Duration,
    /// fsync every commit (`synchronous=FULL`): survive power loss, not just
    /// process crashes, at the cost of slower commits.
    pub durable_fsync: bool,
    /// Limits of the hub artifact store at `<state_dir>/artifacts`.
    pub artifacts: StoreConfig,
    /// Hub housekeeping (blob GC idle threshold, upload expiry).
    pub hub: HubConfig,
    /// Accept the shared worker token from `credentials.json` (the 1.0/1.1
    /// way to join). Turn off once every worker has its own token.
    pub shared_worker_token: bool,
    /// How often the `last_used` times of worker tokens are written to
    /// disk. Uses are recorded in memory at once and batched, so a storm of
    /// reconnects costs at most one write per interval.
    pub token_last_used_flush: Duration,
    /// Worker tokens revoked or expired longer ago than this are deleted
    /// (a deleted token stays refused; it just leaves `cmesh token list`).
    pub token_retention: Duration,
    /// Most task slots any one worker may claim (at most
    /// [`crate::protocol::MAX_WORKER_SLOTS`]). Workers report their own
    /// capacity, so this bounds how much of the queue a single worker
    /// token can take.
    pub max_worker_slots: u32,
}

impl CoordinatorConfig {
    pub fn new(state_dir: impl Into<PathBuf>) -> Self {
        Self {
            state_dir: state_dir.into(),
            heartbeat_timeout: Duration::from_secs(15),
            rotate_credentials: false,
            max_finished_jobs: 1000,
            finished_job_ttl: Duration::from_secs(7 * 24 * 3600),
            durable_fsync: false,
            artifacts: StoreConfig {
                // Uploaded inputs are unpinned until the submit that uses
                // them arrives; keep them at least this long.
                eviction_min_idle: Duration::from_secs(3600),
                ..StoreConfig::default()
            },
            hub: HubConfig::default(),
            shared_worker_token: true,
            token_last_used_flush: Duration::from_secs(60),
            token_retention: Duration::from_secs(30 * 24 * 3600),
            max_worker_slots: crate::protocol::MAX_WORKER_SLOTS,
        }
    }
}

/// Two separate secrets: a leaked worker token lets someone *join* the mesh
/// (and receive commands), but not submit commands to every machine.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Credentials {
    pub worker_token: String,
    pub admin_token: String,
}

impl Credentials {
    fn generate() -> Self {
        Self {
            worker_token: format!("w_{}", generate_token()),
            admin_token: format!("a_{}", generate_token()),
        }
    }

    /// Reads the credentials stored in `dir`, if any.
    pub fn load(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(CREDENTIALS_FILE);
        if !path.exists() {
            return Ok(None);
        }
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("reading {}", path.display()))?;
        let c: Credentials = serde_json::from_str(&text)
            .with_context(|| format!("corrupt credentials file {}", path.display()))?;
        if c.worker_token.len() < 16 || c.admin_token.len() < 16 {
            bail!("credentials in {} are too short", path.display());
        }
        Ok(Some(c))
    }

    /// The stored credentials, or new ones. The flag is `true` when they
    /// were just created (first start or `--rotate-credentials`).
    fn load_or_create(dir: &Path, rotate: bool) -> Result<(Self, bool)> {
        if !rotate {
            if let Some(c) = Self::load(dir)? {
                return Ok((c, false));
            }
        }
        let c = Self::generate();
        write_private(
            &dir.join(CREDENTIALS_FILE),
            serde_json::to_string_pretty(&c)?.as_bytes(),
        )?;
        Ok((c, true))
    }
}

/// Writes a file readable only by its owner (atomic replace).
fn write_private(path: &Path, data: &[u8]) -> Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("tmp");
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(&tmp)
        .with_context(|| format!("creating {}", tmp.display()))?;
    f.write_all(data)?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

struct Conn {
    tx: mpsc::UnboundedSender<Msg>,
    kill: Arc<Notify>,
    addr: SocketAddr,
    connected: Instant,
    last_seen: Instant,
    /// Secret sent in this worker's `Welcome`; its data connections must
    /// present it (so one worker cannot act for another's leases).
    session: String,
    /// What this worker authenticated with; revoking it ends the session.
    credential: Credential,
    /// Signalled when `credential` is revoked or expires: this worker's
    /// data connections watch it and close at once. (On an ordinary
    /// disconnect they stay open, but every request re-checks the lease, so
    /// they can do nothing more.)
    revoked: watch::Sender<()>,
}

struct State {
    sched: Scheduler,
    /// For writes made while dispatching (service replica starts).
    persister: Persister,
    /// Service replica assignments waiting for their start records to
    /// commit (CM13-04); see [`held_dispatches`].
    held_tx: mpsc::UnboundedSender<HeldDispatch>,
    conns: HashMap<WorkerId, Conn>,
    finished: FinishMarks,
    /// Output bytes stored per job (since this coordinator started).
    output_bytes: HashMap<JobId, u64>,
    /// Submission idempotency keys: committed ones (mirroring the
    /// `submissions` table) and ones whose commit is in flight.
    submissions: HashMap<String, Submission>,
}

enum Submission {
    /// A submit with this key is being committed. Its sender is dropped when
    /// that attempt ends (either way), which wakes everyone waiting here.
    InFlight(watch::Receiver<()>),
    /// Committed as this job.
    Done { id: JobId, tasks: usize },
}

/// `blocked_reasons` entry of a job with outputs that do not fit.
const WAITS_FOR_SPACE: &str =
    "waiting for disk space on the coordinator to store the outputs of finished tasks";

impl State {
    /// Fills in the fields of a view that the scheduler doesn't know about.
    /// `no_space`: [`Hub::jobs_waiting_for_space`].
    fn annotate(&self, v: &mut JobView, no_space: &HashSet<JobId>) {
        v.durable = v.finished && self.finished.is_durable(v.id);
        v.blocked_reasons = self.sched.job_blocked_reasons(v.id);
        if !v.finished && no_space.contains(&v.id) {
            v.blocked_reasons.push(WAITS_FOR_SPACE.into());
        }
    }
}

struct Shared {
    cfg: CoordinatorConfig,
    creds: Credentials,
    state: Mutex<State>,
    /// Worker tokens. Lock order: `state` before `tokens` when both are held.
    tokens: Mutex<Registry>,
    persister: Persister,
    /// Taken by [`Coordinator::run`], which serves it.
    held_rx: Mutex<Option<mpsc::UnboundedReceiver<HeldDispatch>>>,
    hub: Arc<Hub>,
    acceptor: TlsAcceptor,
    handshakes: Arc<Semaphore>,
    /// Bounds concurrent `inputs_from` manifest builds.
    input_builds: Arc<Semaphore>,
    pending_per_ip: Mutex<HashMap<std::net::IpAddr, usize>>,
    next_id: AtomicU64,
}

impl Shared {
    /// Locks the state. A panic while holding the lock must not take the whole
    /// coordinator down with it, so poisoning is ignored: every mutation of
    /// the scheduler leaves it consistent at each step.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn tokens(&self) -> MutexGuard<'_, Registry> {
        self.tokens.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Checks a worker token of either kind (see
    /// [`Registry::verify_detailed`]). The rejection is for our log only.
    fn verify_worker(&self, token: &str) -> Result<Credential, tokens::Rejection> {
        self.tokens()
            .verify_detailed(token, crate::scheduler::now_unix_ms())
    }
}

/// Queues `ops` for storage. Call with the state lock held, so ops reach the
/// database in transition order. If they carry the finish mark of the jobs
/// in `finished`, those jobs are reported as `durable` once it is committed.
fn persist_ops(shared: &Arc<Shared>, ops: Vec<Op>, finished: Vec<JobId>) {
    if finished.is_empty() {
        shared.persister.send(ops);
        return;
    }
    let saved = shared.persister.send_kept(ops).saved;
    tokio::spawn(durable_once_saved(Arc::downgrade(shared), saved, finished));
}

/// Flags the jobs in `finished` durable once `saved` resolves. Holds no
/// strong reference while it waits, which can take as long as storage is
/// broken, so it does not keep a stopped coordinator alive.
async fn durable_once_saved(shared: Weak<Shared>, saved: Ack, finished: Vec<JobId>) {
    let r = ack_result(saved).await;
    if let Some(shared) = shared.upgrade() {
        let _ = mark_durable(&shared, r, &finished);
    }
}

/// [`persist_ops`] that also publishes accepted outputs once the batch
/// holding their results has been committed (or has failed: the in-memory
/// result references them either way, and the commit is tried again). A job
/// is not reported `durable` before all its outputs are published, so a
/// client that waits for `durable` can always fetch them.
fn persist_and_publish(
    shared: &Arc<Shared>,
    st: &mut State,
    ops: Vec<Op>,
    finished: Vec<JobId>,
    pubs: Vec<(JobId, Lease, Digest)>,
) {
    if pubs.is_empty() {
        return persist_ops(shared, ops, finished);
    }
    for p in &pubs {
        st.finished.publication_started(p.0);
    }
    let Kept { tried, saved } = shared.persister.send_kept(ops);
    let weak = Arc::downgrade(shared);
    if !finished.is_empty() {
        tokio::spawn(durable_once_saved(weak.clone(), saved, finished));
    }
    tokio::spawn(async move {
        let _ = tried.await;
        for (job, lease, outputs) in pubs {
            publish_outputs(&weak, job, lease, outputs).await;
            if let Some(shared) = weak.upgrade() {
                shared.lock().finished.publication_ended(job);
            }
        }
    });
}

/// Pins accepted outputs `job:<id>` and releases their candidates, trying
/// again as long as the artifact store refuses. Gives up only if the outputs
/// are damaged or gone: `cmesh fetch` then reports that, which beats a job
/// that never becomes durable. A job deleted meanwhile has its pins dropped
/// again (job GC may have run between the result and this).
async fn publish_outputs(shared: &Weak<Shared>, job: JobId, lease: Lease, outputs: Digest) {
    let mut wait = Duration::from_secs(1);
    loop {
        let Some(s) = shared.upgrade() else { return };
        let hub = s.hub.clone();
        let r = tokio::task::spawn_blocking(move || hub.publish(job, lease, &outputs)).await;
        let Err(e) = r.unwrap_or_else(|e| Err(anyhow::anyhow!("internal error: {e}"))) else {
            break;
        };
        if s.lock().sched.job(job).is_none() {
            break;
        }
        if !hub::publish_may_succeed_later(&e) {
            error!(
                job,
                lease, "outputs cannot be published, they are lost: {e:#}"
            );
            break;
        }
        error!(job, lease, "cannot publish outputs, trying again: {e:#}");
        drop(s);
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(Duration::from_secs(30));
    }
    let Some(s) = shared.upgrade() else { return };
    let gone = s.lock().sched.job(job).is_none();
    let hub = s.hub.clone();
    let _ = tokio::task::spawn_blocking(move || {
        // Published or not, the lease no longer needs its candidates.
        hub.release_lease(lease);
        if gone {
            let _ = hub.store.unpin(&hub::job_owner(job));
        }
    })
    .await;
}

async fn ack_result(ack: Ack) -> Result<(), String> {
    match ack.await {
        Ok(r) => r,
        Err(_) => Err("storage stopped".into()),
    }
}

/// Waits for the commit of a cancel, which may carry the finish marks of
/// `finished`, and flags those durable if it succeeded. A cancel that fails
/// is not tried again: the client is told, and a restart undoes it.
async fn settle_cancel(shared: &Shared, ack: Ack, finished: &[JobId]) -> Result<(), String> {
    mark_durable(shared, ack_result(ack).await, finished)
}

fn mark_durable(shared: &Shared, r: Result<(), String>, finished: &[JobId]) -> Result<(), String> {
    match &r {
        Ok(()) => {
            let mut st = shared.lock();
            for &id in finished {
                st.finished.mark_durable(id);
            }
        }
        Err(e) if !finished.is_empty() => {
            error!(jobs = ?finished, "finish of jobs not saved, they stay non-durable: {e}")
        }
        Err(_) => {}
    }
    r
}

/// Handshake reply, announcing this coordinator's optional features.
fn welcome(id: u64, session: Option<String>) -> Msg {
    Msg::Welcome {
        id,
        features: features::ALL.iter().map(|f| f.to_string()).collect(),
        session,
    }
}

/// The scheduler's view of leases, for authorizing worker data connections.
struct CoordLeases(Arc<Shared>);

impl Leases for CoordLeases {
    fn running(&self, worker: WorkerId, lease: Lease) -> Option<LeaseInfo> {
        let st = self.0.lock();
        let (job, slot) = st.sched.running_lease(worker, lease)?;
        let j = st.sched.job(job)?;
        let spec = &j.spec;
        Some(LeaseInfo {
            job,
            slot,
            // With `inputs_from`, the combined manifest the task stages.
            inputs: j.inputs(),
            collects: !spec.collect.is_empty(),
            max_output_bytes: spec.max_output_bytes,
        })
    }

    fn may_wait(&self, worker: WorkerId, lease: Lease) -> bool {
        let st = self.0.lock();
        st.sched.running_lease(worker, lease).is_some() && !st.sched.runs_time_limited(worker)
    }
}

/// Checks the 1.1 artifact fields of a new job.
fn validate_artifact_spec(spec: &JobSpec) -> Result<(), String> {
    if (spec.inputs.is_some() || !spec.inputs_from.is_empty()) && spec.cwd.is_some() {
        return Err("a job with inputs runs in its own workspace; it cannot also set cwd".into());
    }
    if spec.collect.len() > MAX_COLLECT_PATTERNS {
        return Err(format!(
            "at most {MAX_COLLECT_PATTERNS} collect patterns per job"
        ));
    }
    for p in &spec.collect {
        GlobPattern::parse(p).map_err(|e| format!("bad collect pattern: {e}"))?;
    }
    if spec.max_output_bytes == Some(0) {
        return Err("max_output_bytes must be at least 1".into());
    }
    Ok(())
}

/// Acts on the scheduler's dependency events. Call with the state lock
/// held after any scheduler call that can finish or create a job. Cancels
/// the scheduler decided on its own are appended to `ops` (with the finish
/// marks they cause in `done`) for the caller's storage batch, after the
/// transition that caused them; `inputs_from` manifests it asked for are
/// built in the background ([`prepare_inputs`]).
fn handle_dep_events(
    shared: &Arc<Shared>,
    st: &mut State,
    ops: &mut Vec<Op>,
    done: &mut Vec<JobId>,
) {
    loop {
        let events = st.sched.take_events();
        if events.is_empty() {
            return;
        }
        for ev in events {
            match ev {
                DepEvent::Released(job) => info!(job, "dependencies succeeded, job released"),
                DepEvent::Cancelled { job, reason } => {
                    info!(job, %reason, "job cancelled");
                    // The reason is stored with the cancel: after a
                    // restart it can no longer be re-derived once the
                    // dependency is deleted by retention, or at all for an
                    // `inputs_from` staging failure.
                    ops.push(Op::MarkCancelled {
                        id: job,
                        reason: Some(reason),
                    });
                    let State {
                        sched, finished, ..
                    } = &mut *st;
                    if let Some(j) = sched.job(job) {
                        if finished.check(j, ops) {
                            done.push(job);
                        }
                    }
                }
                DepEvent::NeedsInputs(job) => match st.sched.inputs_plan(job) {
                    Some(Ok(plan)) => {
                        tokio::spawn(prepare_inputs(shared.clone(), plan));
                    }
                    // Cancels it; the resulting event is handled next round.
                    Some(Err(e)) => {
                        st.sched.provide_inputs(job, Err(e));
                    }
                    None => {}
                },
            }
        }
    }
}

/// Builds the combined input manifest of a job with `inputs_from` (off the
/// state lock: it reads and writes the artifact store) and hands it to the
/// scheduler, which then runs the job, or cancels it with the reason.
async fn prepare_inputs(shared: Arc<Shared>, plan: InputsPlan) {
    let job = plan.job;
    let hub = shared.hub.clone();
    let r = gated_blocking(&shared.input_builds, move || {
        crate::dependencies::build_inputs(&hub.store, &plan)
    })
    .await
    .unwrap_or_else(|e| Err(format!("internal error: {e}")));
    if let Err(e) = &r {
        warn!(job, "cannot stage the outputs of its dependencies: {e}");
    }
    let gone = {
        let mut st = shared.lock();
        let gone = st.sched.job(job).is_none();
        st.sched.provide_inputs(job, r);
        let mut ops = Vec::new();
        let mut done = Vec::new();
        handle_dep_events(&shared, &mut st, &mut ops, &mut done);
        if !ops.is_empty() {
            persist_ops(&shared, ops, done);
        }
        dispatch(&mut st);
        gone
    };
    if gone {
        // Deleted while the manifest was built: drop what was pinned for it.
        let hub = shared.hub.clone();
        let _ = tokio::task::spawn_blocking(move || hub.store.unpin(&hub::job_owner(job))).await;
    }
}

/// Runs `f` on the blocking pool once `gate` has a permit, holding it until
/// `f` returns. Waiting costs a parked task, not a blocking thread.
async fn gated_blocking<T: Send + 'static>(
    gate: &Arc<Semaphore>,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let permit = gate
        .clone()
        .acquire_owned()
        .await
        .map_err(|e| e.to_string())?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        f()
    })
    .await
    .map_err(|e| e.to_string())
}

pub struct Coordinator {
    listener: TcpListener,
    shared: Arc<Shared>,
    fingerprint: String,
    epoch: u64,
    credentials_created: bool,
}

impl Coordinator {
    /// Loads (or creates) the identity, credentials and database in
    /// `cfg.state_dir`, restores unfinished work and binds the listener.
    ///
    /// Fails without changing anything there if another coordinator uses the
    /// directory or the address is taken.
    pub async fn bind(addr: impl ToSocketAddrs, cfg: CoordinatorConfig) -> Result<Self> {
        create_private_dir(&cfg.state_dir)?;
        let lock = lock_state_dir(&cfg.state_dir).await?;
        let listener = TcpListener::bind(addr).await?;
        let identity = ServerIdentity::load_or_create(&cfg.state_dir)?;
        let (creds, credentials_created) =
            Credentials::load_or_create(&cfg.state_dir, cfg.rotate_credentials)?;

        let mut storage = Storage::open_with(
            &cfg.state_dir.join(STATE_DB),
            OpenOptions {
                durable_fsync: cfg.durable_fsync,
            },
        )?;
        let epoch = storage.bump_epoch()?;
        let (sched, finished) = persist::restore(&storage, epoch)?;
        let store = BlobStore::open_dir(cfg.state_dir.join(ARTIFACTS_DIR), cfg.artifacts.clone())
            .context("opening the artifact store")?;
        {
            // Outputs committed but not yet published before a crash are
            // published now; every other candidate is released.
            let mut published = HashMap::new();
            for j in sched.jobs() {
                for t in &j.tasks {
                    if let (TaskStatus::Succeeded, Some(r)) = (t.status, t.last.as_deref()) {
                        if let Some(md) = r.outputs {
                            published.insert(r.lease, (j.id, md));
                        }
                    }
                }
            }
            let (republished, dropped) = hub::reconcile_pins(
                &store,
                |l| published.get(&l).copied(),
                |id| sched.job(id).is_some(),
            )
            .context("reconciling artifact pins")?;
            if republished + dropped > 0 {
                info!(republished, dropped, "artifact pins reconciled");
            }
        }
        let mut submissions = HashMap::new();
        for (rid, id) in storage.load_submissions()? {
            if let Some(j) = sched.job(id) {
                let tasks = j.tasks.len();
                submissions.insert(rid, Submission::Done { id, tasks });
            }
        }
        let restored = sched.jobs().count();
        let unfinished = sched.jobs().filter(|j| !j.is_finished()).count();
        let registry = Registry::new(
            storage.load_worker_tokens()?,
            creds.worker_token.clone(),
            cfg.shared_worker_token,
        );
        // The lock is released once the last change is written.
        let persister = Persister::spawn_guarded(storage, lock)?;
        info!(
            epoch,
            restored,
            unfinished,
            worker_tokens = registry.len(),
            shared_worker_token = cfg.shared_worker_token,
            "state loaded"
        );
        if !cfg.shared_worker_token {
            let now = crate::scheduler::now_unix_ms();
            if !registry.records().iter().any(|r| r.usable(now)) {
                warn!(
                    "the shared worker token is disabled and no usable worker token exists: \
                     no worker can join until one is created (cmesh token create)"
                );
            }
        }

        let (held_tx, held_rx) = mpsc::unbounded_channel();
        Ok(Self {
            listener,
            fingerprint: identity.fingerprint().to_string(),
            epoch,
            credentials_created,
            shared: Arc::new(Shared {
                creds,
                acceptor: identity.acceptor(),
                state: Mutex::new(State {
                    sched,
                    persister: persister.clone(),
                    held_tx,
                    conns: HashMap::new(),
                    finished,
                    output_bytes: HashMap::new(),
                    submissions,
                }),
                tokens: Mutex::new(registry),
                persister,
                held_rx: Mutex::new(Some(held_rx)),
                hub: Arc::new(Hub::new(store, cfg.hub.clone())),
                handshakes: Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES)),
                input_builds: Arc::new(Semaphore::new(MAX_CONCURRENT_INPUT_BUILDS)),
                pending_per_ip: Mutex::new(HashMap::new()),
                next_id: AtomicU64::new(1),
                cfg,
            }),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .expect("bound listener has an address")
    }

    /// `sha256:…` fingerprint workers and clients must pin.
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    pub fn credentials(&self) -> &Credentials {
        &self.shared.creds
    }

    /// Were the credentials created by this start (first start or
    /// `--rotate-credentials`)? Only then does the CLI print them.
    pub fn credentials_created(&self) -> bool {
        self.credentials_created
    }

    /// Is the shared worker token accepted (see
    /// [`CoordinatorConfig::shared_worker_token`])?
    pub fn shared_worker_token_enabled(&self) -> bool {
        self.shared.cfg.shared_worker_token
    }

    /// The hub artifact store (for inspection: statistics, pins).
    pub fn hub(&self) -> Arc<Hub> {
        self.shared.hub.clone()
    }

    /// Restart counter of this state directory (1 on first start).
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Serves until the returned future is dropped. Every connection task is
    /// owned by this future, so dropping it disconnects all workers and
    /// clients (they will reconnect to the next coordinator). Dropping it
    /// also queues the batched `last_used` times of worker tokens for the
    /// storage thread, which commits them before it exits; use
    /// [`Self::run_until`] to also wait for that commit.
    pub async fn run(self) -> Result<()> {
        let _flush = FlushOnDrop(self.shared.clone());
        let mut tasks = JoinSet::new();
        tasks.spawn(housekeeping(self.shared.clone()));
        let held = self
            .shared
            .held_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(rx) = held {
            tasks.spawn(held_dispatches(self.shared.clone(), rx));
        }
        {
            let mut st = self.shared.lock();
            // A restored job can be finished without a finish mark on disk
            // (e.g. a cancelled job whose running tasks were still being
            // aborted at the crash). Write the mark now so it can become
            // durable.
            let mut ops = Vec::new();
            let mut done = Vec::new();
            // Restoring re-evaluated every dependency: persist the cancels
            // whose cause was committed before the crash but not the cancel
            // itself, and rebuild the `inputs_from` manifests of released
            // jobs (deterministic, so the same digests as before).
            handle_dep_events(&self.shared, &mut st, &mut ops, &mut done);
            {
                let State {
                    sched, finished, ..
                } = &mut *st;
                for j in sched.jobs() {
                    if finished.check(j, &mut ops) {
                        done.push(j.id);
                    }
                }
            }
            if !ops.is_empty() {
                persist_ops(&self.shared, ops, done);
            }
            // Restored work can run as soon as workers reconnect.
            dispatch(&mut st);
        }
        loop {
            tokio::select! {
                accepted = self.listener.accept() => {
                    let (stream, addr) = match accepted {
                        Ok(x) => x,
                        Err(e) => {
                            // EMFILE and friends: back off instead of spinning.
                            warn!("accept failed: {e}");
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        }
                    };
                    let shared = self.shared.clone();
                    tasks.spawn(async move {
                        if let Err(e) = handle_conn(shared, stream, addr).await {
                            debug!(%addr, "connection ended: {e:#}");
                        }
                    });
                }
                // Reap finished connection tasks so the set doesn't grow forever.
                Some(_) = tasks.join_next() => {}
            }
        }
    }
}

impl Coordinator {
    /// Serves until `shutdown` resolves, then stops serving (as dropping
    /// [`Self::run`] does) and waits until everything queued for storage,
    /// including the batched `last_used` times of worker tokens, is
    /// committed. This is how `cmesh coordinator` stops on Ctrl-C/SIGTERM.
    pub async fn run_until(self, shutdown: impl std::future::Future<Output = ()>) -> Result<()> {
        let shared = self.shared.clone();
        tokio::select! {
            r = self.run() => r?,
            () = shutdown => {}
        }
        flush_storage(&shared).await
    }
}

/// Queues the pending `last_used` updates and waits until everything queued
/// so far is committed. Fails if something could not be saved.
async fn flush_storage(shared: &Shared) -> Result<()> {
    let touched = shared.tokens().take_dirty();
    let ack = shared.persister.flush(touched.into_iter().collect());
    ack_result(ack).await.map_err(anyhow::Error::msg)
}

/// Owned by [`Coordinator::run`]: when that future is dropped (shutdown,
/// abort), the batched `last_used` times are handed to the storage thread,
/// which drains its queue before it stops.
struct FlushOnDrop(Arc<Shared>);

impl Drop for FlushOnDrop {
    fn drop(&mut self) {
        if let Some(op) = self.0.tokens().take_dirty() {
            self.0.persister.send(vec![op]);
        }
    }
}

/// Makes sure no other coordinator uses the state directory. Two would each
/// run its jobs, and delete each other's uploads.
async fn lock_state_dir(dir: &Path) -> Result<std::fs::File> {
    let path = dir.join(LOCK_FILE);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    let deadline = Instant::now() + LOCK_WAIT;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(std::fs::TryLockError::WouldBlock) => {}
            // Some network file systems have no locks.
            Err(std::fs::TryLockError::Error(e)) => {
                warn!(
                    "cannot lock {}: {e}; make sure no other coordinator uses this directory",
                    path.display()
                );
                return Ok(file);
            }
        }
        if Instant::now() >= deadline {
            bail!(
                "another coordinator is using the state directory {}",
                dir.display()
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn create_private_dir(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

/// Evicts workers that stopped heartbeating and garbage-collects old jobs.
/// Eviction only signals the worker's connection task, which does the
/// cleanup, so there is one removal path.
async fn housekeeping(shared: Arc<Shared>) {
    let timeout = shared.cfg.heartbeat_timeout;
    let mut tick = tokio::time::interval((timeout / 4).max(Duration::from_millis(50)));
    let mut last_gc = Instant::now();
    let mut last_blob_gc = Instant::now();
    let mut last_flush = Instant::now();
    let mut last_token_purge: Option<Instant> = None;
    let mut last_tick_ms = crate::scheduler::now_unix_ms();
    loop {
        tick.tick().await;
        // Worker tokens: end the sessions of tokens that just expired, and
        // write batched `last_used` times.
        let now_ms = crate::scheduler::now_unix_ms();
        let expired = shared.tokens().expired_between(last_tick_ms, now_ms);
        last_tick_ms = now_ms;
        for id in expired {
            let n = disconnect_credential(&shared.lock(), &Credential::Token(id.clone()));
            info!(token = %id, disconnected = n, "worker token expired");
        }
        if last_flush.elapsed() >= shared.cfg.token_last_used_flush {
            last_flush = Instant::now();
            let touched = shared.tokens().take_dirty();
            if let Some(op) = touched {
                shared.persister.send(vec![op]);
            }
        }
        if last_token_purge.is_none_or(|t| t.elapsed() >= GC_INTERVAL) {
            last_token_purge = Some(Instant::now());
            let retention =
                u64::try_from(shared.cfg.token_retention.as_millis()).unwrap_or(u64::MAX);
            let ids = shared.tokens().purge(now_ms.saturating_sub(retention));
            if !ids.is_empty() {
                info!(
                    tokens = ids.len(),
                    "deleted long revoked or expired worker tokens"
                );
                shared.persister.send(vec![Op::DeleteWorkerTokens { ids }]);
            }
        }
        let removed = {
            let mut st = shared.lock();
            for (id, c) in &st.conns {
                if c.last_seen.elapsed() > timeout {
                    warn!(worker = id, "heartbeat timeout, dropping worker");
                    c.kill.notify_one();
                }
            }
            // Service replicas whose restart backoff has passed.
            // Or retries that have waited long enough for another worker.
            if st
                .sched
                .next_restart_due()
                .is_some_and(|t| t <= std::time::Instant::now())
                || st.sched.retry_overdue()
            {
                dispatch(&mut st);
            }
            if last_gc.elapsed() < GC_INTERVAL {
                continue;
            }
            last_gc = Instant::now();
            let removed = st
                .sched
                .gc(shared.cfg.max_finished_jobs, shared.cfg.finished_job_ttl);
            if !removed.is_empty() {
                info!(jobs = removed.len(), "expired finished jobs");
                let mut ops = Vec::with_capacity(removed.len());
                for &id in &removed {
                    st.finished.forget(id);
                    st.output_bytes.remove(&id);
                    ops.push(Op::DeleteJob { id });
                }
                // Their idempotency keys go too (the table cascades).
                let gone: std::collections::HashSet<JobId> = removed.iter().copied().collect();
                st.submissions.retain(|_, s| match s {
                    Submission::Done { id, .. } => !gone.contains(id),
                    Submission::InFlight(_) => true,
                });
                shared.persister.send(ops);
            }
            removed
        };
        // Artifact housekeeping, off the state lock: unpin what expired jobs
        // referenced, then run blob GC after job GC.
        let blob_gc = !removed.is_empty() || last_blob_gc.elapsed() >= shared.cfg.hub.gc_min_idle;
        if blob_gc {
            last_blob_gc = Instant::now();
        }
        let hub = shared.hub.clone();
        let _ = tokio::task::spawn_blocking(move || {
            hub.store.expire_uploads(hub.cfg.upload_idle);
            for id in removed {
                if let Err(e) = hub.store.unpin(&hub::job_owner(id)) {
                    warn!(job = id, "cannot unpin artifacts: {e}");
                }
            }
            if blob_gc {
                match hub.gc(hub.cfg.gc_min_idle) {
                    Ok(r) if r.deleted > 0 => {
                        info!(blobs = r.deleted, bytes = r.freed_bytes, "artifact GC")
                    }
                    Ok(_) => {}
                    Err(e) => warn!("artifact GC failed: {e}"),
                }
            }
        })
        .await;
    }
}

/// Runs the scheduler and ships assignments. If a worker's channel is closed
/// its connection task is told to shut down; that task's cleanup requeues the
/// work, so removal still happens in exactly one place.
///
/// A service replica's start is persisted (as `running`), so that after a
/// coordinator restart the replica's restart is counted. Batch starts are
/// not: a job can have millions of tasks.
fn dispatch(st: &mut State) {
    let mut ops = Vec::new();
    let mut held = Vec::new();
    for a in st.sched.schedule() {
        match st.sched.job(a.task.job) {
            Some(j) if j.spec.service.is_some() => {
                ops.push(persist::task_op(j, a.task.slot));
                held.push(a);
            }
            _ => send_assign(st, a),
        }
    }
    if !held.is_empty() {
        let ack = st.persister.send_acked(ops);
        let n = held.len();
        if st
            .held_tx
            .send(HeldDispatch { ack, assigns: held })
            .is_err()
        {
            // Only when the coordinator is stopping.
            debug!(replicas = n, "not starting replicas: coordinator stopping");
        }
    }
}

fn send_assign(st: &State, a: Assignment) {
    let Some(c) = st.conns.get(&a.worker) else {
        return;
    };
    debug!(
        worker = a.worker,
        job = a.task.job,
        index = a.task.index,
        lease = a.task.lease,
        "assigned"
    );
    if c.tx.send(Msg::Assign { task: a.task }).is_err() {
        c.kill.notify_one();
    }
}

/// Service replica assignments whose start records are being committed.
struct HeldDispatch {
    ack: Ack,
    assigns: Vec<Assignment>,
}

/// Sends each held service replica assignment once its start record has
/// committed, if its lease is still current (CM13-04,
/// `docs/design/cm13-04-service-start-durability.md`). Batches commit in
/// order and are handled in order; the commit is awaited without the state
/// lock.
async fn held_dispatches(shared: Arc<Shared>, mut rx: mpsc::UnboundedReceiver<HeldDispatch>) {
    while let Some(h) = rx.recv().await {
        let committed = ack_result(h.ack).await;
        if let Err(e) = &committed {
            error!(
                replicas = h.assigns.len(),
                "cannot commit replica start records, not starting them: {e}"
            );
        }
        let mut st = shared.lock();
        let mut ops = Vec::new();
        let mut done = Vec::new();
        let mut released = false;
        for a in h.assigns {
            let (job, slot, lease) = (a.task.job, a.task.slot, a.task.lease);
            if committed.is_ok() && st.sched.running_lease(a.worker, lease).is_some() {
                st.sched.mark_sent(a.worker, lease);
                send_assign(&st, a);
                continue;
            }
            match st
                .sched
                .unstarted(a.worker, job, slot, lease, committed.is_err())
            {
                Unstarted::Released { .. } => {
                    released = true;
                    let State {
                        sched, finished, ..
                    } = &mut *st;
                    if let Some(j) = sched.job(job) {
                        ops.push(persist::unstarted_task_op(j, slot));
                        if finished.check(j, &mut ops) {
                            done.push(job);
                        }
                    }
                }
                Unstarted::Retry | Unstarted::Stale => {}
            }
        }
        if released {
            handle_dep_events(&shared, &mut st, &mut ops, &mut done);
            persist_ops(&shared, ops, done);
            dispatch(&mut st);
        }
    }
}

/// One pending handshake from an IP; released on drop.
struct PerIpSlot<'a> {
    shared: &'a Shared,
    ip: std::net::IpAddr,
}

/// The key handshakes are counted under: the address itself for IPv4, its
/// /64 network for IPv6 (1.2.1). One IPv6 host usually controls a whole /64,
/// so counting single addresses would not limit it at all.
fn handshake_bucket(ip: std::net::IpAddr) -> std::net::IpAddr {
    match ip {
        std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => std::net::IpAddr::V4(v4),
            // Unique-local (fc00::/7) and link-local (fe80::/10) addresses
            // are a LAN's own: a /64 there can be the whole home network, so
            // those are limited per address, as IPv4 is.
            None if (v6.segments()[0] & 0xfe00) == 0xfc00
                || (v6.segments()[0] & 0xffc0) == 0xfe80 =>
            {
                std::net::IpAddr::V6(v6)
            }
            None => {
                let s = v6.segments();
                std::net::IpAddr::V6(std::net::Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
            }
        },
        v4 => v4,
    }
}

impl<'a> PerIpSlot<'a> {
    fn acquire(shared: &'a Shared, ip: std::net::IpAddr) -> Option<Self> {
        let ip = handshake_bucket(ip);
        let mut m = shared
            .pending_per_ip
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let n = m.entry(ip).or_default();
        if *n >= MAX_PENDING_PER_IP {
            return None;
        }
        *n += 1;
        Some(Self { shared, ip })
    }
}

impl Drop for PerIpSlot<'_> {
    fn drop(&mut self) {
        let mut m = self
            .shared
            .pending_per_ip
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(n) = m.get_mut(&self.ip) {
            *n -= 1;
            if *n == 0 {
                m.remove(&self.ip);
            }
        }
    }
}

enum Role {
    Worker(Box<NodeInfo>, Credential),
    Admin,
    /// A data connection; a worker's closes when its token is revoked.
    Data(Principal, Option<watch::Receiver<()>>),
}

/// Signals every worker session authenticated with `cred` to end (each
/// cleans up as on any disconnect: tasks requeued per lease rules) and
/// closes their data connections. Returns how many were signalled.
fn disconnect_credential(st: &State, cred: &Credential) -> usize {
    let mut n = 0;
    for (id, c) in &st.conns {
        if &c.credential == cred {
            info!(
                worker = id,
                "disconnecting worker: its token is no longer valid"
            );
            c.revoked.send_replace(());
            c.kill.notify_one();
            n += 1;
        }
    }
    n
}

/// Refuses `token` (an id, name or full token) from now on and ends its
/// sessions. Returns its id, when it was revoked and how many sessions it
/// had. All under the state lock: a session that gets a result checks its
/// token under that lock and ends itself if it was revoked, so between two
/// steps it could be gone before it was counted.
fn revoke_token(shared: &Shared, token: &str, now: u64) -> Result<(String, u64, usize), String> {
    let st = shared.lock();
    let (id, revoked_ms) = {
        let mut reg = shared.tokens();
        let id = reg.resolve(token)?;
        let t = reg.revoke(&id, now).expect("resolved token exists");
        (id, t)
    };
    let n = disconnect_credential(&st, &Credential::Token(id.clone()));
    Ok((id, revoked_ms, n))
}

/// Ties a data connection authenticated as `cred` to the live session of
/// worker `worker_id`: the session secret must match and the token must be
/// the one that session authenticated with. Returns the session's revoke
/// signal.
///
/// The token was checked before this, without the state lock, so it may
/// have been revoked since, and the revoke may already have signalled the
/// session (before we subscribed). So subscribe first, then re-check the
/// token under the state lock: a revoke holds that lock while it updates the
/// registry and signals sessions, so it is either seen here or signalled to
/// the receiver returned.
fn attach_data_session(
    shared: &Shared,
    cred: &Credential,
    worker_id: WorkerId,
    session: &str,
) -> Result<watch::Receiver<()>, String> {
    let st = shared.lock();
    let c = st
        .conns
        .get(&worker_id)
        .ok_or_else(|| format!("no worker session {worker_id}"))?;
    if !token_eq(&c.session, session) || &c.credential != cred {
        return Err(format!(
            "session secret or token does not match worker {worker_id}"
        ));
    }
    let revoked = c.revoked.subscribe();
    if !shared
        .tokens()
        .still_valid(cred, crate::scheduler::now_unix_ms())
    {
        return Err("token revoked or expired during the handshake".into());
    }
    Ok(revoked)
}

async fn handle_conn(shared: Arc<Shared>, tcp: TcpStream, addr: SocketAddr) -> Result<()> {
    tcp.set_nodelay(true)?;

    // Bound the cost of unauthenticated peers: a per-IP and a global cap on
    // concurrent handshakes, a short deadline for TLS + hello, and one small
    // hello frame. Connections queue briefly for a slot rather than being
    // dropped, so a burst of honest workers reconnecting still gets in.
    let Some(_ip_slot) = PerIpSlot::acquire(&shared, addr.ip()) else {
        debug!(%addr, "too many pending handshakes from this address");
        return Ok(());
    };
    let permit = match tokio::time::timeout(
        HANDSHAKE_QUEUE_WAIT,
        shared.handshakes.clone().acquire_owned(),
    )
    .await
    {
        Ok(Ok(p)) => p,
        _ => {
            debug!(%addr, "handshake queue full, dropping connection");
            return Ok(());
        }
    };
    let pre_auth = tokio::time::timeout(PRE_AUTH_DEADLINE, async {
        let tls = transport::accept(&shared.acceptor, tcp).await?;
        let (mut rd, wr) = tokio::io::split(tls);
        let hello = read_msg_max(&mut rd, MAX_HELLO_FRAME).await?;
        anyhow::Ok((rd, wr, hello))
    })
    .await;
    drop(permit);
    drop(_ip_slot);
    let (mut rd, mut wr, hello) = match pre_auth {
        Ok(Ok((rd, wr, Some(m)))) => (rd, wr, m),
        _ => return Ok(()),
    };

    let reject = |reason: &str| Msg::Rejected {
        reason: reason.into(),
    };
    let (version, role) = match hello {
        Msg::HelloWorker {
            version,
            token,
            info,
        } => {
            // Same answer for a wrong, unknown, revoked, expired or
            // disabled token.
            let cred = match shared.verify_worker(&token) {
                Ok(cred) => cred,
                Err(why) => {
                    warn!(%addr, reason = %why, "rejected worker");
                    send_msg(&mut wr, &reject("invalid token")).await?;
                    return Ok(());
                }
            };
            (version, Role::Worker(Box::new(info), cred))
        }
        Msg::HelloClient { version, token } => {
            if !token_eq(&token, &shared.creds.admin_token) {
                warn!(%addr, reason = "wrong admin token", "rejected client");
                send_msg(&mut wr, &reject("invalid token")).await?;
                return Ok(());
            }
            (version, Role::Admin)
        }
        Msg::HelloData {
            version,
            token,
            purpose,
        } => {
            let principal = match purpose {
                DataPurpose::Admin => {
                    if token_eq(&token, &shared.creds.admin_token) {
                        Ok((Principal::Admin, None))
                    } else {
                        Err("wrong admin token".to_string())
                    }
                }
                DataPurpose::Worker {
                    worker_id,
                    session,
                    lease,
                } => shared
                    .verify_worker(&token)
                    .map_err(|why| why.to_string())
                    .and_then(|cred| {
                        let revoked = attach_data_session(&shared, &cred, worker_id, &session)?;
                        Ok((
                            Principal::Worker {
                                worker: worker_id,
                                lease,
                            },
                            Some(revoked),
                        ))
                    }),
            };
            match principal {
                Ok((p, revoked)) => (version, Role::Data(p, revoked)),
                Err(why) => {
                    warn!(%addr, reason = %why, "rejected data connection");
                    send_msg(&mut wr, &reject("invalid token")).await?;
                    return Ok(());
                }
            }
        }
        _ => {
            send_msg(&mut wr, &reject("expected hello")).await?;
            return Ok(());
        }
    };
    if version != PROTOCOL_VERSION {
        let reason = format!(
            "protocol version {version} unsupported (coordinator speaks {PROTOCOL_VERSION})"
        );
        send_msg(&mut wr, &Msg::Rejected { reason }).await?;
        return Ok(());
    }

    match role {
        Role::Worker(info, cred) => serve_worker(shared, rd, wr, addr, *info, cred).await,
        Role::Data(principal, revoked) => {
            let hub = shared.hub.clone();
            let leases: Arc<dyn Leases> = Arc::new(CoordLeases(shared));
            let serve = hub.serve(leases, principal, rd, wr, welcome(0, None));
            let Some(mut revoked) = revoked else {
                return serve.await;
            };
            tokio::pin!(serve);
            tokio::select! {
                r = &mut serve => r,
                // `Ok`: the token was revoked (a signal sent just before the
                // session ended still counts); dropping the serve future
                // closes this connection. `Err`: the session ended
                // normally; per-request lease checks take over.
                r = revoked.changed() => match r {
                    Ok(()) => {
                        debug!(%addr, "worker token revoked; closing its data connection");
                        Ok(())
                    }
                    Err(_) => serve.await,
                },
            }
        }
        Role::Admin => {
            send_msg(&mut wr, &welcome(0, None)).await?;
            while let Some(req) = read_msg(&mut rd).await? {
                if let Msg::Submit { job, request_id } = req {
                    let resp = submit(&shared, job, request_id).await;
                    send_msg(&mut wr, &resp).await?;
                    continue;
                }
                if matches!(req, Msg::ArtifactStatus | Msg::ArtifactGc { .. }) {
                    let resp = artifact_request(&shared, req).await;
                    send_msg(&mut wr, &resp).await?;
                    continue;
                }
                if matches!(
                    req,
                    Msg::TokenCreate { .. } | Msg::TokenList | Msg::TokenRevoke { .. }
                ) {
                    let resp = token_request(&shared, req).await;
                    send_msg(&mut wr, &resp).await?;
                    continue;
                }
                let (resp, ack) = handle_client(&shared, req);
                let resp = match ack {
                    None => resp,
                    // Only acknowledge once the change is durable.
                    Some((ack, finished)) => match settle_cancel(&shared, ack, &finished).await {
                        Ok(()) => resp,
                        Err(e) => Msg::Error {
                            message: format!("accepted but not persisted: {e}"),
                        },
                    },
                };
                send_msg(&mut wr, &resp).await?;
            }
            Ok(())
        }
    }
}

async fn serve_worker(
    shared: Arc<Shared>,
    mut rd: ReadHalf<ServerStream>,
    mut wr: WriteHalf<ServerStream>,
    addr: SocketAddr,
    mut info: NodeInfo,
    credential: Credential,
) -> Result<()> {
    let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
    if let Some(what) = info.sanitize_claims(shared.cfg.max_worker_slots) {
        warn!(worker = id, %addr, name = %info.name, "worker claims limited: {what}");
    }
    let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
    let kill = Arc::new(Notify::new());
    let session = generate_token();

    send_msg(&mut wr, &welcome(id, Some(session.clone()))).await?;
    // The writer also pings the worker, so a worker on a half-open
    // connection notices it was dropped and stops running orphaned tasks.
    // A worker that stops reading trips the write deadline and is dropped.
    let ping_every =
        (shared.cfg.heartbeat_timeout / 3).clamp(Duration::from_millis(50), Duration::from_secs(5));
    let writer_kill = kill.clone();
    let _writer = AbortOnDrop(tokio::spawn(async move {
        let mut ping = tokio::time::interval(ping_every);
        loop {
            let msg = tokio::select! {
                m = rx.recv() => match m { Some(m) => m, None => break },
                _ = ping.tick() => Msg::Heartbeat { running: 0 },
            };
            if send_msg(&mut wr, &msg).await.is_err() {
                writer_kill.notify_one();
                break;
            }
        }
    }));

    let token = match &credential {
        Credential::Shared => "shared".to_string(),
        Credential::Token(t) => t.clone(),
    };
    {
        let mut st = shared.lock();
        // A revocation between the handshake and here has already scanned
        // `conns`; re-check under the lock so this session cannot slip in.
        if !shared
            .tokens()
            .still_valid(&credential, crate::scheduler::now_unix_ms())
        {
            info!(worker = id, %addr, %token, "token revoked during handshake");
            return Ok(());
        }
        // A per-worker token names one machine, so it has one live worker
        // session (1.2.1): a newer session replaces older ones. Without this,
        // one leaked token could open many sessions and multiply the
        // `max_worker_slots` cap; it also frees the slots of a session that a
        // reconnecting worker left behind. (The shared worker token is shared
        // by design and cannot be limited this way.)
        if let Credential::Token(tid) = &credential {
            for (&old, c) in st.conns.iter() {
                if c.credential == credential {
                    warn!(
                        worker = old,
                        token = %tid,
                        old_addr = %c.addr,
                        new_addr = %addr,
                        "worker token connected again; replacing its older session"
                    );
                    c.kill.notify_one();
                }
            }
        }
        info!(
            worker = id,
            name = %info.name,
            %addr,
            slots = info.slots,
            mem_mb = info.mem_mb,
            tags = ?info.tags,
            gpus = info.usable_gpus().len(),
            %token,
            "worker joined"
        );
        st.sched.add_worker(id, info);
        st.sched.set_worker_host(id, addr.ip());
        let now = Instant::now();
        st.conns.insert(
            id,
            Conn {
                tx,
                kill: kill.clone(),
                addr,
                connected: now,
                last_seen: now,
                session,
                credential: credential.clone(),
                revoked: watch::channel(()).0,
            },
        );
        dispatch(&mut st);
    }

    // `read_msg` is not cancel-safe, so frames are read in their own task and
    // the select below only races a channel receive against the kill signal.
    let (in_tx, mut in_rx) = mpsc::channel::<Msg>(64);
    let _reader = AbortOnDrop(tokio::spawn(async move {
        while let Ok(Some(msg)) = read_msg(&mut rd).await {
            if in_tx.send(msg).await.is_err() {
                break;
            }
        }
    }));

    while let Some(msg) = next_worker_msg(&mut in_rx, &kill).await {
        if let Some(c) = shared.lock().conns.get_mut(&id) {
            c.last_seen = Instant::now();
        }
        let msg = match msg {
            Msg::TaskDone { mut result } => {
                // Outputs are verified against the hub before the scheduler
                // sees the result (blocking I/O, so outside the state lock):
                // a success whose outputs are missing or invalid becomes a
                // failed, retryable attempt.
                let collects = shared
                    .lock()
                    .sched
                    .job(result.job)
                    .map(|j| (!j.spec.collect.is_empty(), j.spec.max_output_bytes));
                match collects {
                    Some((true, max)) => {
                        let hub = shared.hub.clone();
                        let r = result.clone();
                        let check =
                            tokio::task::spawn_blocking(move || hub.check_outputs(true, max, &r))
                                .await
                                .unwrap_or_else(|e| {
                                    OutputsCheck::Reject(format!("check failed: {e}"))
                                });
                        if let OutputsCheck::Reject(why) = &check {
                            warn!(worker = id, job = result.job, "outputs rejected: {why}");
                        }
                        check.apply(&mut result);
                    }
                    _ => OutputsCheck::Ignore.apply(&mut result),
                }
                Msg::TaskDone { result }
            }
            other => other,
        };
        let mut st = shared.lock();
        // A revoke may have landed while the outputs were checked: its
        // session is over, so no result of it is accepted from here on.
        if matches!(msg, Msg::TaskDone { .. })
            && !shared
                .tokens()
                .still_valid(&credential, crate::scheduler::now_unix_ms())
        {
            debug!(worker = id, "result after the token was revoked, dropped");
            break;
        }
        match msg {
            Msg::Heartbeat { .. } => {}
            Msg::ReplicaStatus {
                job,
                slot,
                lease,
                state,
                port,
            } => {
                if st
                    .sched
                    .set_replica_status(id, job, slot, lease, state, port)
                {
                    info!(
                        worker = id,
                        job,
                        slot,
                        state = state.as_str(),
                        ?port,
                        "replica"
                    );
                }
            }
            Msg::TaskDone { mut result } => {
                let (job, slot, index, ok) =
                    (result.job, result.slot, result.index, result.success);
                let used = st.output_bytes.get(&job).copied().unwrap_or(0);
                let tail = if used >= JOB_OUTPUT_BUDGET {
                    OVER_BUDGET_TAIL
                } else {
                    MAX_TAIL
                };
                bound_result(&mut result, tail);
                let size = (result.stdout_tail.len() + result.stderr_tail.len()) as u64;
                let artifacts = st.sched.job(job).is_some_and(|j| j.spec.uses_artifacts());
                let decided = result.clone();
                let outcome = st.sched.complete(id, result);
                // Lease-fenced publication: only an accepted success
                // publishes; every other outcome releases the candidates.
                let mut pubs = Vec::new();
                if artifacts {
                    match hub::publication(outcome, &decided) {
                        Publication::Publish {
                            job,
                            lease,
                            outputs,
                        } => pubs.push((job, lease, outputs)),
                        // A stale result must not release candidates of a
                        // lease some worker still holds (a worker reporting
                        // another's lease would otherwise unpin its uploads).
                        Publication::Release { lease }
                            if outcome != Completion::Stale
                                || st.sched.lease_holder(lease).is_none() =>
                        {
                            let hub = shared.hub.clone();
                            tokio::task::spawn_blocking(move || hub.release_lease(lease));
                        }
                        Publication::Release { .. } => {}
                    }
                }
                // Whatever is stored counts, also of a cancelled task.
                if !matches!(outcome, Completion::Stale) {
                    *st.output_bytes.entry(job).or_default() += size;
                }
                debug!(worker = id, job, index, ok, ?outcome, "result");
                if !matches!(outcome, Completion::Stale) {
                    let mut ops = Vec::new();
                    let mut done = Vec::new();
                    let State {
                        sched, finished, ..
                    } = &mut *st;
                    if let Some(j) = sched.job(job) {
                        ops.push(if decided.started == Some(false) {
                            persist::unstarted_task_op(j, slot)
                        } else {
                            persist::task_op(j, slot)
                        });
                        if j.is_finished() {
                            let v = j.view();
                            info!(
                                job,
                                succeeded = v.succeeded,
                                failed = v.failed,
                                cancelled = v.cancelled,
                                "job finished"
                            );
                        }
                        if finished.check(j, &mut ops) {
                            done.push(job);
                        }
                    }
                    handle_dep_events(&shared, &mut st, &mut ops, &mut done);
                    persist_and_publish(&shared, &mut st, ops, done, pubs);
                }
                dispatch(&mut st);
            }
            other => debug!(worker = id, "unexpected message from worker: {other:?}"),
        }
    }

    let mut st = shared.lock();
    st.conns.remove(&id);
    // Remember what the worker held so the requeue (or loss-limit failure)
    // of those tasks is persisted too.
    let held: Vec<_> = st
        .sched
        .worker(id)
        .map(|w| w.inflight.iter().map(|(&k, f)| (k, f.unsent)).collect())
        .unwrap_or_default();
    // Its leases are dead: nothing it uploaded can ever be published.
    let dead: Vec<Lease> = st
        .sched
        .worker(id)
        .map(|w| {
            w.inflight
                .iter()
                .filter(|(k, _)| st.sched.job(k.0).is_some_and(|j| j.spec.uses_artifacts()))
                .map(|(_, f)| f.lease)
                .collect()
        })
        .unwrap_or_default();
    if !dead.is_empty() {
        let hub = shared.hub.clone();
        tokio::task::spawn_blocking(move || {
            for l in dead {
                hub.release_lease(l);
            }
        });
    }
    let requeued = st.sched.remove_worker(id);
    let mut ops = Vec::new();
    let mut done = Vec::new();
    {
        let State {
            sched, finished, ..
        } = &mut *st;
        for ((job, slot), unsent) in held {
            if let Some(j) = sched.job(job) {
                ops.push(if unsent {
                    persist::unstarted_task_op(j, slot)
                } else {
                    persist::task_op(j, slot)
                });
                if finished.check(j, &mut ops) {
                    done.push(job);
                }
            }
        }
    }
    handle_dep_events(&shared, &mut st, &mut ops, &mut done);
    persist_ops(&shared, ops, done);
    info!(worker = id, requeued, "worker left");
    dispatch(&mut st);
    Ok(())
}

/// The next message of a worker session, or `None` once it must end (its
/// connection closed, or `kill`: eviction, revocation, write failure).
/// `biased`, kill first: once a session is told to end, frames it had
/// already queued (say results sent just before its token was revoked) are
/// not processed. The message branch is still polled every time `kill` is
/// not signalled, so it cannot starve.
async fn next_worker_msg(in_rx: &mut mpsc::Receiver<Msg>, kill: &Notify) -> Option<Msg> {
    tokio::select! {
        biased;
        _ = kill.notified() => None,
        m = in_rx.recv() => m,
    }
}

/// Persists a submission and only then makes it runnable, so a client that is
/// told "accepted" can rely on the job surviving a crash, and a client that is
/// told "failed" can rely on nothing having run.
///
/// With a `request_id`, the submission is idempotent: the key is committed in
/// the same transaction as the job, a repeat of a committed key returns that
/// job, and a repeat that arrives while the first attempt is still being
/// committed waits for its outcome (so two concurrent submits with one key
/// create one job).
async fn submit(shared: &Arc<Shared>, spec: JobSpec, request_id: Option<String>) -> Msg {
    let mut claim = None;
    if let Some(rid) = request_id {
        if rid.is_empty() || rid.len() > MAX_REQUEST_ID {
            return Msg::Error {
                message: format!("request id must be 1 to {MAX_REQUEST_ID} bytes long"),
            };
        }
        loop {
            let mut wait = {
                let mut st = shared.lock();
                match st.submissions.get(&rid) {
                    Some(Submission::Done { id, tasks }) => {
                        info!(job = id, request_id = %rid, "duplicate submit, returning existing job");
                        return Msg::Submitted {
                            id: *id,
                            tasks: *tasks,
                        };
                    }
                    Some(Submission::InFlight(rx)) => rx.clone(),
                    None => {
                        let (tx, rx) = watch::channel(());
                        st.submissions.insert(rid.clone(), Submission::InFlight(rx));
                        claim = Some(KeyClaim {
                            shared,
                            rid: rid.clone(),
                            _wake: tx,
                        });
                        break;
                    }
                }
            };
            // Resolves when the other attempt ends (its sender is dropped);
            // then look again.
            let _ = wait.changed().await;
        }
    }
    if let Err(message) = validate_artifact_spec(&spec) {
        return Msg::Error { message };
    }
    let created = crate::scheduler::now_unix_ms();
    let reserved = shared.lock().sched.reserve_job(&spec);
    let (id, tasks) = match reserved {
        Ok(x) => x,
        Err(message) => return Msg::Error { message },
    };
    // Validated (including the raw length of the dependency lists): store
    // them canonical, so no later view re-sorts repeats.
    let mut spec = spec;
    spec.normalize_dependencies();
    // Inputs must all be in the hub; pin them for the job before it exists,
    // so no blob GC can take them between this check and the first task.
    if let Some(md) = spec.inputs {
        let hub = shared.hub.clone();
        let pinned = tokio::task::spawn_blocking(move || hub.pin_inputs(id, &md))
            .await
            .unwrap_or_else(|e| Err(format!("internal error: {e}")));
        if let Err(message) = pinned {
            return Msg::Error { message };
        }
    }
    let unpin_inputs = |shared: &Shared| {
        if spec.inputs.is_some() {
            let hub = shared.hub.clone();
            tokio::task::spawn_blocking(move || hub.store.unpin(&hub::job_owner(id)));
        }
    };
    let (id, tasks, ack) = {
        let st = shared.lock();
        let mut ops = match Op::insert_job_spec(id, &spec, created) {
            Ok(op) => vec![
                op,
                Op::SetMeta {
                    key: persist::NEXT_JOB_KEY.into(),
                    value: st.sched.next_job_id().to_string(),
                },
            ],
            Err(e) => {
                drop(st);
                unpin_inputs(shared);
                return Msg::Error {
                    message: format!("cannot encode job: {e:#}"),
                };
            }
        };
        if let Some(c) = &claim {
            ops.push(Op::InsertSubmission {
                request_id: c.rid.clone(),
                job_id: id,
            });
        }
        (id, tasks, shared.persister.send_acked(ops))
    };
    match ack.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            unpin_inputs(shared);
            return Msg::Error {
                message: format!("job not saved, nothing was run: {e}"),
            };
        }
        Err(_) => {
            unpin_inputs(shared);
            return Msg::Error {
                message: "job not saved, nothing was run: storage stopped".into(),
            };
        }
    }
    let mut st = shared.lock();
    let name = spec.name.clone();
    if let Err(e) = st.sched.restore_job(id, spec, created, false, Vec::new()) {
        error!(job = id, "saved job could not be created: {e}");
        return Msg::Error {
            message: format!("internal error creating job {id}: {e}"),
        };
    }
    if let Some(c) = &claim {
        st.submissions
            .insert(c.rid.clone(), Submission::Done { id, tasks });
    }
    info!(job = id, %name, tasks, "job submitted");
    // A dependency may have finished (or been deleted) while the submission
    // was being committed: the job is then released or cancelled at once.
    let mut ops = Vec::new();
    let mut done = Vec::new();
    handle_dep_events(shared, &mut st, &mut ops, &mut done);
    if !ops.is_empty() {
        persist_ops(shared, ops, done);
    }
    dispatch(&mut st);
    drop(st);
    drop(claim);
    Msg::Submitted { id, tasks }
}

/// Exclusive right to commit a submission under one idempotency key. On drop
/// it removes the key's `InFlight` entry if the attempt did not end in
/// `Done` (so a retry can try again), and wakes every waiter.
struct KeyClaim<'a> {
    shared: &'a Shared,
    rid: String,
    _wake: watch::Sender<()>,
}

impl Drop for KeyClaim<'_> {
    fn drop(&mut self) {
        let mut st = self.shared.lock();
        if let Some(Submission::InFlight(_)) = st.submissions.get(&self.rid) {
            st.submissions.remove(&self.rid);
        }
    }
}

/// Answers the 1.1 admin requests about the hub store.
async fn artifact_request(shared: &Shared, req: Msg) -> Msg {
    let hub = shared.hub.clone();
    let r = tokio::task::spawn_blocking(move || match req {
        Msg::ArtifactStatus => hub.stats().map(|stats| Msg::ArtifactStatusReport { stats }),
        Msg::ArtifactGc { min_idle_secs } => {
            hub.gc(Duration::from_secs(min_idle_secs))
                .map(|r| Msg::ArtifactGcReport {
                    deleted: r.deleted,
                    freed_bytes: r.freed_bytes,
                    remaining_bytes: r.remaining_bytes,
                })
        }
        other => Err(anyhow::anyhow!("unsupported request: {other:?}")),
    })
    .await;
    match r {
        Ok(Ok(m)) => m,
        Ok(Err(e)) => Msg::Error {
            message: format!("{e:#}"),
        },
        Err(e) => Msg::Error {
            message: format!("internal error: {e}"),
        },
    }
}

/// Answers the worker-token admin requests. Create and revoke reply only
/// once the change is committed.
async fn token_request(shared: &Shared, req: Msg) -> Msg {
    let err = |message: String| Msg::Error { message };
    let now = crate::scheduler::now_unix_ms();
    match req {
        Msg::TokenCreate { name, expires_secs } => {
            let expires_ms = match expires_secs {
                None => None,
                Some(s) if s == 0 || s > tokens::MAX_EXPIRES_SECS => {
                    return err("expiry must be between 1 second and 100 years".into())
                }
                Some(s) => Some(now + s * 1000),
            };
            let checked = shared.tokens().check_new(name.as_deref());
            if let Err(e) = checked {
                return err(e);
            }
            let new = tokens::generate(name, now, expires_ms);
            let ack = shared.persister.send_acked(vec![new.record.insert_op()]);
            if let Err(e) = ack_result(ack).await {
                return err(format!("token not created: {e}"));
            }
            // Usable only from here, after the commit.
            let inserted = shared.tokens().insert(new.record.clone());
            if let Err(e) = inserted {
                error!(token = %new.record.id, "committed token not registered: {e}");
                return err(format!("token not created: {e}"));
            }
            info!(
                token = %new.record.id,
                name = new.record.name.as_deref().unwrap_or(""),
                expires_ms = ?new.record.expires_ms,
                "worker token created"
            );
            Msg::TokenCreated {
                token: new.token,
                info: new.record.info(Vec::new()),
            }
        }
        Msg::TokenList => {
            let st = shared.lock();
            let mut by_cred: HashMap<&Credential, Vec<WorkerRef>> = HashMap::new();
            for (&id, c) in &st.conns {
                let name = st
                    .sched
                    .worker(id)
                    .map(|w| w.info.name.clone())
                    .unwrap_or_default();
                by_cred
                    .entry(&c.credential)
                    .or_default()
                    .push(WorkerRef { id, name });
            }
            for v in by_cred.values_mut() {
                v.sort_by_key(|w| w.id);
            }
            let reg = shared.tokens();
            let tokens = reg
                .records()
                .into_iter()
                .map(|r| {
                    let workers = by_cred
                        .remove(&Credential::Token(r.id.clone()))
                        .unwrap_or_default();
                    r.info(workers)
                })
                .collect();
            Msg::TokenListReport {
                tokens,
                shared_token_enabled: reg.shared_enabled(),
                shared_token_workers: by_cred.remove(&Credential::Shared).unwrap_or_default(),
            }
        }
        Msg::TokenRevoke { token } => {
            // Fail closed: refuse the token in memory first, then end its
            // sessions, and only acknowledge once the revocation is on disk.
            let (id, revoked_ms, disconnected) = match revoke_token(shared, &token, now) {
                Ok(x) => x,
                Err(e) => return err(e),
            };
            let cred = Credential::Token(id.clone());
            warn!(token = %id, disconnected, "worker token revoked");
            let ack = shared.persister.send_acked(vec![Op::RevokeWorkerToken {
                id: id.clone(),
                revoked_ms,
            }]);
            if let Err(e) = ack_result(ack).await {
                return err(format!(
                    "token {id} is refused and its workers were disconnected, but the \
                     revocation was not saved and would be undone by a restart \
                     (run the revoke again): {e}"
                ));
            }
            // Wait (briefly) for the sessions to be torn down, so on reply
            // their tasks are already requeued.
            let deadline = Instant::now() + REVOKE_SETTLE;
            while Instant::now() < deadline
                && shared.lock().conns.values().any(|c| c.credential == cred)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let info = shared.tokens().get(&id).map(|r| r.info(Vec::new()));
            match info {
                Some(info) => Msg::TokenRevoked { info, disconnected },
                None => err(format!("token {id} vanished")),
            }
        }
        other => err(format!("unsupported request: {other:?}")),
    }
}

/// Answers one admin request. A returned ack must be awaited (with
/// [`settle_cancel`] for the jobs listed beside it) before replying.
fn handle_client(shared: &Arc<Shared>, req: Msg) -> (Msg, Option<(Ack, Vec<JobId>)>) {
    let mut st = shared.lock();
    match req {
        Msg::Submit { .. } => unreachable!("handled by submit()"),
        Msg::Status => {
            let mut workers: Vec<WorkerView> = st
                .sched
                .workers()
                .map(|w| {
                    let c = st.conns.get(&w.id);
                    WorkerView {
                        id: w.id,
                        info: w.info.clone(),
                        addr: c.map(|c| c.addr.to_string()).unwrap_or_default(),
                        busy_slots: w.busy_slots,
                        reserved_mem_mb: w.reserved_mem_mb,
                        running: w.inflight.len(),
                        completed: w.completed,
                        failed: w.failed,
                        connected_secs: c.map(|c| c.connected.elapsed().as_secs()).unwrap_or(0),
                        busy_gpus: w.busy_gpus.iter().copied().collect(),
                        token: c.and_then(|c| match &c.credential {
                            Credential::Shared => None,
                            Credential::Token(id) => Some(TokenRef {
                                id: id.clone(),
                                name: shared.tokens().get(id).and_then(|r| r.name.clone()),
                            }),
                        }),
                    }
                })
                .collect();
            workers.sort_by_key(|w| w.id);
            let total = st.sched.jobs().count();
            let mut jobs: Vec<_> = st
                .sched
                .jobs()
                .filter(|j| !j.is_finished())
                .take(STATUS_UNFINISHED)
                .map(|j| j.view())
                .collect();
            let mut done: Vec<_> = st
                .sched
                .jobs()
                .filter(|j| j.is_finished())
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .take(STATUS_FINISHED)
                .map(|j| j.view())
                .collect();
            jobs.append(&mut done);
            jobs.sort_by_key(|j| j.id);
            let stuck: HashSet<_> = st.sched.unschedulable_jobs().into_iter().collect();
            let no_space = shared.hub.jobs_waiting_for_space();
            let queued: Vec<JobId> = jobs
                .iter()
                .filter(|j| j.pending > 0)
                .map(|j| j.id)
                .collect();
            let mut waits = st.sched.wait_reasons(&queued, STATUS_WAIT_REASONS);
            for j in &mut jobs {
                j.wait_reasons = waits.remove(&j.id).unwrap_or_default();
                j.no_eligible_worker = stuck.contains(&j.id);
                st.annotate(j, &no_space);
            }
            let jobs_omitted = total - jobs.len();
            (
                Msg::StatusReport {
                    workers,
                    jobs,
                    jobs_omitted,
                },
                None,
            )
        }
        Msg::JobQuery {
            id,
            tasks,
            failed_only,
            output,
            limit,
            offset,
        } => {
            let cap = if output {
                REPORT_LIMIT_WITH_OUTPUT
            } else {
                REPORT_LIMIT
            };
            let limit = if tasks {
                limit.unwrap_or(cap).min(cap)
            } else {
                0
            };
            let resp = match st
                .sched
                .task_views_from(id, failed_only, output, offset, limit)
            {
                Some((mut job, mut tasks, mut truncated)) => {
                    st.annotate(&mut job, &shared.hub.jobs_waiting_for_space());
                    job.wait_reasons = st
                        .sched
                        .wait_reasons(&[id], 1)
                        .remove(&id)
                        .unwrap_or_default();
                    // Cap by bytes as well as rows: escaped output can grow
                    // several-fold in JSON.
                    let mut bytes = 0;
                    if let Some(cut) = tasks.iter().position(|t| {
                        bytes += serde_json::to_vec(t).map(|v| v.len()).unwrap_or(0);
                        bytes > REPORT_BYTES
                    }) {
                        tasks.truncate(cut);
                        truncated = true;
                    }
                    Msg::JobReport {
                        job,
                        tasks,
                        truncated,
                    }
                }
                None => Msg::Error {
                    message: format!("no job {id}"),
                },
            };
            (resp, None)
        }
        Msg::CancelJob { id } => match st.sched.cancel(id) {
            Some(aborts) => {
                info!(job = id, running = aborts.len(), "job cancelled");
                for (worker, abort) in aborts {
                    if let Some(c) = st.conns.get(&worker) {
                        let _ = c.tx.send(abort.into());
                    }
                }
                let mut ops = vec![Op::MarkCancelled { id, reason: None }];
                let mut done = Vec::new();
                let State {
                    sched, finished, ..
                } = &mut *st;
                if let Some(j) = sched.job(id) {
                    if finished.check_cancel(j, &mut ops) {
                        done.push(id);
                    }
                }
                // If this repeats a cancel that was not saved, the cancels
                // of dependent jobs were lost with it.
                for j in sched.cancelled_dependents(id) {
                    let from = ops.len();
                    ops.push(Op::MarkCancelled {
                        id: j.id,
                        reason: j.cancel_reason.clone(),
                    });
                    if !finished.is_marked(j.id) && finished.check_cancel(j, &mut ops) {
                        done.push(j.id);
                    } else {
                        ops.truncate(from);
                    }
                }
                // Jobs depending on it are cancelled with it, in the same
                // acknowledged batch.
                handle_dep_events(shared, &mut st, &mut ops, &mut done);
                let ack = shared.persister.send_acked(ops);
                (Msg::Ok, Some((ack, done)))
            }
            None => (
                Msg::Error {
                    message: format!("no job {id}"),
                },
                None,
            ),
        },
        other => (
            Msg::Error {
                message: format!("unsupported request: {other:?}"),
            },
            None,
        ),
    }
}

/// Keeps the last `max` bytes of `s` (on a UTF-8 boundary).
fn keep_tail(s: &mut String, max: usize) {
    if s.len() <= max {
        return;
    }
    let mut start = s.len() - max;
    while !s.is_char_boundary(start) {
        start += 1;
    }
    s.drain(..start);
}

/// Cuts a worker-supplied result down to sizes the coordinator is willing to
/// keep, whatever the worker sent.
fn bound_result(r: &mut crate::protocol::TaskResult, tail: usize) {
    keep_tail(&mut r.stdout_tail, tail);
    keep_tail(&mut r.stderr_tail, tail);
    if let Some(e) = &mut r.error {
        keep_tail(e, MAX_ERROR);
    }
    if r.worker.len() > MAX_WORKER_NAME {
        let mut end = MAX_WORKER_NAME;
        while !r.worker.is_char_boundary(end) {
            end -= 1;
        }
        r.worker.truncate(end);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 1.2.1: IPv6 peers share a handshake budget per /64; IPv4 and
    /// IPv4-mapped peers per address.
    #[test]
    fn handshake_buckets() {
        let a: std::net::IpAddr = "2001:db8:1:2:aaaa::1".parse().unwrap();
        let b: std::net::IpAddr = "2001:db8:1:2:ffff:1:2:3".parse().unwrap();
        let c: std::net::IpAddr = "2001:db8:1:3::1".parse().unwrap();
        assert_eq!(handshake_bucket(a), handshake_bucket(b));
        assert_ne!(handshake_bucket(a), handshake_bucket(c));
        let v4: std::net::IpAddr = "192.168.1.10".parse().unwrap();
        let mapped: std::net::IpAddr = "::ffff:192.168.1.10".parse().unwrap();
        assert_eq!(handshake_bucket(v4), v4);
        assert_eq!(handshake_bucket(mapped), v4);
        for lan in ["fd12:3456:789a:1::5", "fe80::1c2b:3a4d:5e6f:7081"] {
            let ip: std::net::IpAddr = lan.parse().unwrap();
            assert_eq!(handshake_bucket(ip), ip, "{lan} is limited per address");
        }
    }

    /// Review 1.2: every released `inputs_from` job used to build its
    /// manifest at once (all of them right after a restart).
    #[tokio::test(flavor = "multi_thread")]
    async fn input_builds_are_bounded() {
        use std::sync::atomic::AtomicUsize;
        let gate = Arc::new(Semaphore::new(MAX_CONCURRENT_INPUT_BUILDS));
        let now = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let mut set = JoinSet::new();
        for _ in 0..12 {
            let (gate, now, peak) = (gate.clone(), now.clone(), peak.clone());
            set.spawn(async move {
                gated_blocking(&gate, move || {
                    let n = now.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(n, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(30));
                    now.fetch_sub(1, Ordering::SeqCst);
                })
                .await
                .unwrap()
            });
        }
        while set.join_next().await.is_some() {}
        let peak = peak.load(Ordering::SeqCst);
        assert!(
            (1..=MAX_CONCURRENT_INPUT_BUILDS).contains(&peak),
            "{peak} builds ran at once"
        );
    }

    /// Review 1.2: a session told to end (revoked token, eviction) must not
    /// have frames it had queued processed; `select!` without `biased`
    /// picks either ready branch at random.
    #[tokio::test]
    async fn a_killed_worker_session_processes_no_queued_message() {
        for _ in 0..200 {
            let (tx, mut rx) = mpsc::channel(4);
            let kill = Notify::new();
            tx.send(Msg::Heartbeat { running: 0 }).await.unwrap();
            kill.notify_one();
            assert!(next_worker_msg(&mut rx, &kill).await.is_none());
        }
        // Without a kill, messages flow.
        let (tx, mut rx) = mpsc::channel(4);
        let kill = Notify::new();
        tx.send(Msg::Heartbeat { running: 0 }).await.unwrap();
        assert!(next_worker_msg(&mut rx, &kill).await.is_some());
        drop(tx);
        assert!(next_worker_msg(&mut rx, &kill).await.is_none());
    }

    /// Review 1.2: the data handshake checks the token, then attaches to
    /// the worker session. A revoke that completes in between (registry
    /// updated, sessions signalled) used to be missed: the receiver was
    /// subscribed after the signal, so the data connection stayed open.
    #[tokio::test(flavor = "multi_thread")]
    async fn data_connection_cannot_attach_after_a_revoke() {
        let tmp = tempfile::tempdir().unwrap();
        let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(tmp.path()))
            .await
            .unwrap();
        let shared = c.shared.clone();
        let new = tokens::generate(None, 1, None);
        let id = new.record.id.clone();
        shared.tokens().insert(new.record).unwrap();
        let cred = Credential::Token(id.clone());
        let (tx, _rx) = mpsc::unbounded_channel();
        let now = Instant::now();
        shared.lock().conns.insert(
            7,
            Conn {
                tx,
                kill: Arc::new(Notify::new()),
                addr: "127.0.0.1:1".parse().unwrap(),
                connected: now,
                last_seen: now,
                session: "s3cret".into(),
                credential: cred.clone(),
                revoked: watch::channel(()).0,
            },
        );
        // Handshake step 1: the token is valid.
        assert_eq!(shared.verify_worker(&new.token), Ok(cred.clone()));
        let ok = attach_data_session(&shared, &cred, 7, "s3cret").unwrap();
        assert!(!ok.has_changed().unwrap());
        assert!(attach_data_session(&shared, &cred, 7, "wrong").is_err());
        // The revoke runs completely before step 2 ...
        assert_eq!(revoke_token(&shared, &id, 2), Ok((id.clone(), 2, 1)));
        assert!(ok.has_changed().unwrap(), "an attached one is signalled");
        // ... so step 2 refuses instead of attaching to a missed signal.
        let e = attach_data_session(&shared, &cred, 7, "s3cret").unwrap_err();
        assert!(e.contains("revoked"), "{e}");
    }

    /// A result that arrived just as the token was revoked ended the session
    /// before it was counted, and the revoke said that it had disconnected 0
    /// workers.
    #[tokio::test]
    async fn revoke_counts_a_session_that_notices_it_first() {
        let tmp = tempfile::tempdir().unwrap();
        let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(tmp.path()))
            .await
            .unwrap();
        let shared = c.shared.clone();
        for round in 0..300 {
            let new = tokens::generate(None, 1, None);
            let id = new.record.id.clone();
            shared.tokens().insert(new.record).unwrap();
            let cred = Credential::Token(id.clone());
            let now = Instant::now();
            shared.lock().conns.insert(
                7,
                Conn {
                    tx: mpsc::unbounded_channel().0,
                    kill: Arc::new(Notify::new()),
                    addr: "127.0.0.1:1".parse().unwrap(),
                    connected: now,
                    last_seen: now,
                    session: "s3cret".into(),
                    credential: cred.clone(),
                    revoked: watch::channel(()).0,
                },
            );
            // What a session does for every result.
            let s = shared.clone();
            let (up_tx, up) = std::sync::mpsc::channel();
            let session = std::thread::spawn(move || loop {
                let mut st = s.lock();
                if !s.tokens().still_valid(&cred, 2) {
                    st.conns.remove(&7);
                    return;
                }
                drop(st);
                let _ = up_tx.send(());
            });
            up.recv().unwrap();
            let (_, _, disconnected) = revoke_token(&shared, &id, 2).unwrap();
            assert_eq!(disconnected, 1, "round {round}");
            session.join().unwrap();
        }
    }

    #[test]
    fn keep_tail_respects_utf8() {
        let mut s = "aé".repeat(10);
        keep_tail(&mut s, 5);
        assert!(s.len() <= 5 && s.ends_with('é'));
        let mut short = "hi".to_string();
        keep_tail(&mut short, 10);
        assert_eq!(short, "hi");
    }

    #[test]
    fn oversized_results_are_bounded() {
        let task = crate::protocol::TaskSpec {
            job: 1,
            slot: 0,
            index: 0,
            attempt: 1,
            lease: 1,
            command: "x".into(),
            cpus: 1,
            timeout_secs: None,
            cwd: None,
            env: vec![],
            inputs: None,
            collect: vec![],
            max_output_bytes: None,
            gpus: vec![],
            service: None,
            isolation: Default::default(),
            broker: None,
        };
        let mut r = crate::protocol::TaskResult::for_task(&task, "w".repeat(10_000));
        r.stdout_tail = "x".repeat(15 * 1024 * 1024);
        r.stderr_tail = "\u{1b}[A".repeat(100_000);
        r.error = Some("e".repeat(100_000));
        bound_result(&mut r, MAX_TAIL);
        assert!(r.stdout_tail.len() <= MAX_TAIL);
        assert!(r.stderr_tail.len() <= MAX_TAIL);
        assert!(r.error.unwrap().len() <= MAX_ERROR);
        assert!(r.worker.len() <= MAX_WORKER_NAME);
    }
}
