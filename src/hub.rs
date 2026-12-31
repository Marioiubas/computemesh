//! The coordinator's artifact hub: the [`BlobStore`] at
//! `<state_dir>/artifacts`, the server side of data connections, the
//! authorization rules for them, and the checks behind lease-fenced output
//! publication.
//!
//! Every byte of input and output passes through here (no worker-to-worker
//! transfer in 1.1), so the coordinator's disk and network are the
//! bottleneck of a busy mesh; see `docs/TRANSFER_PROTOCOL.md`.
//!
//! # Authorization (see also `docs/security-model.md`)
//!
//! * **Admin** data connections (admin token) may ask `Missing`, upload any
//!   blob or manifest (subject to the store's quota and size limits), and
//!   download a blob only if some job references it, i.e. it is pinned by an
//!   owner `job:<id>` (a job's inputs and its published outputs are).
//! * **Worker** data connections (worker token, plus the worker id and
//!   session secret of a live worker connection) name one lease. On the
//!   hello *and on every request* the lease must be `Running` on that worker
//!   (`Scheduler::running_lease`). The worker may then download only the
//!   task's input manifest and the blobs it lists, and upload only if the
//!   task collects outputs, within its output budget; everything it uploads
//!   or asks about is pinned `candidate:<lease>`, which never makes it
//!   downloadable by anyone.
//!
//! [`authorize`] is the pure decision function; the server gathers the
//! [`Facts`] it needs.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, bail, Result};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Semaphore;
use tracing::{debug, warn};

use crate::artifacts::{
    ArtifactError, BlobStore, Digest, GcPolicy, GcReport, UploadId, DEFAULT_MAX_OUTPUT_BYTES,
    MAX_MANIFEST_BYTES, MAX_OUTPUT_FILES,
};
use crate::protocol::{
    read_chunk, read_msg, send_msg, write_chunk, ArtifactStats, JobId, Lease, Msg, TaskResult,
    WorkerId, MAX_CHUNK, MAX_MISSING_DIGESTS,
};
use crate::turns::{Turn, Turns, MIN_WAIT_BYTES};

/// Concurrent worker data connections the coordinator serves.
pub const MAX_DATA_CONNS: usize = 64;
/// Concurrent admin data connections, a separate pool so that workers can
/// never starve `cmesh submit --input` and `cmesh fetch` completely.
pub const MAX_ADMIN_DATA_CONNS: usize = 8;
/// Concurrent data connections one lease may hold.
pub const MAX_CONNS_PER_LEASE: usize = 4;
/// Concurrent data connections one worker (control session) may hold,
/// across all its leases.
pub const MAX_CONNS_PER_WORKER: usize = 16;
/// Input sets (manifest digest plus its blobs) kept in memory.
const INPUT_SET_CACHE: usize = 32;
/// How long a data connection waits for a free slot before being refused.
const DATA_QUEUE_WAIT: Duration = Duration::from_secs(30);
/// A data connection with no request (or a stream with no chunk) for this
/// long is closed.
pub const DATA_IDLE: Duration = Duration::from_secs(60);
/// How long to keep reading an upload that was refused midway.
const REFUSED_DRAIN: Duration = Duration::from_secs(10);
/// Prefix of every "try again later" refusal; clients retry these.
pub const BUSY: &str = "coordinator busy";
/// Prefix of every refusal because the coordinator's disk is full. Workers
/// keep finished outputs and try again until there is space.
pub const DISK_FULL: &str = "coordinator disk full";
/// Default output limit per task when the job sets none.
pub fn default_max_output_bytes() -> u64 {
    DEFAULT_MAX_OUTPUT_BYTES
}
/// Upload allowance per lease on top of its output limit, for the manifest:
/// enough for the largest output manifest the hub accepts
/// ([`MAX_OUTPUT_FILES`] entries with 1024-byte paths).
const MANIFEST_ALLOWANCE: u64 = MAX_OUTPUT_FILES as u64 * 1280 + 4096;

/// Pin owner of everything a job references (inputs and published outputs).
pub fn job_owner(job: JobId) -> String {
    format!("job:{job}")
}

/// Pin owner of what a worker uploaded for one lease, before publication.
pub fn candidate_owner(lease: Lease) -> String {
    format!("candidate:{lease}")
}

/// Who is on the other end of a data connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Principal {
    Admin,
    Worker { worker: WorkerId, lease: Lease },
}

/// A current lease as seen by the scheduler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseInfo {
    pub job: JobId,
    pub slot: usize,
    pub inputs: Option<Digest>,
    pub collects: bool,
    pub max_output_bytes: Option<u64>,
}

/// What the coordinator knows about leases and worker sessions.
pub trait Leases: Send + Sync {
    /// `Some` iff `lease` is `Running` on `worker` right now.
    fn running(&self, worker: WorkerId, lease: Lease) -> Option<LeaseInfo>;

    /// Whether `lease` may wait for its turn to be sent large inputs
    /// ([`crate::turns`]): it is running, and `worker` runs no task with a
    /// time limit. Such a task may be waiting for the same download.
    fn may_wait(&self, worker: WorkerId, lease: Lease) -> bool;
}

/// One data operation, as far as authorization is concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataOp {
    Missing,
    Put { manifest: bool },
    Get { manifest: bool },
}

/// Facts about the requested digest and the caller's lease.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Facts {
    /// The worker's lease is running (always true for admins).
    pub lease: Option<LeaseInfo>,
    /// The digest is pinned by some `job:*` owner.
    pub job_referenced: bool,
    /// The digest is the lease's input manifest or listed in it.
    pub in_lease_inputs: bool,
    /// The digest *is* the lease's input manifest.
    pub is_lease_input_manifest: bool,
}

/// The authorization decision for one request. Pure.
pub fn authorize(p: &Principal, op: DataOp, f: &Facts) -> Result<(), String> {
    match p {
        Principal::Admin => match op {
            DataOp::Missing | DataOp::Put { .. } => Ok(()),
            DataOp::Get { .. } if f.job_referenced => Ok(()),
            DataOp::Get { .. } => {
                Err("not authorized: blob is not an input or output of any job".into())
            }
        },
        Principal::Worker { lease, .. } => {
            let Some(l) = &f.lease else {
                return Err(format!(
                    "not authorized: lease {lease} is not running on this worker"
                ));
            };
            match op {
                DataOp::Missing | DataOp::Put { .. } if l.collects => Ok(()),
                DataOp::Missing | DataOp::Put { .. } => Err(format!(
                    "not authorized: the task of lease {lease} collects no outputs"
                )),
                DataOp::Get { manifest: true } if f.is_lease_input_manifest => Ok(()),
                DataOp::Get { manifest: false } if f.in_lease_inputs => Ok(()),
                DataOp::Get { .. } => Err(format!(
                    "not authorized: blob is not an input of the task of lease {lease}"
                )),
            }
        }
    }
}

/// Configuration of the hub.
#[derive(Debug, Clone)]
pub struct HubConfig {
    /// Unpinned blobs idle at least this long are deleted by the blob GC
    /// that runs after job GC.
    pub gc_min_idle: Duration,
    /// Abandoned resumable uploads are dropped after this.
    pub upload_idle: Duration,
    /// Large new input files are sent to this many workers at a time, or more
    /// while the link has room (0: to all at once). See [`crate::turns`].
    pub input_workers: usize,
    /// Never more than `input_workers`, room or not. For tests.
    #[doc(hidden)]
    pub input_workers_fixed: bool,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            gc_min_idle: Duration::from_secs(3600),
            upload_idle: Duration::from_secs(600),
            input_workers: crate::turns::DEFAULT_INPUT_WORKERS,
            input_workers_fixed: false,
        }
    }
}

pub struct Hub {
    pub store: BlobStore,
    pub cfg: HubConfig,
    /// Slots for worker data connections.
    conns: Arc<Semaphore>,
    /// Separate slots for admin data connections.
    admin_conns: Arc<Semaphore>,
    /// Whose turn it is to be sent large inputs.
    pub turns: Arc<Turns>,
    per_lease: Counter<Lease>,
    per_worker: Counter<WorkerId>,
    open_conns: AtomicUsize,
    uploaded_bytes: AtomicU64,
    uploaded_blobs: AtomicU64,
    downloaded_bytes: AtomicU64,
    /// Input manifest digest -> manifest digest plus every blob it lists
    /// (a small LRU cache: a big input set can hold a million digests).
    input_sets: Mutex<InputSets>,
    /// Upload declarations per lease, against its output budget.
    lease_budgets: Mutex<HashMap<Lease, LeaseBudget>>,
}

/// What a lease has declared it will upload: each distinct `(digest, size)`
/// counts once, so retries and resumes do not eat into the budget.
#[derive(Default)]
struct LeaseBudget {
    used: u64,
    declared: HashSet<(Digest, u64)>,
    /// An upload of this lease once failed because the disk was full. From
    /// then on the free space is checked before each upload, so that retries
    /// of a large one do not fill the disk again and again.
    was_full: bool,
    /// The job, while the lease waits for disk space.
    waiting: Option<JobId>,
}

/// A small least-recently-used cache of input sets.
#[derive(Default)]
struct InputSets {
    tick: u64,
    map: HashMap<Digest, (u64, Arc<HashSet<Digest>>)>,
}

impl InputSets {
    fn get(&mut self, d: &Digest) -> Option<Arc<HashSet<Digest>>> {
        self.tick += 1;
        let t = self.tick;
        self.map.get_mut(d).map(|(used, s)| {
            *used = t;
            s.clone()
        })
    }

    fn insert(&mut self, d: Digest, s: Arc<HashSet<Digest>>) {
        self.tick += 1;
        self.map.insert(d, (self.tick, s));
        while self.map.len() > INPUT_SET_CACHE {
            let oldest = self
                .map
                .iter()
                .min_by_key(|(_, (t, _))| *t)
                .map(|(k, _)| *k)
                .expect("non-empty");
            self.map.remove(&oldest);
        }
    }
}

/// Counts concurrent connections per key, with a cap.
struct Counter<K>(Arc<Mutex<HashMap<K, usize>>>);

impl<K: std::hash::Hash + Eq + Copy + Send + 'static> Counter<K> {
    fn new() -> Self {
        Counter(Arc::default())
    }

    /// A slot for `key` if fewer than `max` are taken; released on drop.
    fn try_take(&self, key: K, max: usize) -> Option<CounterGuard<K>> {
        let mut m = lock(&self.0);
        let n = m.entry(key).or_default();
        if *n >= max {
            return None;
        }
        *n += 1;
        Some(CounterGuard(self.0.clone(), key))
    }

    fn get(&self, key: &K) -> usize {
        lock(&self.0).get(key).copied().unwrap_or(0)
    }
}

struct CounterGuard<K: std::hash::Hash + Eq>(Arc<Mutex<HashMap<K, usize>>>, K);

impl<K: std::hash::Hash + Eq> Drop for CounterGuard<K> {
    fn drop(&mut self) {
        let mut m = lock(&self.0);
        if let Some(n) = m.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                m.remove(&self.1);
            }
        }
    }
}

/// Releases a sender's claim on its upload when the request ends, however
/// it ends (finished, error, dropped connection), so the same holder can
/// resume the partial upload later.
struct Claim {
    store: BlobStore,
    id: UploadId,
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.store.release_upload(&self.id);
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Upload holder name (who may resume a partial upload) of a principal.
fn holder(p: &Principal) -> String {
    match p {
        Principal::Admin => "admin".into(),
        Principal::Worker { lease, .. } => format!("lease:{lease}"),
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| anyhow!("blocking task failed: {e}"))
}

/// Error text for the client, with the store's quota errors spelled out.
fn store_err(e: &ArtifactError) -> String {
    match e {
        ArtifactError::QuotaExceeded { needed, available } => format!(
            "coordinator artifact store quota exceeded: need {needed} bytes, {available} \
             available (free space with `cmesh artifacts gc`, or raise --artifacts-max-bytes)"
        ),
        ArtifactError::TooLarge { limit } => format!(
            "blob exceeds the coordinator's per-blob limit of {limit} bytes \
             (--artifacts-max-blob-bytes)"
        ),
        ArtifactError::DigestMismatch { expected, actual } => {
            format!("upload rejected: content hashes to {actual}, not the announced {expected}")
        }
        full if full.is_disk_full() => format!("{DISK_FULL}: {full}"),
        other => other.to_string(),
    }
}

impl Hub {
    pub fn new(store: BlobStore, cfg: HubConfig) -> Self {
        Self {
            store,
            turns: Turns::new(cfg.input_workers, cfg.input_workers_fixed),
            cfg,
            conns: Arc::new(Semaphore::new(MAX_DATA_CONNS)),
            admin_conns: Arc::new(Semaphore::new(MAX_ADMIN_DATA_CONNS)),
            per_lease: Counter::new(),
            per_worker: Counter::new(),
            open_conns: AtomicUsize::new(0),
            uploaded_bytes: AtomicU64::new(0),
            uploaded_blobs: AtomicU64::new(0),
            downloaded_bytes: AtomicU64::new(0),
            input_sets: Mutex::new(InputSets::default()),
            lease_budgets: Mutex::new(HashMap::new()),
        }
    }

    /// Open data connections of `lease` (tests and diagnostics).
    pub fn lease_connections(&self, lease: Lease) -> usize {
        self.per_lease.get(&lease)
    }

    /// Input sets currently cached (tests and diagnostics).
    pub fn cached_input_sets(&self) -> usize {
        lock(&self.input_sets).map.len()
    }

    pub fn stats(&self) -> Result<ArtifactStats> {
        let s = self.store.stats()?;
        Ok(ArtifactStats {
            blob_count: s.blob_count,
            total_bytes: s.total_bytes,
            max_total_bytes: self.store.config().max_total_bytes,
            reserved_bytes: s.reserved_bytes,
            active_uploads: s.active_uploads,
            uploaded_bytes: self.uploaded_bytes.load(Ordering::Relaxed),
            uploaded_blobs: self.uploaded_blobs.load(Ordering::Relaxed),
            downloaded_bytes: self.downloaded_bytes.load(Ordering::Relaxed),
            data_connections: self.open_conns.load(Ordering::Relaxed),
        })
    }

    /// Deletes every unpinned blob idle for at least `min_idle`.
    pub fn gc(&self, min_idle: Duration) -> Result<GcReport> {
        Ok(self.store.gc(&GcPolicy {
            target_bytes: Some(0),
            min_idle,
        })?)
    }

    /// The input manifest digest plus every blob it lists (cached).
    pub fn input_set(&self, manifest: &Digest) -> Result<Arc<HashSet<Digest>>> {
        if let Some(s) = lock(&self.input_sets).get(manifest) {
            return Ok(s);
        }
        let m = self.store.get_manifest(manifest)?;
        let mut set: HashSet<Digest> = m.blob_digests().into_iter().collect();
        set.insert(*manifest);
        let set = Arc::new(set);
        lock(&self.input_sets).insert(*manifest, set.clone());
        Ok(set)
    }

    /// Pins a job's inputs (`job:<id>`) and checks every blob is present.
    /// Blocking. On error nothing stays pinned for the job.
    pub fn pin_inputs(&self, job: JobId, manifest: &Digest) -> Result<(), String> {
        let owner = job_owner(job);
        let r = (|| -> Result<(), String> {
            self.store
                .pin(manifest, &owner)
                .map_err(|e| store_err(&e))?;
            let m = match self.store.get_manifest(manifest) {
                Ok(m) => m,
                Err(ArtifactError::NotFound(_)) => {
                    return Err(format!(
                        "input manifest {manifest} is not in the coordinator's artifact \
                         store; upload the inputs first"
                    ))
                }
                Err(e) => return Err(format!("input manifest {manifest}: {}", store_err(&e))),
            };
            self.store
                .pin_manifest(&m, Some(manifest), &owner)
                .map_err(|e| store_err(&e))?;
            let missing = self.store.missing(&m).map_err(|e| store_err(&e))?;
            if let Some(first) = missing.first() {
                return Err(format!(
                    "{} input blob(s) missing from the coordinator's artifact store \
                     (first: {first}); upload the inputs first",
                    missing.len()
                ));
            }
            Ok(())
        })();
        if r.is_err() {
            let _ = self.store.unpin(&owner);
        }
        r
    }

    /// Ends a lease's claim on the hub: unpins its candidates and forgets
    /// its upload budget. Blocking.
    ///
    /// Partial uploads of the lease that no connection is streaming are
    /// aborted (their quota reservation is released at once). An upload
    /// still streaming finishes, but the data connection notices the lease
    /// ended right after pinning it and unpins it again
    /// ([`Self::confirm_candidates`]), so nothing stays pinned.
    pub fn release_lease(&self, lease: Lease) {
        lock(&self.lease_budgets).remove(&lease);
        self.turns.forget(lease);
        if let Err(e) = self.store.unpin(&candidate_owner(lease)) {
            warn!(lease, "cannot unpin candidates: {e}");
        }
        self.store
            .abort_unclaimed_uploads_of(&holder(&Principal::Worker { worker: 0, lease }));
    }

    /// Called by a worker connection right after it pinned `digests` as
    /// candidates of its lease: if the lease is no longer running, the pins
    /// are undone. Together with [`Self::release_lease`] running only after
    /// the lease stopped running, this closes the race where an upload that
    /// finishes after the release re-pins `candidate:<lease>` forever:
    /// either this check sees the lease running (and the later release
    /// unpins), or it sees it ended and unpins itself. Blocking.
    fn confirm_candidates(&self, leases: &dyn Leases, p: &Principal, digests: &[Digest]) {
        let Principal::Worker { worker, lease } = p else {
            return;
        };
        if leases.running(*worker, *lease).is_some() {
            return;
        }
        let owner = candidate_owner(*lease);
        for d in digests {
            if let Err(e) = self.store.unpin_one(d, &owner) {
                warn!(lease, "cannot unpin late candidate: {e}");
            }
        }
        lock(&self.lease_budgets).remove(lease);
        self.store.abort_unclaimed_uploads_of(&holder(p));
    }

    /// Error text for a request that failed with `e`. If that is because the
    /// disk is full, remembers that the worker's lease now waits for space.
    fn refusal(&self, leases: &dyn Leases, p: &Principal, e: &ArtifactError) -> String {
        if let (true, Principal::Worker { worker, lease }) = (e.is_disk_full(), p) {
            if let Some(info) = leases.running(*worker, *lease) {
                let mut all = lock(&self.lease_budgets);
                let b = all.entry(*lease).or_default();
                b.was_full = true;
                let since = b.waiting.replace(info.job);
                drop(all);
                if since.is_none() {
                    warn!(
                        job = info.job,
                        lease,
                        "no disk space for the outputs of a finished task, it waits for some: {e}"
                    );
                }
                // It may have ended (and been released) in between.
                if leases.running(*worker, *lease).is_none() {
                    lock(&self.lease_budgets).remove(lease);
                }
            }
        }
        store_err(e)
    }

    /// An upload of `p` was stored: it no longer waits for disk space.
    fn space_found(&self, p: &Principal) {
        if let Principal::Worker { lease, .. } = p {
            if let Some(b) = lock(&self.lease_budgets).get_mut(lease) {
                b.waiting = None;
            }
        }
    }

    /// Jobs with finished tasks whose outputs wait for disk space.
    pub fn jobs_waiting_for_space(&self) -> HashSet<JobId> {
        lock(&self.lease_budgets)
            .values()
            .filter_map(|b| b.waiting)
            .collect()
    }

    /// Digests a worker may learn are present (and skip uploading): its
    /// task's input set and what its lease already holds as candidates.
    /// Anything else is reported missing, so `missing` and `put` are not an
    /// oracle for other jobs' blobs. Blocking.
    fn worker_known(
        &self,
        lease: Lease,
        info: &LeaseInfo,
    ) -> Result<HashSet<Digest>, ArtifactError> {
        let mut known: HashSet<Digest> = self
            .store
            .pins(&candidate_owner(lease))?
            .into_iter()
            .collect();
        if let Some(inputs) = info.inputs {
            if let Ok(set) = self.input_set(&inputs) {
                known.extend(set.iter().copied());
            }
        }
        Ok(known)
    }

    /// [`Self::worker_known`] for one digest, without listing every
    /// candidate (a lease may upload 100,000 files). Blocking.
    fn worker_knows(
        &self,
        lease: Lease,
        info: &LeaseInfo,
        d: &Digest,
    ) -> Result<bool, ArtifactError> {
        let owner = candidate_owner(lease);
        if self.store.pin_owners(d)?.contains(&owner) {
            return Ok(true);
        }
        Ok(info
            .inputs
            .and_then(|i| self.input_set(&i).ok())
            .is_some_and(|s| s.contains(d)))
    }

    /// Publishes accepted outputs: pins them `job:<id>`, then releases the
    /// lease's candidates. Blocking.
    pub fn publish(&self, job: JobId, lease: Lease, outputs: &Digest) -> Result<()> {
        let m = self.store.get_manifest(outputs)?;
        self.store
            .pin_manifest(&m, Some(outputs), &job_owner(job))?;
        self.release_lease(lease);
        Ok(())
    }

    /// Verifies a worker's reported outputs before the scheduler sees the
    /// result, then fixes the result accordingly (see [`OutputsCheck`]).
    /// Blocking. Everything the manifest names is pinned
    /// `candidate:<lease>` first, so nothing checked here can be collected
    /// before it is published or released.
    pub fn check_outputs(
        &self,
        collects: bool,
        max_output_bytes: Option<u64>,
        r: &TaskResult,
    ) -> OutputsCheck {
        if !r.success || !collects {
            return OutputsCheck::Ignore;
        }
        let Some(md) = r.outputs else {
            return OutputsCheck::Reject(
                "the job collects outputs but the worker reported none".into(),
            );
        };
        let owner = candidate_owner(r.lease);
        let check = || -> Result<(), String> {
            // What the lease uploaded is pinned already. Pinning only the
            // rest means nothing has to be written for a regular result, so
            // a disk that filled up meanwhile cannot reject it.
            let pinned: HashSet<Digest> = self
                .store
                .pins(&owner)
                .map_err(|e| store_err(&e))?
                .into_iter()
                .collect();
            if !pinned.contains(&md) {
                self.store.pin(&md, &owner).map_err(|e| store_err(&e))?;
            }
            let m = self
                .store
                .get_manifest(&md)
                .map_err(|e| format!("output manifest {md}: {}", store_err(&e)))?;
            // The same limit workers collect with.
            if m.len() > MAX_OUTPUT_FILES {
                return Err(format!(
                    "outputs have {} files, over the limit of {MAX_OUTPUT_FILES}",
                    m.len()
                ));
            }
            let mut rest = m.blob_digests();
            rest.retain(|d| !pinned.contains(d));
            if !rest.is_empty() {
                self.store
                    .pin_all(&rest, &owner)
                    .map_err(|e| store_err(&e))?;
            }
            if let Some(d) = self.store.missing(&m).map_err(|e| store_err(&e))?.first() {
                return Err(format!("output blob {d} was never uploaded"));
            }
            let limit = max_output_bytes.unwrap_or_else(default_max_output_bytes);
            if m.total_size() > limit {
                return Err(format!(
                    "outputs total {} bytes, over the job's limit of {limit}",
                    m.total_size()
                ));
            }
            Ok(())
        };
        match check() {
            Ok(()) => OutputsCheck::Valid(md),
            Err(e) => OutputsCheck::Reject(e),
        }
    }

    // ------------------------------------------------------------- server

    /// Serves one authenticated data connection until it closes, idles out
    /// or breaks the protocol. `principal` was authenticated by the caller
    /// (token, and for workers the session secret).
    ///
    /// Connection limits: a lease may hold [`MAX_CONNS_PER_LEASE`] data
    /// connections and a worker [`MAX_CONNS_PER_WORKER`]; past that the
    /// connection is refused at once with a [`BUSY`] reason (clients retry
    /// with backoff). Worker connections then share [`MAX_DATA_CONNS`]
    /// slots and admin connections a separate pool of
    /// [`MAX_ADMIN_DATA_CONNS`], waiting up to 30 s for one.
    pub async fn serve<R, W>(
        self: Arc<Self>,
        leases: Arc<dyn Leases>,
        principal: Principal,
        mut rd: R,
        mut wr: W,
        welcome: Msg,
    ) -> Result<()>
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let caps = match &principal {
            Principal::Admin => Ok(None),
            Principal::Worker { worker, lease } => {
                match self.per_lease.try_take(*lease, MAX_CONNS_PER_LEASE) {
                    None => Err(format!(
                        "{BUSY}: lease {lease} already has {MAX_CONNS_PER_LEASE} data connections"
                    )),
                    Some(l) => match self.per_worker.try_take(*worker, MAX_CONNS_PER_WORKER) {
                        None => Err(format!(
                            "{BUSY}: this worker already has {MAX_CONNS_PER_WORKER} data connections"
                        )),
                        Some(w) => Ok(Some((l, w))),
                    },
                }
            }
        };
        let _caps = match caps {
            Ok(c) => c,
            Err(reason) => {
                send_msg(&mut wr, &Msg::Rejected { reason }).await?;
                return Ok(());
            }
        };
        let pool = match &principal {
            Principal::Admin => self.admin_conns.clone(),
            Principal::Worker { .. } => self.conns.clone(),
        };
        let permit = match tokio::time::timeout(DATA_QUEUE_WAIT, pool.acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => {
                send_msg(
                    &mut wr,
                    &Msg::Rejected {
                        reason: format!("{BUSY}: too many data connections"),
                    },
                )
                .await?;
                return Ok(());
            }
        };
        let facts_for_lease = |p: &Principal| match p {
            Principal::Admin => None,
            Principal::Worker { worker, lease } => leases.running(*worker, *lease),
        };
        if let Principal::Worker { lease, .. } = &principal {
            if facts_for_lease(&principal).is_none() {
                let reason = format!("lease {lease} is not running on this worker");
                send_msg(&mut wr, &Msg::Rejected { reason }).await?;
                return Ok(());
            }
        }
        send_msg(&mut wr, &welcome).await?;
        self.open_conns.fetch_add(1, Ordering::Relaxed);
        struct Open<'a>(
            &'a AtomicUsize,
            #[allow(dead_code)] tokio::sync::OwnedSemaphorePermit,
        );
        impl Drop for Open<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        let _open = Open(&self.open_conns, permit);
        // Kept until the connection closes: a worker fetches all inputs of a
        // task over one connection.
        let mut turn: Option<Turn> = None;

        loop {
            let req = match tokio::time::timeout(DATA_IDLE, read_msg(&mut rd)).await {
                Ok(Ok(Some(m))) => m,
                Ok(Ok(None)) => return Ok(()),
                Ok(Err(e)) => return Err(e),
                Err(_) => bail!("data connection idle for {DATA_IDLE:?}"),
            };
            let lease = facts_for_lease(&principal);
            // A worker's lease is re-checked on every request: once it ends
            // (result accepted, worker evicted, job cancelled), the
            // connection can do nothing more.
            let mut facts = Facts {
                lease: lease.clone(),
                ..Facts::default()
            };
            match req {
                Msg::Missing { digests } => {
                    if let Err(e) = authorize(&principal, DataOp::Missing, &facts) {
                        deny_req(&mut wr, e).await?;
                        return Ok(());
                    }
                    if digests.len() > MAX_MISSING_DIGESTS {
                        deny_req(
                            &mut wr,
                            format!("at most {MAX_MISSING_DIGESTS} digests per request"),
                        )
                        .await?;
                        return Ok(());
                    }
                    let hub = self.clone();
                    let (p, ls) = (principal.clone(), leases.clone());
                    let r = blocking(move || -> Result<Vec<Digest>, ArtifactError> {
                        let Principal::Worker { lease, .. } = &p else {
                            return hub.store.missing_of(&digests);
                        };
                        // A worker only learns about digests it already
                        // knows (its inputs, its own candidates); those are
                        // pinned first, then checked, so what is reported
                        // present cannot be collected before the result is
                        // decided. Everything else is reported missing and
                        // nothing else is pinned.
                        let info = lease_info(&facts);
                        let known = hub.worker_known(*lease, info)?;
                        let (mine, others): (Vec<Digest>, Vec<Digest>) =
                            digests.iter().partition(|d| known.contains(d));
                        hub.store.pin_all(&mine, &candidate_owner(*lease))?;
                        hub.confirm_candidates(&*ls, &p, &mine);
                        let mut missing = hub.store.missing_of(&mine)?;
                        missing.extend(others);
                        missing.sort();
                        missing.dedup();
                        Ok(missing)
                    })
                    .await?;
                    match r {
                        Ok(missing) => send_msg(&mut wr, &Msg::MissingReply { missing }).await?,
                        Err(e) => {
                            let e = self.refusal(&*leases, &principal, &e);
                            deny_req(&mut wr, e).await?;
                            return Ok(());
                        }
                    }
                }
                Msg::PutBlob { digest, size } | Msg::PutManifest { digest, size } => {
                    let manifest = matches!(req, Msg::PutManifest { .. });
                    if let Err(e) = authorize(&principal, DataOp::Put { manifest }, &facts) {
                        deny_req(&mut wr, e).await?;
                        return Ok(());
                    }
                    if manifest && size > MAX_MANIFEST_BYTES {
                        deny_req(
                            &mut wr,
                            format!("manifest larger than {MAX_MANIFEST_BYTES} bytes"),
                        )
                        .await?;
                        return Ok(());
                    }
                    let known = match &principal {
                        Principal::Worker { lease, .. } => {
                            let l = lease_info(&facts).clone();
                            let budget = l
                                .max_output_bytes
                                .unwrap_or_else(default_max_output_bytes)
                                .saturating_add(MANIFEST_ALLOWANCE);
                            // Each distinct (digest, size) counts once, so a
                            // retry or resume costs nothing; together they
                            // also cap what the lease can reserve in quota.
                            let within = {
                                let mut all = lock(&self.lease_budgets);
                                let b = all.entry(*lease).or_default();
                                if b.declared.contains(&(digest, size)) {
                                    true
                                } else if b.used.saturating_add(size) <= budget {
                                    b.used += size;
                                    b.declared.insert((digest, size));
                                    true
                                } else {
                                    false
                                }
                            };
                            if !within {
                                deny_req(
                                    &mut wr,
                                    format!(
                                        "upload over the task's output budget of {budget} bytes"
                                    ),
                                )
                                .await?;
                                return Ok(());
                            }
                            let (hub, lease) = (self.clone(), *lease);
                            let known =
                                blocking(move || hub.worker_knows(lease, &l, &digest)).await?;
                            match known {
                                Ok(k) => Some(k),
                                Err(e) => {
                                    let e = self.refusal(&*leases, &principal, &e);
                                    deny_req(&mut wr, e).await?;
                                    return Ok(());
                                }
                            }
                        }
                        Principal::Admin => None,
                    };
                    let r = self
                        .handle_put(
                            &mut rd, &mut wr, &principal, &leases, digest, size, manifest, known,
                        )
                        .await;
                    if r.is_err() && facts_for_lease(&principal).is_none() {
                        if let Principal::Worker { lease, .. } = &principal {
                            // The lease is over: its partial upload can never
                            // be resumed, release the reservation now.
                            lock(&self.lease_budgets).remove(lease);
                            let (store, h) = (self.store.clone(), holder(&principal));
                            let _ = blocking(move || store.abort_unclaimed_uploads_of(&h)).await;
                        }
                    }
                    r?;
                }
                Msg::GetBlob { digest, offset } | Msg::GetManifest { digest, offset } => {
                    let manifest = matches!(req, Msg::GetManifest { .. });
                    match &principal {
                        Principal::Admin => {
                            let store = self.store.clone();
                            let owners = blocking(move || store.pin_owners(&digest)).await?;
                            facts.job_referenced = owners
                                .map(|o| o.iter().any(|o| o.starts_with("job:")))
                                .unwrap_or(false);
                        }
                        Principal::Worker { .. } => {
                            if let Some(inputs) = facts.lease.as_ref().and_then(|l| l.inputs) {
                                facts.is_lease_input_manifest = inputs == digest;
                                let hub = self.clone();
                                let set = blocking(move || hub.input_set(&inputs)).await?;
                                facts.in_lease_inputs =
                                    set.map(|s| s.contains(&digest)).unwrap_or(false);
                            }
                        }
                    }
                    if let Err(e) = authorize(&principal, DataOp::Get { manifest }, &facts) {
                        deny_req(&mut wr, e).await?;
                        return Ok(());
                    }
                    if let (Principal::Worker { worker, lease }, false) =
                        (&principal, manifest || !self.turns.is_on())
                    {
                        let store = self.store.clone();
                        let size = blocking(move || store.size(&digest)).await?;
                        let rest = size.ok().flatten().unwrap_or(0).saturating_sub(offset);
                        if rest >= MIN_WAIT_BYTES && !turn.as_ref().is_some_and(Turn::is_valid) {
                            drop(turn.take());
                            let may = || leases.may_wait(*worker, *lease);
                            turn = self.turns.wait(*worker, *lease, may).await;
                            // The task may have ended meanwhile.
                            facts.lease = facts_for_lease(&principal);
                            if let Err(e) = authorize(&principal, DataOp::Get { manifest }, &facts)
                            {
                                deny_req(&mut wr, e).await?;
                                return Ok(());
                            }
                        }
                    }
                    self.handle_get(&mut wr, digest, offset, turn.as_ref())
                        .await?;
                }
                other => {
                    let name = format!("{other:?}");
                    let name: String = name.chars().take(40).collect();
                    deny_req(
                        &mut wr,
                        format!("unexpected request on a data connection: {name}"),
                    )
                    .await?;
                    return Ok(());
                }
            }
        }
    }

    /// One `put_blob`/`put_manifest`. `known` is `None` for admins and, for
    /// workers, whether the digest is one the lease may learn is present
    /// ([`Self::worker_known`]).
    ///
    /// Every sender streams into its own upload ([`BlobStore::claim_upload`]),
    /// so concurrent senders of the same new digest never disturb each other:
    /// the first to finish publishes, the others are verified in full and
    /// then deduplicated, and every one of them gets `stored`.
    #[allow(clippy::too_many_arguments)]
    async fn handle_put<R, W>(
        self: &Arc<Self>,
        rd: &mut R,
        wr: &mut W,
        principal: &Principal,
        leases: &Arc<dyn Leases>,
        digest: Digest,
        size: u64,
        manifest: bool,
        known: Option<bool>,
    ) -> Result<()>
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let err = |message: String| Msg::Error { message };
        let owner = match principal {
            Principal::Worker { lease, .. } => Some(candidate_owner(*lease)),
            Principal::Admin => None,
        };
        // Already here: deduplicated, nothing to send. A worker only gets
        // this shortcut for digests it may know about; for anything else it
        // has to send the bytes (which proves it has them) and the hub
        // deduplicates after verifying them.
        if known != Some(false) {
            let store = self.store.clone();
            let o = owner.clone();
            let present = blocking(move || -> Result<bool, ArtifactError> {
                match &o {
                    Some(o) => store.pin(&digest, o),
                    None => store.has(&digest),
                }
            })
            .await?;
            if owner.is_some() {
                self.confirm_async(leases, principal, digest).await?;
            }
            match present {
                Ok(true) => {
                    if manifest {
                        if let Err(e) = self.check_manifest(digest).await {
                            send_msg(wr, &err(e)).await?;
                            return Ok(());
                        }
                    }
                    self.space_found(principal);
                    return send_msg(wr, &Msg::Stored { digest, size }).await;
                }
                Ok(false) => {}
                Err(e) => return send_msg(wr, &err(self.refusal(&**leases, principal, &e))).await,
            }
        }
        let was_full = match principal {
            Principal::Worker { lease, .. } => lock(&self.lease_budgets)
                .get(lease)
                .is_some_and(|b| b.was_full),
            Principal::Admin => false,
        };
        let store = self.store.clone();
        let h = holder(principal);
        let begun = blocking(move || {
            if was_full {
                store.check_space(size)?;
            }
            let id = store.claim_upload(digest, size, &h)?;
            Ok::<_, ArtifactError>((id, store.upload_offset(&id)?))
        })
        .await?;
        let (id, mut pos) = match begun {
            Ok(x) => x,
            Err(e) => return send_msg(wr, &err(self.refusal(&**leases, principal, &e))).await,
        };
        // Released however this request ends, so the partial upload stays
        // resumable by the same holder.
        let _claim = Claim {
            store: self.store.clone(),
            id,
        };
        send_msg(wr, &Msg::UploadOffset { offset: pos }).await?;
        let mut buf = Vec::with_capacity(MAX_CHUNK);
        loop {
            let more = match tokio::time::timeout(DATA_IDLE, read_chunk(rd, &mut buf)).await {
                Ok(Ok(m)) => m,
                // Disconnect or stall: keep the partial upload so the sender
                // can resume; housekeeping expires abandoned ones.
                Ok(Err(e)) => return Err(e),
                Err(_) => bail!("upload stalled for {DATA_IDLE:?}"),
            };
            if !more {
                break;
            }
            let n = buf.len() as u64;
            let store = self.store.clone();
            let data = std::mem::take(&mut buf);
            let (r, data) = blocking(move || (store.write_at(&id, pos, &data), data)).await?;
            buf = data;
            match r {
                Ok(p) => {
                    self.uploaded_bytes
                        .fetch_add(p.saturating_sub(pos).min(n), Ordering::Relaxed);
                    pos = p;
                }
                Err(e) => {
                    if e.is_disk_full() {
                        // Give back the space it took: others need it, and
                        // this sender may wait for long.
                        let store = self.store.clone();
                        let _ = blocking(move || store.abort_upload(&id)).await?;
                    }
                    send_msg(wr, &err(self.refusal(&**leases, principal, &e))).await?;
                    // Closing with unread data would reset the connection,
                    // and the sender might never see why.
                    let drain = async { while let Ok(true) = read_chunk(rd, &mut buf).await {} };
                    let _ = tokio::time::timeout(REFUSED_DRAIN, drain).await;
                    bail!("upload of {digest} rejected: {e}");
                }
            }
        }
        let store = self.store.clone();
        let o = owner.clone();
        let finished = blocking(move || store.finish_upload(&id, o.as_deref())).await?;
        if owner.is_some() {
            self.confirm_async(leases, principal, digest).await?;
        }
        if let Err(e) = finished {
            debug!(%digest, "upload rejected: {e}");
            return send_msg(wr, &err(self.refusal(&**leases, principal, &e))).await;
        }
        self.uploaded_blobs.fetch_add(1, Ordering::Relaxed);
        if manifest {
            if let Err(e) = self.check_manifest(digest).await {
                return send_msg(wr, &err(e)).await;
            }
        }
        self.space_found(principal);
        send_msg(wr, &Msg::Stored { digest, size }).await
    }

    /// [`Self::confirm_candidates`] for one digest, off the async runtime.
    async fn confirm_async(
        self: &Arc<Self>,
        leases: &Arc<dyn Leases>,
        principal: &Principal,
        digest: Digest,
    ) -> Result<()> {
        let (hub, ls, p) = (self.clone(), leases.clone(), principal.clone());
        blocking(move || hub.confirm_candidates(&*ls, &p, &[digest])).await
    }

    async fn check_manifest(&self, digest: Digest) -> Result<(), String> {
        let store = self.store.clone();
        match blocking(move || store.get_manifest(&digest)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(format!("not a valid manifest: {}", store_err(&e))),
            Err(e) => Err(e.to_string()),
        }
    }

    async fn handle_get<W: AsyncWrite + Unpin>(
        &self,
        wr: &mut W,
        digest: Digest,
        offset: u64,
        turn: Option<&Turn>,
    ) -> Result<()> {
        let store = self.store.clone();
        let reader = match blocking(move || store.open_from(&digest, offset)).await? {
            Ok(r) => r,
            Err(e) => {
                return send_msg(
                    wr,
                    &Msg::Error {
                        message: store_err(&e),
                    },
                )
                .await
            }
        };
        let size = reader.len();
        // Small files say nothing about the link, and must not keep others
        // waiting.
        let large = size.saturating_sub(offset) >= MIN_WAIT_BYTES;
        let sending = turn.filter(|_| large).map(Turn::sending);
        send_msg(wr, &Msg::Sending { size, offset }).await?;
        let mut reader = Some(reader);
        let mut buf = Vec::with_capacity(MAX_CHUNK);
        loop {
            let mut r = reader.take().expect("reader present");
            let mut b = std::mem::take(&mut buf);
            let (r, b, n) = blocking(move || {
                use std::io::Read;
                b.clear();
                b.resize(MAX_CHUNK, 0);
                let mut n = 0;
                while n < b.len() {
                    match r.read(&mut b[n..]) {
                        Ok(0) => break,
                        Ok(k) => n += k,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                        Err(e) => return Err(e),
                    }
                }
                Ok((r, b, n))
            })
            .await?
            // A blob that no longer matches its digest: drop the connection
            // rather than end the stream normally; the receiver verifies.
            .map_err(|e| anyhow!("reading {digest}: {e}"))?;
            reader = Some(r);
            buf = b;
            write_chunk(wr, &buf[..n]).await?;
            if let Some(s) = &sending {
                s.sent(n);
            }
            self.downloaded_bytes.fetch_add(n as u64, Ordering::Relaxed);
            if n == 0 {
                return Ok(());
            }
        }
    }
}

async fn deny_req<W: AsyncWrite + Unpin>(wr: &mut W, message: String) -> Result<()> {
    send_msg(wr, &Msg::Error { message }).await
}

fn lease_info(f: &Facts) -> &LeaseInfo {
    f.lease
        .as_ref()
        .expect("authorized worker request has a lease")
}

/// Outcome of [`Hub::check_outputs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputsCheck {
    /// Nothing to publish: the result failed, or the job collects nothing
    /// (any reported outputs are dropped).
    Ignore,
    /// The manifest and every blob are in the hub, within limits.
    Valid(Digest),
    /// The result claims success but its outputs are unusable: the attempt
    /// is turned into a (retryable) failure.
    Reject(String),
}

impl OutputsCheck {
    /// Rewrites `r` to match the check: only a `Valid` result keeps its
    /// outputs; a `Reject` becomes a failed attempt.
    pub fn apply(&self, r: &mut TaskResult) {
        match self {
            OutputsCheck::Valid(d) => r.outputs = Some(*d),
            OutputsCheck::Ignore => r.outputs = None,
            OutputsCheck::Reject(why) => {
                r.success = false;
                r.outputs = None;
                r.error = Some(format!("outputs rejected: {why}"));
            }
        }
    }
}

/// What to do with a lease's candidates once [`crate::scheduler::Scheduler::complete`]
/// has decided on its result. Pure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Publication {
    /// Pin these outputs `job:<id>` (after the result is committed), then
    /// unpin the candidates.
    Publish {
        job: JobId,
        lease: Lease,
        outputs: Digest,
    },
    /// Unpin the candidates: nothing of this lease is ever published.
    Release { lease: Lease },
}

pub fn publication(outcome: crate::scheduler::Completion, r: &TaskResult) -> Publication {
    match (outcome, r.outputs) {
        (crate::scheduler::Completion::Accepted, Some(outputs)) if r.success => {
            Publication::Publish {
                job: r.job,
                lease: r.lease,
                outputs,
            }
        }
        _ => Publication::Release { lease: r.lease },
    }
}

/// After [`Hub::publish`] failed: is it worth trying again? Not if the
/// output manifest is gone or damaged.
pub fn publish_may_succeed_later(e: &anyhow::Error) -> bool {
    use crate::artifacts::ArtifactError as E;
    match e.downcast_ref::<E>() {
        Some(E::Io(io)) => io.kind() != std::io::ErrorKind::NotFound,
        Some(E::Index(_)) | None => true,
        Some(_) => false,
    }
}

/// Startup reconciliation of pins with the restored jobs. Blocking.
///
/// * `candidate:<lease>` owners whose lease produced a committed, successful
///   result with outputs (crash between commit and publication) are
///   published to `job:<id>`; every candidate is then released (no lease of
///   an earlier incarnation can ever be completed).
/// * `job:<id>` owners of jobs that no longer exist (deleted while the
///   coordinator was down, or a submit that never committed) are unpinned.
///
/// `published(lease)` returns the job and outputs of a committed successful
/// result carrying that lease; `job_exists(id)` whether the job is restored.
pub fn reconcile_pins(
    store: &BlobStore,
    published: impl Fn(Lease) -> Option<(JobId, Digest)>,
    job_exists: impl Fn(JobId) -> bool,
) -> Result<(usize, usize)> {
    let mut republished = 0;
    for owner in store.owners_with_prefix("candidate:")? {
        if let Some(lease) = owner
            .strip_prefix("candidate:")
            .and_then(|s| s.parse().ok())
        {
            if let Some((job, md)) = published(lease) {
                match store.get_manifest(&md) {
                    Ok(m) => {
                        store.pin_manifest(&m, Some(&md), &job_owner(job))?;
                        republished += 1;
                    }
                    Err(e) => warn!(job, %md, "published outputs unreadable: {e}"),
                }
            }
        }
        store.unpin(&owner)?;
    }
    let mut dropped = 0;
    for owner in store.owners_with_prefix("job:")? {
        let exists = owner
            .strip_prefix("job:")
            .and_then(|s| s.parse::<JobId>().ok())
            .is_some_and(&job_exists);
        if !exists {
            store.unpin(&owner)?;
            dropped += 1;
        }
    }
    Ok((republished, dropped))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifacts::Manifest;
    use crate::scheduler::Completion;

    fn lease() -> LeaseInfo {
        LeaseInfo {
            job: 1,
            slot: 0,
            inputs: Some(Digest::of_bytes(b"m")),
            collects: true,
            max_output_bytes: None,
        }
    }

    #[test]
    fn admin_may_upload_but_only_download_job_artifacts() {
        let a = Principal::Admin;
        let none = Facts::default();
        assert!(authorize(&a, DataOp::Missing, &none).is_ok());
        assert!(authorize(&a, DataOp::Put { manifest: false }, &none).is_ok());
        assert!(authorize(&a, DataOp::Put { manifest: true }, &none).is_ok());
        assert!(authorize(&a, DataOp::Get { manifest: false }, &none).is_err());
        assert!(authorize(&a, DataOp::Get { manifest: true }, &none).is_err());
        let referenced = Facts {
            job_referenced: true,
            ..Facts::default()
        };
        assert!(authorize(&a, DataOp::Get { manifest: false }, &referenced).is_ok());
        assert!(authorize(&a, DataOp::Get { manifest: true }, &referenced).is_ok());
    }

    #[test]
    fn worker_needs_a_running_lease_for_anything() {
        let w = Principal::Worker {
            worker: 3,
            lease: 7,
        };
        let dead = Facts {
            lease: None,
            job_referenced: true,
            in_lease_inputs: true,
            is_lease_input_manifest: true,
        };
        for op in [
            DataOp::Missing,
            DataOp::Put { manifest: false },
            DataOp::Get { manifest: false },
            DataOp::Get { manifest: true },
        ] {
            let e = authorize(&w, op, &dead).unwrap_err();
            assert!(e.contains("lease 7 is not running"), "{e}");
        }
    }

    #[test]
    fn worker_downloads_only_its_inputs() {
        let w = Principal::Worker {
            worker: 3,
            lease: 7,
        };
        let mut f = Facts {
            lease: Some(lease()),
            // Being referenced by *some* job is not enough for a worker.
            job_referenced: true,
            ..Facts::default()
        };
        assert!(authorize(&w, DataOp::Get { manifest: false }, &f).is_err());
        assert!(authorize(&w, DataOp::Get { manifest: true }, &f).is_err());
        f.in_lease_inputs = true;
        assert!(authorize(&w, DataOp::Get { manifest: false }, &f).is_ok());
        // A blob of the input set is not the input manifest.
        assert!(authorize(&w, DataOp::Get { manifest: true }, &f).is_err());
        f.is_lease_input_manifest = true;
        assert!(authorize(&w, DataOp::Get { manifest: true }, &f).is_ok());
    }

    #[test]
    fn worker_uploads_only_for_collecting_tasks() {
        let w = Principal::Worker {
            worker: 3,
            lease: 7,
        };
        let mut l = lease();
        let f = Facts {
            lease: Some(l.clone()),
            ..Facts::default()
        };
        assert!(authorize(&w, DataOp::Put { manifest: false }, &f).is_ok());
        assert!(authorize(&w, DataOp::Missing, &f).is_ok());
        l.collects = false;
        let f = Facts {
            lease: Some(l),
            ..Facts::default()
        };
        assert!(authorize(&w, DataOp::Put { manifest: true }, &f).is_err());
        // Nor can it pin candidates through `Missing`.
        assert!(authorize(&w, DataOp::Missing, &f).is_err());
    }

    fn result(success: bool, outputs: Option<Digest>) -> TaskResult {
        TaskResult {
            job: 4,
            slot: 0,
            index: 1,
            attempt: 1,
            lease: 99,
            worker: "w".into(),
            success,
            exit_code: Some(0),
            duration_ms: 1,
            stdout_tail: String::new(),
            stderr_tail: String::new(),
            error: None,
            outputs,
            started: None,
            usage: None,
        }
    }

    #[test]
    fn only_accepted_successful_results_publish() {
        let d = Digest::of_bytes(b"out");
        assert_eq!(
            publication(Completion::Accepted, &result(true, Some(d))),
            Publication::Publish {
                job: 4,
                lease: 99,
                outputs: d
            }
        );
        for (outcome, r) in [
            (Completion::Stale, result(true, Some(d))),
            (Completion::Released, result(true, Some(d))),
            (Completion::Accepted, result(false, Some(d))),
            (Completion::Accepted, result(true, None)),
        ] {
            assert_eq!(
                publication(outcome, &r),
                Publication::Release { lease: 99 },
                "{outcome:?} {r:?}"
            );
        }
    }

    #[test]
    fn checks_rewrite_results() {
        let d = Digest::of_bytes(b"out");
        let mut r = result(true, Some(d));
        OutputsCheck::Reject("bad".into()).apply(&mut r);
        assert!(!r.success && r.outputs.is_none());
        assert_eq!(r.error.as_deref(), Some("outputs rejected: bad"));
        let mut r = result(true, Some(d));
        OutputsCheck::Ignore.apply(&mut r);
        assert!(r.success && r.outputs.is_none());
        let mut r = result(true, None);
        OutputsCheck::Valid(d).apply(&mut r);
        assert_eq!(r.outputs, Some(d));
    }

    fn hub() -> (tempfile::TempDir, Hub) {
        let tmp = tempfile::tempdir().unwrap();
        let store = BlobStore::open_dir(
            tmp.path().join("a"),
            crate::artifacts::StoreConfig {
                durable: false,
                ..Default::default()
            },
        )
        .unwrap();
        (tmp, Hub::new(store, HubConfig::default()))
    }

    fn put_manifest(store: &BlobStore, files: &[(&str, &[u8])]) -> Digest {
        let mut entries = Vec::new();
        for (p, c) in files {
            let (d, n) = store.put_reader(*c, None, None).unwrap();
            entries.push(crate::artifacts::Entry {
                digest: d,
                executable: false,
                path: crate::artifacts::RelPath::parse(p).unwrap(),
                size: n,
            });
        }
        store
            .put_manifest(&Manifest::new(entries).unwrap(), None)
            .unwrap()
    }

    /// The disk fills up between a worker's upload and its result: the
    /// result still counts, and inputs can still be read.
    #[test]
    fn a_full_disk_neither_rejects_uploaded_outputs_nor_stops_reads() {
        let (_t, h) = hub();
        let md = put_manifest(&h.store, &[("a", b"A"), ("b", b"B")]);
        let m = h.store.get_manifest(&md).unwrap();
        h.store
            .pin_manifest(&m, Some(&md), &candidate_owner(99))
            .unwrap();
        h.store.set_index_full(true);
        let r = result(true, Some(md));
        assert_eq!(h.check_outputs(true, None, &r), OutputsCheck::Valid(md));
        for d in m.blob_digests() {
            h.store.open(&d).unwrap();
        }
        let e = h.publish(4, 99, &md).unwrap_err();
        assert!(publish_may_succeed_later(&e), "{e:#}");
        h.store.set_index_full(false);
        h.publish(4, 99, &md).unwrap();
        assert_eq!(h.store.pins(&job_owner(4)).unwrap().len(), 3);
    }

    struct Running(Mutex<bool>);

    impl Leases for Running {
        fn running(&self, _: WorkerId, _: Lease) -> Option<LeaseInfo> {
            lock(&self.0).then(lease)
        }
        fn may_wait(&self, _: WorkerId, _: Lease) -> bool {
            *lock(&self.0)
        }
    }

    /// Which leases wait for space: only running ones, until something of
    /// theirs is stored or they end.
    #[test]
    fn leases_wait_for_space_until_stored_or_released() {
        let (_t, h) = hub();
        let on = Running(Mutex::new(true));
        let w = Principal::Worker {
            worker: 3,
            lease: 7,
        };
        let full = || ArtifactError::Io(std::io::ErrorKind::StorageFull.into());
        let waiting = || h.jobs_waiting_for_space().into_iter().collect::<Vec<_>>();
        assert!(h.refusal(&on, &w, &full()).starts_with(DISK_FULL));
        assert_eq!(waiting(), [1]);
        h.space_found(&w);
        assert!(waiting().is_empty());
        h.refusal(&on, &w, &full());
        h.release_lease(7);
        assert!(waiting().is_empty());

        // Other errors, other senders and ended leases do not wait.
        let e = h.refusal(&on, &w, &ArtifactError::TooLarge { limit: 1 });
        assert!(!e.starts_with(DISK_FULL), "{e}");
        assert!(h
            .refusal(&on, &Principal::Admin, &full())
            .starts_with(DISK_FULL));
        *lock(&on.0) = false;
        h.refusal(&on, &w, &full());
        assert!(waiting().is_empty() && lock(&h.lease_budgets).is_empty());
    }

    #[test]
    fn publication_state_machine_against_a_store() {
        let (_t, h) = hub();
        let md = put_manifest(&h.store, &[("out/a.png", b"A"), ("out/b.png", b"B")]);
        let mut r = result(true, Some(md));
        // Valid outputs: pinned as candidates while the result is decided.
        let check = h.check_outputs(true, None, &r);
        assert_eq!(check, OutputsCheck::Valid(md));
        assert_eq!(h.store.pins(&candidate_owner(99)).unwrap().len(), 3);
        check.apply(&mut r);
        // Accepted -> published under job:4, candidates released.
        match publication(Completion::Accepted, &r) {
            Publication::Publish {
                job,
                lease,
                outputs,
            } => h.publish(job, lease, &outputs).unwrap(),
            other => panic!("{other:?}"),
        }
        assert_eq!(h.store.pins(&job_owner(4)).unwrap().len(), 3);
        assert!(h.store.pins(&candidate_owner(99)).unwrap().is_empty());

        // Stale: candidates released, nothing published.
        let mut r2 = result(true, Some(md));
        r2.job = 5;
        r2.lease = 100;
        h.check_outputs(true, None, &r2);
        assert!(!h.store.pins(&candidate_owner(100)).unwrap().is_empty());
        assert_eq!(
            publication(Completion::Stale, &r2),
            Publication::Release { lease: 100 }
        );
        h.release_lease(100);
        assert!(h.store.pins(&candidate_owner(100)).unwrap().is_empty());
        assert!(h.store.pins(&job_owner(5)).unwrap().is_empty());

        // Missing manifest, missing blob, over limit, no outputs: rejected.
        let ghost = Digest::of_bytes(b"never uploaded");
        assert!(matches!(
            h.check_outputs(true, None, &result(true, Some(ghost))),
            OutputsCheck::Reject(_)
        ));
        let entries = vec![crate::artifacts::Entry {
            digest: ghost,
            executable: false,
            path: crate::artifacts::RelPath::parse("x").unwrap(),
            size: 1,
        }];
        let partial = h
            .store
            .put_manifest(&Manifest::new(entries).unwrap(), None)
            .unwrap();
        match h.check_outputs(true, None, &result(true, Some(partial))) {
            OutputsCheck::Reject(e) => assert!(e.contains("never uploaded"), "{e}"),
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            h.check_outputs(true, Some(1), &result(true, Some(md))),
            OutputsCheck::Reject(_)
        ));
        assert!(matches!(
            h.check_outputs(true, None, &result(true, None)),
            OutputsCheck::Reject(_)
        ));
        // A blob that is not a manifest.
        let (junk, _) = h.store.put_reader(&b"{\"x\":1}"[..], None, None).unwrap();
        assert!(matches!(
            h.check_outputs(true, None, &result(true, Some(junk))),
            OutputsCheck::Reject(_)
        ));
        // Failed results and jobs without collect publish nothing.
        assert_eq!(
            h.check_outputs(true, None, &result(false, Some(md))),
            OutputsCheck::Ignore
        );
        assert_eq!(
            h.check_outputs(false, None, &result(true, Some(md))),
            OutputsCheck::Ignore
        );
    }

    #[test]
    fn restart_reconciles_candidates_and_orphan_job_pins() {
        let (_t, h) = hub();
        let md = put_manifest(&h.store, &[("a", b"A")]);
        // Lease 10 was committed with outputs but not yet published; lease 11
        // was never accepted; job 7 no longer exists.
        h.store.pin_all(&[md], &candidate_owner(10)).unwrap();
        h.store.pin_all(&[md], &candidate_owner(11)).unwrap();
        h.store.pin_all(&[md], &job_owner(7)).unwrap();
        h.store.pin_all(&[md], &job_owner(2)).unwrap();
        let (republished, dropped) = reconcile_pins(
            &h.store,
            |l| (l == 10).then_some((3, md)),
            |j| j == 2 || j == 3,
        )
        .unwrap();
        assert_eq!((republished, dropped), (1, 1));
        assert!(h.store.owners_with_prefix("candidate:").unwrap().is_empty());
        assert_eq!(
            h.store.owners_with_prefix("job:").unwrap(),
            vec!["job:2".to_string(), "job:3".to_string()]
        );
        assert_eq!(h.store.pins(&job_owner(3)).unwrap().len(), 2);
    }

    #[test]
    fn inputs_must_be_complete_to_pin() {
        let (_t, h) = hub();
        let md = put_manifest(&h.store, &[("a", b"A")]);
        h.pin_inputs(1, &md).unwrap();
        assert_eq!(h.store.pins(&job_owner(1)).unwrap().len(), 2);
        let ghost = Digest::of_bytes(b"nope");
        let e = h.pin_inputs(2, &ghost).unwrap_err();
        assert!(e.contains("upload the inputs first"), "{e}");
        assert!(h.store.pins(&job_owner(2)).unwrap().is_empty());
        let set = h.input_set(&md).unwrap();
        assert!(set.contains(&md) && set.len() == 2);
    }

    #[test]
    fn the_input_set_cache_is_bounded_lru() {
        let (_t, h) = hub();
        let first = put_manifest(&h.store, &[("f", b"first")]);
        h.input_set(&first).unwrap();
        for i in 0..(INPUT_SET_CACHE * 3) {
            let md = put_manifest(&h.store, &[("x", format!("{i}").as_bytes())]);
            h.input_set(&md).unwrap();
            // Keep `first` recently used: it must survive the churn.
            h.input_set(&first).unwrap();
            assert!(h.cached_input_sets() <= INPUT_SET_CACHE);
        }
        assert_eq!(h.cached_input_sets(), INPUT_SET_CACHE);
        assert!(lock(&h.input_sets).map.contains_key(&first));
    }

    #[test]
    fn connection_counters_cap_and_release() {
        let c: Counter<u64> = Counter::new();
        let a: Vec<_> = (0..3).map(|_| c.try_take(7, 3).unwrap()).collect();
        assert!(c.try_take(7, 3).is_none(), "a fourth over the cap");
        assert!(c.try_take(8, 3).is_some(), "other keys are independent");
        assert_eq!(c.get(&7), 3);
        drop(a);
        assert_eq!(c.get(&7), 0);
        assert!(lock(&c.0).is_empty(), "released keys are forgotten");
        assert!(c.try_take(7, 3).is_some());
        // The per-lease cap is below the per-worker cap, which is below the
        // worker pool, so one lease or one worker can never take all slots.
        const { assert!(MAX_CONNS_PER_LEASE < MAX_CONNS_PER_WORKER) };
        const { assert!(MAX_CONNS_PER_WORKER < MAX_DATA_CONNS) };
    }

    #[test]
    fn output_manifests_are_held_to_the_collection_limits() {
        let (_t, h) = hub();
        let blob = Digest::of_bytes(b"1");
        let entries = (0..=MAX_OUTPUT_FILES)
            .map(|i| crate::artifacts::Entry {
                digest: blob,
                executable: false,
                path: crate::artifacts::RelPath::parse(&format!("f{i}")).unwrap(),
                size: 1,
            })
            .collect();
        let md = h
            .store
            .put_manifest(&Manifest::new(entries).unwrap(), None)
            .unwrap();
        match h.check_outputs(true, None, &result(true, Some(md))) {
            OutputsCheck::Reject(e) => assert!(e.contains("over the limit"), "{e}"),
            other => panic!("{other:?}"),
        }
        // The manifest allowance covers the largest acceptable manifest.
        let longest = format!("{}/", "d".repeat(254)).repeat(4);
        let entry = crate::artifacts::Entry {
            digest: blob,
            executable: true,
            path: crate::artifacts::RelPath::parse(&longest[..longest.len() - 1]).unwrap(),
            size: u64::MAX,
        };
        let one = Manifest::new(vec![entry])
            .unwrap()
            .to_canonical_json()
            .len() as u64;
        assert!(one * MAX_OUTPUT_FILES as u64 <= MANIFEST_ALLOWANCE, "{one}");
    }
}
