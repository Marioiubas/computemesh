//! The worker agent: connects to a coordinator, advertises its hardware, runs
//! assigned shell commands concurrently and reports results.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use std::collections::HashMap;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};
use tracing::{debug, info, warn};

use crate::artifacts::{
    collect, stage, BlobStore, CollectLimits, Digest, GcPolicy, GlobPattern, Manifest, StoreConfig,
};
use crate::env_guard::InheritedEnv;
use crate::protocol::{
    features, is_reserved_env, read_msg, send_msg, DataPurpose, JobId, Lease, Msg, NodeInfo,
    TaskResult, TaskSpec, WorkerId, PROTOCOL_VERSION,
};
use crate::transfer::{self, Connector};
use crate::transport::{self, TransportError};
use crate::util::AbortOnDrop;

/// Bytes of stdout/stderr kept per task (the tail is what you want when a
/// render or test run fails).
pub const OUTPUT_TAIL: usize = 8 * 1024;
/// How long to read on for what a killed task had printed. Its processes are
/// gone by then, so the streams end at once, unless one that left the task's
/// process tree still holds them open.
const DRAIN: Duration = Duration::from_millis(500);

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub coordinator: String,
    /// Pinned `sha256:…` fingerprint of the coordinator's TLS certificate.
    pub fingerprint: String,
    /// Worker token (not the admin token).
    pub token: String,
    pub info: NodeInfo,
    pub heartbeat: Duration,
    /// Give up on the connection if the coordinator (which pings regularly)
    /// stays silent this long, killing in-flight tasks it has already
    /// reassigned elsewhere.
    pub idle_timeout: Duration,
    /// Keep reconnecting after the coordinator goes away.
    pub reconnect: bool,
    /// 1.1: directory for the local artifact cache (`artifacts/`) and task
    /// workspaces (`workspaces/`). `None` disables artifact support: the
    /// worker then does not advertise `artifacts` and never receives jobs
    /// with inputs or outputs.
    pub state_dir: Option<PathBuf>,
    /// Size limit of the local artifact cache; least recently used unpinned
    /// blobs are evicted beyond it.
    pub cache_max_bytes: u64,
    /// Keep each task's workspace after its result is sent (debugging).
    pub keep_workspaces: bool,
    /// Set to `true` to stop the worker cleanly: running tasks are killed
    /// (their whole process trees) and awaited before [`run`] returns.
    /// Dropping the [`run`] future instead does not wait for that, so a
    /// process that exits right after could leave task processes running.
    pub stop: Option<tokio::sync::watch::Receiver<bool>>,
    /// 1.3: the Sandbox `broker` binary. Probed at start (`broker
    /// capabilities`); the worker refuses to start if it is unusable, and
    /// without it never runs broker jobs (see [`crate::isolation`]).
    pub broker: Option<PathBuf>,
    /// 1.4: which of the worker's own environment variables native
    /// tasks (and `exec` health checks) inherit. Default: all but `CMESH_*`.
    /// Broker tasks inherit none either way.
    pub inherit_env: InheritedEnv,
}

/// Default size of a worker's artifact cache (`--cache-max-bytes 50G`).
/// Collected outputs pass through the cache, so it must hold at least one
/// task's default output limit.
pub const DEFAULT_CACHE_MAX_BYTES: u64 = 50 * 1024 * 1024 * 1024;
const _: () = assert!(DEFAULT_CACHE_MAX_BYTES >= crate::artifacts::DEFAULT_MAX_OUTPUT_BYTES);

impl WorkerConfig {
    pub fn new(
        coordinator: impl Into<String>,
        fingerprint: impl Into<String>,
        token: impl Into<String>,
        info: NodeInfo,
    ) -> Self {
        Self {
            coordinator: coordinator.into(),
            fingerprint: fingerprint.into(),
            token: token.into(),
            info,
            heartbeat: Duration::from_secs(3),
            idle_timeout: Duration::from_secs(20),
            reconnect: true,
            state_dir: None,
            cache_max_bytes: DEFAULT_CACHE_MAX_BYTES,
            keep_workspaces: false,
            stop: None,
            broker: None,
            inherit_env: InheritedEnv::default(),
        }
    }
}

/// The worker's local artifact cache and workspace root.
#[derive(Clone)]
struct Local {
    store: BlobStore,
    workspaces: PathBuf,
    keep: bool,
    /// One download per digest at a time: concurrent tasks needing the same
    /// input wait for the first download instead of repeating it.
    downloads: Arc<std::sync::Mutex<HashMap<Digest, Arc<tokio::sync::Mutex<()>>>>>,
    /// Serialises creating a workspace with removing the empty shared
    /// `job-<J>/task-<S>` parents of a finished one. Without it a task's
    /// `create_dir_all` could lose its parent mid-way and fail (1.2.1).
    tree: Arc<std::sync::Mutex<()>>,
    /// 1.3: the probed broker binary (broker tasks fail without it).
    broker: Option<PathBuf>,
}

impl Local {
    /// Downloads `d` unless the cache already has it (checked again once
    /// any concurrent download of `d` by another task has finished).
    async fn fetch_once(
        &self,
        conn: &mut Option<transfer::DataConn>,
        connector: &Connector,
        d: Digest,
        manifest: bool,
        owner: &str,
    ) -> Result<()> {
        let gate = self
            .downloads
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(d)
            .or_default()
            .clone();
        let r = async {
            let _turn = gate.lock().await;
            let (s, o) = (self.store.clone(), owner.to_string());
            // Pin, then check: present now means present until unpinned.
            if tokio::task::spawn_blocking(move || s.pin(&d, &o)).await?? {
                return Ok(());
            }
            let c = match conn {
                Some(c) => c,
                None => conn.insert(connector.connect().await?),
            };
            transfer::download_into_store(c, connector, &self.store, d, manifest, owner)
                .await
                .map(|_| ())
        }
        .await;
        let mut map = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
        if Arc::strong_count(&gate) <= 2 {
            map.remove(&d);
        }
        r
    }
}

/// Makes `dir` private to the worker's user (0700) on Unix.
fn restrict_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restricting {}", dir.display()))?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

impl Local {
    /// Opens `<state_dir>/artifacts` and resets `<state_dir>/workspaces`:
    /// workspaces and lease pins left by a previous run (a crash) belong to
    /// leases that are dead now.
    fn open(cfg: &WorkerConfig, dir: &Path) -> Result<Self> {
        let created = !dir.exists();
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        // Cached inputs and task workspaces are private to the worker's user
        // (1.2.1; earlier versions used the umask, usually 0755). A state
        // directory the user supplied (it may be shared, like /tmp) keeps its
        // mode; the worker's own subdirectories are restricted below.
        if created {
            restrict_dir(dir)?;
        }
        if cfg.cache_max_bytes < crate::artifacts::DEFAULT_MAX_OUTPUT_BYTES {
            warn!(
                cache_max_bytes = cfg.cache_max_bytes,
                "the artifact cache is smaller than the default per-task output limit; \
                 tasks with large outputs will fail to collect them"
            );
        }
        let store = BlobStore::open_dir(
            dir.join("artifacts"),
            StoreConfig {
                max_total_bytes: cfg.cache_max_bytes,
                eviction_min_idle: Duration::from_secs(60),
                ..StoreConfig::default()
            },
        )
        .context("opening the worker's artifact cache")?;
        restrict_dir(&dir.join("artifacts"))?;
        for owner in store.owners_with_prefix("lease:")? {
            store.unpin(&owner)?;
        }
        let workspaces = dir.join("workspaces");
        if workspaces.exists() && !cfg.keep_workspaces {
            remove_tree(&workspaces)
                .with_context(|| format!("cleaning {}", workspaces.display()))?;
        }
        std::fs::create_dir_all(&workspaces)?;
        restrict_dir(&workspaces)?;
        if cfg.broker.is_some() {
            // Refuse to offer broker isolation from a place Sandbox would
            // refuse every workspace in: the worker would attract every
            // broker job and fail them all.
            crate::isolation::check_workspace_root(&workspaces)?;
        }
        Ok(Local {
            store,
            workspaces,
            keep: cfg.keep_workspaces,
            downloads: Arc::default(),
            tree: Arc::default(),
            broker: cfg.broker.clone(),
        })
    }
}

/// What a workspace task needs from its session.
struct TaskCtx {
    local: Local,
    /// Present only when the coordinator announced `artifacts`.
    data: Option<DataAccess>,
}

struct DataAccess {
    addr: String,
    fingerprint: String,
    token: String,
    worker_id: WorkerId,
    session: String,
}

impl DataAccess {
    fn connector(&self, lease: Lease) -> Connector {
        Connector {
            addr: self.addr.clone(),
            fingerprint: self.fingerprint.clone(),
            token: self.token.clone(),
            purpose: DataPurpose::Worker {
                worker_id: self.worker_id,
                session: self.session.clone(),
                lease,
            },
        }
    }
}

enum SessionEnd {
    /// Connection dropped after a successful handshake.
    Lost,
    /// [`WorkerConfig::stop`] was set; running tasks have been killed.
    Stopped,
    /// The coordinator refused us; retrying won't help.
    Rejected(String),
}

/// Runs the worker until rejected (or until the connection ends, when
/// `reconnect` is false).
pub async fn run(mut cfg: WorkerConfig) -> Result<()> {
    // Every 1.2 worker can expose assigned GPUs to its tasks, even with an
    // empty inventory (it then simply never gets GPU tasks).
    if !cfg.info.has_feature(features::GPUS) {
        cfg.info.features.push(features::GPUS.into());
    }
    // 1.3: every worker can run service replicas (ports, health checks).
    if !cfg.info.has_feature(features::SERVICES) {
        cfg.info.features.push(features::SERVICES.into());
    }
    // 1.3: a broker the operator named must work, or the worker does not
    // start (fail closed); its policy digest is what broker jobs match on.
    cfg.info.broker = None;
    if let Some(bin) = cfg.broker.clone() {
        // No broker backend exists off Unix: refuse before running anything
        // the operator named, rather than discover it later per task.
        if cfg!(not(unix)) {
            anyhow::bail!(
                "--broker {}: broker isolation is not available on this OS; \
                 broker jobs are never run natively instead",
                bin.display()
            );
        }
        if cfg.state_dir.is_none() {
            anyhow::bail!("--broker needs a state directory for task workspaces");
        }
        let info = tokio::task::spawn_blocking(move || crate::isolation::probe(&bin)).await??;
        info!(policy = %info.policy_digest, "broker isolation available");
        cfg.info.broker = Some(info);
    }
    let local = match &cfg.state_dir {
        Some(dir) => {
            let dir = dir.clone();
            let c = cfg.clone();
            let l = tokio::task::spawn_blocking(move || Local::open(&c, &dir)).await??;
            if !cfg.info.has_feature(features::ARTIFACTS) {
                cfg.info.features.push(features::ARTIFACTS.into());
            }
            Some(l)
        }
        None => None,
    };
    // Backstop: abandoned download sessions free their quota after 10
    // minutes without a write, as on the coordinator.
    let _expire = local.as_ref().map(|l| {
        let store = l.store.clone();
        AbortOnDrop(tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(60));
            loop {
                tick.tick().await;
                let s = store.clone();
                let _ =
                    tokio::task::spawn_blocking(move || s.expire_uploads(Duration::from_secs(600)))
                        .await;
            }
        }))
    });
    let mut backoff = Duration::from_millis(500);
    let mut failures: u32 = 0;
    let mut reconnecting = false;
    loop {
        if stop_requested(&cfg) {
            return Ok(());
        }
        if reconnecting {
            reprobe_broker(&mut cfg).await;
        }
        // Not raced against `stop` here: dropping a live session would not
        // wait for its tasks to die. The session watches `stop` itself.
        match session(&cfg, local.as_ref()).await {
            Ok(SessionEnd::Stopped) => return Ok(()),
            Ok(SessionEnd::Rejected(reason)) => bail!("coordinator rejected worker: {reason}"),
            Ok(SessionEnd::Lost) => {
                warn!("lost connection to coordinator");
                backoff = Duration::from_millis(500);
                failures = 0;
                reconnecting = true;
            }
            Err(e) => {
                // Visible at the default level (1.2.1): a wrong address or a
                // firewall used to look like a silent hang. The first failure
                // and then every 10th is a warning; the rest stay debug.
                if failures.is_multiple_of(10) {
                    warn!(attempts = failures + 1, "{e:#} (retrying)");
                } else {
                    debug!("connect to {} failed: {e:#}", cfg.coordinator);
                }
                failures = failures.saturating_add(1);
            }
        }
        if !cfg.reconnect {
            return Ok(());
        }
        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = wait_stop(cfg.stop.clone()) => return Ok(()),
        }
        backoff = (backoff * 2).min(Duration::from_secs(10));
    }
}

/// Before reconnecting, asks the broker again what it serves, so an edited
/// `broker.toml` (a new policy digest) is what the coordinator matches on.
/// A broker that stopped working is no longer reported: the worker keeps
/// running native tasks and gets no broker ones (fail closed).
async fn reprobe_broker(cfg: &mut WorkerConfig) {
    let Some(bin) = cfg.broker.clone() else {
        return;
    };
    let probed = tokio::task::spawn_blocking(move || crate::isolation::probe(&bin)).await;
    match probed {
        Ok(Ok(info)) => {
            if cfg.info.broker.as_ref() != Some(&info) {
                info!(policy = %info.policy_digest, "broker policy changed");
            }
            cfg.info.broker = Some(info);
        }
        Ok(Err(e)) => {
            if cfg.info.broker.take().is_some() {
                warn!("broker isolation no longer available, not offering it: {e:#}");
            }
        }
        Err(e) => warn!("broker probe panicked: {e}"),
    }
}

async fn session(cfg: &WorkerConfig, local: Option<&Local>) -> Result<SessionEnd> {
    let connect = tokio::select! {
        r = transport::connect(&cfg.coordinator, &cfg.fingerprint) => r,
        _ = wait_stop(cfg.stop.clone()) => return Ok(SessionEnd::Stopped),
    };
    let tls = match connect {
        Ok(s) => s,
        Err(e) => {
            // Talking to the wrong machine is not a transient failure.
            if let Some(TransportError::FingerprintMismatch { .. }) = e.downcast_ref() {
                return Ok(SessionEnd::Rejected(format!("{e:#}")));
            }
            return Err(e);
        }
    };
    let (mut rd, mut wr) = tokio::io::split(tls);

    send_msg(
        &mut wr,
        &Msg::HelloWorker {
            version: PROTOCOL_VERSION,
            token: cfg.token.clone(),
            info: cfg.info.clone(),
        },
    )
    .await?;
    let (id, coord_features, data_session) =
        match tokio::time::timeout(Duration::from_secs(10), read_msg(&mut rd)).await {
            Ok(Ok(Some(Msg::Welcome {
                id,
                features,
                session,
            }))) => (id, features, session),
            Ok(Ok(Some(Msg::Rejected { reason }))) => return Ok(SessionEnd::Rejected(reason)),
            Ok(other) => return Err(anyhow!("unexpected handshake reply: {other:?}")),
            Err(_) => return Err(anyhow!("coordinator did not answer the handshake")),
        };
    // Data connections are only opened to a coordinator that announced
    // artifacts (a 1.0 one would drop the connection on `HelloData`).
    let ctx = local.map(|l| {
        let data = match data_session {
            Some(session) if coord_features.iter().any(|f| f == features::ARTIFACTS) => {
                Some(DataAccess {
                    addr: cfg.coordinator.clone(),
                    fingerprint: cfg.fingerprint.clone(),
                    token: cfg.token.clone(),
                    worker_id: id,
                    session,
                })
            }
            _ => None,
        };
        Arc::new(TaskCtx {
            local: l.clone(),
            data,
        })
    });
    info!(
        id,
        coordinator = %cfg.coordinator,
        slots = cfg.info.slots,
        "connected to coordinator"
    );

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Msg>();
    let _writer = AbortOnDrop(tokio::spawn(async move {
        while let Some(m) = out_rx.recv().await {
            if send_msg(&mut wr, &m).await.is_err() {
                break;
            }
        }
    }));
    let (in_tx, mut in_rx) = mpsc::channel::<Msg>(64);
    let _reader = AbortOnDrop(tokio::spawn(async move {
        while let Ok(Some(m)) = read_msg(&mut rd).await {
            if in_tx.send(m).await.is_err() {
                break;
            }
        }
    }));

    // Dropping the JoinSet aborts the task futures, and the process-tree
    // guard then kills the child processes, so a lost connection never leaves
    // orphans running work the coordinator has already handed to someone else.
    let mut running: JoinSet<(TaskResult, Option<WorkspaceGuard>)> = JoinSet::new();
    let mut handles: HashMap<(JobId, usize, Lease), Running> = HashMap::new();
    let mut heartbeat = tokio::time::interval(cfg.heartbeat);
    let name = cfg.info.name.clone();
    let mut last_inbound = Instant::now();
    let mut stopped = false;

    loop {
        tokio::select! {
            _ = wait_stop(cfg.stop.clone()) => {
                info!(running = running.len(), "stopping: killing running tasks");
                stopped = true;
                break;
            }
            m = in_rx.recv() => match m.inspect(|_| last_inbound = Instant::now()) {
                Some(Msg::Assign { mut task }) => {
                    debug!(job = task.job, index = task.index, attempt = task.attempt, lease = task.lease, "running task");
                    let key = (task.job, task.slot, task.lease);
                    // Service replicas (1.3) get a port and a health checker
                    // that can kill them.
                    let svc = task.service.clone();
                    let port = match &svc {
                        Some(s) if s.port => match crate::service::assign_port(&mut task) {
                            Ok(p) => Some(p),
                            Err(e) => {
                                let mut r = TaskResult::for_task(&task, name.clone()).not_started();
                                r.error = Some(format!("failed to start: no free port: {e}"));
                                if out_tx.send(Msg::TaskDone { result: r }).is_err() {
                                    break;
                                }
                                continue;
                            }
                        },
                        _ => None,
                    };
                    let (kill_tx, kill_rx) = match svc {
                        Some(_) => {
                            let (tx, rx) = tokio::sync::oneshot::channel();
                            (Some(tx), Some(rx))
                        }
                        None => (None, None),
                    };
                    let output = Arc::new(Output::default());
                    let ctl = Control {
                        kill: kill_rx,
                        output: output.clone(),
                    };
                    let run: std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>> =
                        if task.uses_workspace() {
                            Box::pin(run_workspace_task(
                                task.clone(),
                                name.clone(),
                                ctx.clone(),
                                cfg.inherit_env.clone(),
                                ctl,
                            ))
                        } else {
                            let (t, n, e) = (task.clone(), name.clone(), cfg.inherit_env.clone());
                            Box::pin(async move {
                                (run_task_killable(t, n, &e, ctl).await, None)
                            })
                        };
                    let h = match (svc, kill_tx) {
                        (Some(svc), Some(kill)) => running.spawn(crate::service::supervise(
                            run,
                            task.clone(),
                            svc,
                            port,
                            cfg.inherit_env.clone(),
                            out_tx.clone(),
                            kill,
                        )),
                        _ => running.spawn(run),
                    };
                    let r = Running {
                        abort: h,
                        task,
                        output,
                    };
                    handles.insert(key, r);
                }
                Some(Msg::Abort { job, slot, lease }) => {
                    // Kill the process tree and report it, so the coordinator
                    // can release the task's reserved slots and memory.
                    if let Some(t) = handles.remove(&(job, slot, lease)) {
                        t.abort.abort();
                        info!(job, index = t.task.index, "task aborted (job cancelled)");
                        let mut r = TaskResult::for_task(&t.task, name.clone());
                        r.error = Some("cancelled".into());
                        t.output.fill(&mut r);
                        if out_tx.send(Msg::TaskDone { result: r }).is_err() {
                            break;
                        }
                    }
                }
                Some(_) => {} // coordinator pings
                None => break,
            },
            Some(done) = running.join_next(), if !running.is_empty() => {
                // Err means the task was aborted; its result was already sent.
                if let Ok((result, workspace)) = done {
                    if handles.remove(&(result.job, result.slot, result.lease)).is_none() {
                        continue; // aborted after it finished; already reported
                    }
                    if result.success {
                        debug!(job = result.job, index = result.index, ms = result.duration_ms, "task ok");
                    } else {
                        warn!(job = result.job, index = result.index, code = ?result.exit_code, err = ?result.error, "task failed");
                    }
                    if out_tx.send(Msg::TaskDone { result }).is_err() {
                        break;
                    }
                    // The outputs are uploaded and the result handed to the
                    // writer: the workspace can go.
                    drop(workspace);
                }
            },
            // On time, not at the next heartbeat: the coordinator gives this
            // worker's tasks away meanwhile. Messages already here come first.
            _ = tokio::time::sleep_until((last_inbound + cfg.idle_timeout).into()),
                if in_rx.is_empty() =>
            {
                warn!("coordinator silent for {:?}, reconnecting", cfg.idle_timeout);
                break;
            }
            _ = heartbeat.tick() => {
                if out_tx.send(Msg::Heartbeat { running: running.len() as u32 }).is_err() {
                    break;
                }
            }
        }
    }

    // Aborts every task and waits until each is dropped, which kills its
    // process tree (TreeGuard / Job Object).
    running.shutdown().await;
    Ok(if stopped {
        SessionEnd::Stopped
    } else {
        SessionEnd::Lost
    })
}

fn stop_requested(cfg: &WorkerConfig) -> bool {
    cfg.stop.as_ref().is_some_and(|s| *s.borrow())
}

/// Resolves once `stop` is set to `true`; never without a stop channel (or
/// once its sender is gone without setting it).
async fn wait_stop(stop: Option<tokio::sync::watch::Receiver<bool>>) {
    match stop {
        Some(mut s) => {
            if s.wait_for(|v| *v).await.is_err() {
                std::future::pending::<()>().await
            }
        }
        None => std::future::pending::<()>().await,
    }
}

pub(crate) fn shell(command: &str) -> Command {
    #[cfg(windows)]
    {
        // Pass the command to cmd verbatim. Rust's default argument quoting
        // targets the MSVC runtime (`\"`), which cmd.exe does not understand,
        // so commands containing double quotes were mangled. With `/S /C
        // "<command>"` cmd strips exactly the outer pair of quotes and runs
        // the rest as written. `/D` skips AutoRun registry hooks.
        let mut c = Command::new("cmd");
        c.args(["/D", "/S", "/C"]).raw_arg(format!("\"{command}\""));
        c
    }
    #[cfg(not(windows))]
    {
        let mut c = Command::new("sh");
        c.arg("-c").arg(command);
        c
    }
}

/// The end of one output stream of a running task: only the last
/// `OUTPUT_TAIL` bytes count, so a chatty task can't exhaust the worker's
/// memory.
#[derive(Default)]
struct Tail(std::sync::Mutex<Vec<u8>>);

impl Tail {
    fn push(&self, bytes: &[u8]) {
        let mut keep = lock_busy(&self.0);
        keep.extend_from_slice(bytes);
        if keep.len() > OUTPUT_TAIL * 2 {
            let cut = keep.len() - OUTPUT_TAIL;
            keep.drain(..cut);
        }
    }

    fn text(&self) -> String {
        let keep = lock_busy(&self.0);
        String::from_utf8_lossy(&keep[keep.len().saturating_sub(OUTPUT_TAIL)..]).into_owned()
    }
}

/// What a running task has printed so far. Shared with whoever may have to
/// report the task without its process ending by itself (a cancel).
#[derive(Default)]
pub(crate) struct Output {
    stdout: Tail,
    stderr: Tail,
}

impl Output {
    fn fill(&self, r: &mut TaskResult) {
        r.stdout_tail = self.stdout.text();
        r.stderr_tail = self.stderr.text();
    }
}

/// A task this session runs, for reporting it when it is cancelled.
struct Running {
    abort: AbortHandle,
    task: TaskSpec,
    output: Arc<Output>,
}

/// How a running task is watched and ended from outside.
#[derive(Default)]
pub(crate) struct Control {
    /// Ends the task when it fires; the message becomes the result's error.
    pub(crate) kill: Option<tokio::sync::oneshot::Receiver<String>>,
    pub(crate) output: Arc<Output>,
}

/// Reads a stream to its end into `tail`. Dropping the future loses nothing:
/// what was read is in `tail`, and another call reads on from there.
async fn read_tail<R: AsyncRead + Unpin>(r: &mut R, tail: &Tail) {
    let mut buf = [0u8; 8192];
    loop {
        match r.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => tail.push(&buf[..n]),
        }
    }
}

/// Sets a task's environment: the worker's own environment **minus every
/// `CMESH_*` variable** and whatever `inherit` leaves out (so `CMESH_WORKER_TOKEN`, `CMESH_ADMIN_TOKEN` and
/// friends never reach a task), then the job's `env` (minus any `CMESH_*`
/// key, which a 1.0.1 coordinator already rejects at submit), then the
/// variables ComputeMesh sets deliberately. Those are set *after* the scrub,
/// so `CMESH_GPUS` (like `CMESH_CPUS`) always carries the worker's value and
/// can neither be inherited nor injected by a job.
///
/// A task that reserved GPUs (`task.gpus`) gets `CUDA_VISIBLE_DEVICES` set
/// to exactly those device indices, with `CUDA_DEVICE_ORDER=PCI_BUS_ID` so
/// CUDA numbers devices like `nvidia-smi` does, and `CMESH_GPUS` with the
/// same list for non-CUDA tools. Both override any inherited or job value.
/// Tasks without a GPU reservation see the environment unchanged (no
/// isolation: they could still open any device).
pub(crate) fn apply_task_env(cmd: &mut Command, task: &TaskSpec, inherit: &InheritedEnv) {
    for (k, _) in std::env::vars_os() {
        if !inherit.keeps(&k) {
            cmd.env_remove(&k);
        }
    }
    for (k, v) in &task.env {
        if is_reserved_env(k) {
            warn!(job = task.job, key = %k, "ignoring reserved variable in job env");
        } else {
            cmd.env(k, v);
        }
    }
    if let Some(port) = crate::service::task_port(task) {
        cmd.env("CMESH_PORT", port);
    }
    cmd.env("CMESH_JOB", task.job.to_string())
        .env("CMESH_TASK_INDEX", task.index.to_string())
        .env("CMESH_ATTEMPT", task.attempt.to_string())
        .env("CMESH_CPUS", task.cpus.to_string());
    if !task.gpus.is_empty() {
        let ids = task
            .gpus
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        cmd.env("CUDA_DEVICE_ORDER", "PCI_BUS_ID")
            .env("CUDA_VISIBLE_DEVICES", &ids)
            .env("CMESH_GPUS", &ids);
    }
}

pub async fn run_task(task: TaskSpec, worker: String) -> TaskResult {
    run_task_killable(task, worker, &InheritedEnv::default(), Control::default()).await
}

/// [`run_task`] that also ends when `ctl` says so (a service replica whose
/// health check failed).
pub(crate) async fn run_task_killable(
    task: TaskSpec,
    worker: String,
    inherit: &InheritedEnv,
    ctl: Control,
) -> TaskResult {
    let deadline = task
        .timeout_secs
        .map(|s| Instant::now() + Duration::from_secs(s));
    run_process(&task, worker, None, inherit, deadline, ctl).await
}

/// Runs the task's command, in `cwd` if given (else the job's `cwd`),
/// killing its process tree at `deadline`.
async fn run_process(
    task: &TaskSpec,
    worker: String,
    cwd: Option<&Path>,
    inherit: &InheritedEnv,
    deadline: Option<Instant>,
    ctl: Control,
) -> TaskResult {
    let mut cmd = shell(&task.command);
    apply_task_env(&mut cmd, task, inherit);
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    } else if let Some(dir) = &task.cwd {
        cmd.current_dir(dir);
    }
    run_command(cmd, task, worker, deadline, ctl).await
}

/// Runs `cmd` for `task` in its own process group (Unix) or Job Object
/// (Windows), keeping the tails of its output, and kills the whole tree at
/// `deadline` or when `ctl` says so (1.3: shared by the native and broker
/// backends).
pub(crate) async fn run_command(
    mut cmd: Command,
    task: &TaskSpec,
    worker: String,
    deadline: Option<Instant>,
    ctl: Control,
) -> TaskResult {
    let start = Instant::now();
    // Not started until the process is (and, on Windows, confined).
    let mut result = TaskResult::for_task(task, worker).not_started();
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    // Each task gets its own process group (Unix) or Job Object (Windows) so
    // a timeout, abort or lost connection kills everything the command
    // started (e.g. `sh -c "blender ..."`), not just the shell.
    #[cfg(unix)]
    cmd.process_group(0);
    // Windows: start suspended so the shell cannot create a process before
    // it is in the job; `TreeGuard::confine` assigns it, then resumes it.
    #[cfg(windows)]
    let job = match crate::winjob::Job::new() {
        Ok(j) => j,
        Err(e) => {
            result.error = Some(format!("failed to start: cannot create job object: {e}"));
            result.duration_ms = start.elapsed().as_millis() as u64;
            return result;
        }
    };
    #[cfg(windows)]
    cmd.creation_flags(crate::winjob::CREATE_SUSPENDED);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            result.error = Some(format!("failed to start: {e}"));
            result.duration_ms = start.elapsed().as_millis() as u64;
            return result;
        }
    };
    #[cfg(not(windows))]
    let mut group = TreeGuard::new(child.id());
    #[cfg(windows)]
    let mut group = match TreeGuard::confine(&child, job) {
        Ok(g) => g,
        Err(e) => {
            // Never run a task unconfined: its descendants could not be
            // killed. If assignment worked, dropping the guard already
            // killed it; otherwise kill the (still suspended) shell here.
            let _ = child.kill().await;
            result.error = Some(format!(
                "failed to start: cannot confine task to a job object: {e}"
            ));
            result.duration_ms = start.elapsed().as_millis() as u64;
            return result;
        }
    };
    #[cfg(unix)]
    let mut meter = crate::usage::Meter::start(child.id());
    // The process exists and (on Windows) is confined and resumed: from
    // here on the attempt ran, however it ends.
    result.started = Some(true);
    let mut stdout = child.stdout.take().expect("piped");
    let mut stderr = child.stderr.take().expect("piped");
    let Control { kill, output } = ctl;

    let work = async {
        let status = async {
            #[cfg(unix)]
            meter.exited().await;
            child.wait().await
        };
        let (status, (), ()) = tokio::join!(
            status,
            read_tail(&mut stdout, &output.stdout),
            read_tail(&mut stderr, &output.stderr)
        );
        status
    };
    let timed_out = async {
        match deadline {
            Some(d) => {
                tokio::time::sleep_until(d.into()).await;
                format!("timed out after {}s", task.timeout_secs.unwrap_or(0))
            }
            None => std::future::pending().await,
        }
    };
    // A dropped sender (the health checker finished) never kills.
    let killed = async {
        match kill {
            Some(rx) => match rx.await {
                Ok(why) => why,
                Err(_) => std::future::pending().await,
            },
            None => std::future::pending().await,
        }
    };
    let outcome = tokio::select! {
        r = work => Ok(r),
        why = timed_out => Err(why),
        why = killed => Err(why),
    };

    // Before anything is killed: afterwards the numbers are gone.
    #[cfg(unix)]
    {
        result.usage = meter.finish(outcome.is_err());
    }
    #[cfg(windows)]
    {
        result.usage = group.job.as_ref().and_then(crate::winjob::Job::usage);
    }
    match outcome {
        Ok(status) => {
            group.disarm();
            match status {
                Ok(s) => {
                    result.exit_code = s.code();
                    result.success = s.success();
                    if s.code().is_none() {
                        result.error = Some("terminated by signal".into());
                    }
                }
                Err(e) => result.error = Some(format!("wait failed: {e}")),
            }
        }
        Err(why) => {
            drop(group);
            let _ = child.kill().await;
            result.error = Some(why);
            // What it printed last may still be in the pipes.
            let rest = async {
                tokio::join!(
                    read_tail(&mut stdout, &output.stdout),
                    read_tail(&mut stderr, &output.stderr)
                )
            };
            let _ = tokio::time::timeout(DRAIN, rest).await;
        }
    }
    output.fill(&mut result);
    result.duration_ms = start.elapsed().as_millis() as u64;
    result
}

/// Runs a task that has inputs and/or outputs (1.1): in a fresh workspace
/// `workspaces/job-<J>/task-<S>/lease-<L>/`, with inputs fetched into the
/// local cache (verified) and copied in, and outputs collected and uploaded
/// as candidates of this lease before the result is reported. Transfers
/// count toward the task's timeout; aborting the task drops in-flight
/// transfers and (through the guard) removes the workspace.
async fn run_workspace_task(
    task: TaskSpec,
    worker: String,
    ctx: Option<Arc<TaskCtx>>,
    inherit: InheritedEnv,
    ctl: Control,
) -> (TaskResult, Option<WorkspaceGuard>) {
    let start = Instant::now();
    let deadline = task.timeout_secs.map(|s| start + Duration::from_secs(s));
    // Every early return below happens before the process exists; the
    // result of running it replaces this one.
    let mut result = TaskResult::for_task(&task, worker.clone()).not_started();
    let fail = |mut r: TaskResult, msg: String| {
        r.error = Some(msg);
        r.duration_ms = start.elapsed().as_millis() as u64;
        r
    };
    let Some(ctx) = ctx else {
        return (
            fail(
                result,
                "this worker has no artifact store (start it with --state-dir)".into(),
            ),
            None,
        );
    };
    let Some(data) = &ctx.data else {
        return (
            fail(
                result,
                "the coordinator does not support artifacts; cannot stage inputs or collect outputs"
                    .into(),
            ),
            None,
        );
    };
    if task.inputs.is_some() && task.cwd.is_some() {
        return (
            fail(
                result,
                "failed to start: a job with inputs cannot also set cwd".into(),
            ),
            None,
        );
    }
    let store = ctx.local.store.clone();
    let owner = format!("lease:{}", task.lease);
    let ws = ctx
        .local
        .workspaces
        .join(format!("job-{}", task.job))
        .join(format!("task-{}", task.slot))
        .join(format!("lease-{}", task.lease));
    let guard = WorkspaceGuard {
        path: ws.clone(),
        keep: ctx.local.keep,
        store: store.clone(),
        owner: owner.clone(),
        busy: Arc::default(),
        tree: ctx.local.tree.clone(),
    };
    let (w, busy, tree) = (ws.clone(), guard.busy.clone(), guard.tree.clone());
    let made = tokio::task::spawn_blocking(move || make_workspace(&w, &busy, &tree)).await;
    if let Err(e) = made.map_err(io_err).and_then(|r| r) {
        return (
            fail(
                result,
                format!("failed to start: cannot create workspace: {e}"),
            ),
            Some(guard),
        );
    }
    let timed_out = |what: &str| {
        format!(
            "timed out after {}s ({what})",
            task.timeout_secs.unwrap_or(0)
        )
    };
    let connector = data.connector(task.lease);

    if let Some(md) = task.inputs {
        let fetched = within(deadline, fetch_inputs(&connector, &ctx.local, md, &owner)).await;
        let m = match fetched {
            Some(Ok(m)) => m,
            Some(Err(e)) => {
                // Name the machine whose limit was hit: the store's message
                // reads the same as the coordinator's.
                let quota = e.chain().any(|c| {
                    matches!(
                        c.downcast_ref::<crate::artifacts::ArtifactError>(),
                        Some(
                            crate::artifacts::ArtifactError::QuotaExceeded { .. }
                                | crate::artifacts::ArtifactError::TooLarge { .. }
                        )
                    )
                });
                let hint = if quota {
                    " (limit of this worker's cache: raise its --cache-max-bytes)"
                } else {
                    ""
                };
                return (
                    fail(
                        result,
                        format!("failed to start: fetching inputs: {e:#}{hint}"),
                    ),
                    Some(guard),
                );
            }
            None => return (fail(result, timed_out("fetching inputs")), Some(guard)),
        };
        let (s, w, busy) = (store.clone(), ws.clone(), guard.busy.clone());
        let staged = tokio::task::spawn_blocking(move || {
            let _busy = enter(&busy)?;
            stage(&s, &m, &w).map_err(io_err)
        })
        .await;
        if let Err(e) = staged.map_err(io_err).and_then(|r| r) {
            return (
                fail(result, format!("failed to start: staging inputs: {e}")),
                Some(guard),
            );
        }
    }

    result = match task.isolation {
        crate::isolation::Isolation::Native => {
            run_process(&task, worker, Some(&ws), &inherit, deadline, ctl).await
        }
        // Never run in a weaker tier than asked (1.3).
        crate::isolation::Isolation::Broker => match &ctx.local.broker {
            #[cfg(unix)]
            Some(bin) => {
                crate::isolation::run_watched(&task, worker, &ws, deadline, bin, ctl.output).await
            }
            #[cfg(not(unix))]
            Some(_) => fail(
                TaskResult::for_task(&task, worker).not_started(),
                "broker isolation is not available on this OS".into(),
            ),
            None => fail(
                TaskResult::for_task(&task, worker).not_started(),
                "failed to start: broker isolation is not available on this worker \
                 (start it with --broker)"
                    .into(),
            ),
        },
    };
    if result.success && !task.collect.is_empty() {
        let collected = within(
            deadline,
            collect_outputs(&store, &task, &ws, &owner, &guard.busy),
        )
        .await;
        let uploaded = match collected {
            Some(Ok((m, md))) => upload_when_space(&connector, &store, &task, &m, md, deadline)
                .await
                .map(|r| r.map(|()| md)),
            Some(Err(e)) => Some(Err(e)),
            None => None,
        };
        match uploaded {
            Some(Ok(md)) => result.outputs = Some(md),
            Some(Err(e)) => {
                result.success = false;
                result.error = Some(format!("collecting outputs: {e:#}"));
            }
            None => {
                result.success = false;
                result.error = Some(timed_out("uploading outputs"));
            }
        }
    }
    result.duration_ms = start.elapsed().as_millis() as u64;
    (result, Some(guard))
}

fn io_err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}

/// Runs `fut` until `deadline`; `None` if it passed.
async fn within<T>(
    deadline: Option<Instant>,
    fut: impl std::future::Future<Output = T>,
) -> Option<T> {
    match deadline {
        Some(d) => tokio::time::timeout_at(d.into(), fut).await.ok(),
        None => Some(fut.await),
    }
}

/// Fetches the input manifest and every blob the local cache lacks, pinned
/// to `owner` (pin first, then fetch, so cache GC cannot race).
async fn fetch_inputs(
    connector: &Connector,
    local: &Local,
    md: Digest,
    owner: &str,
) -> Result<Manifest> {
    let mut conn: Option<transfer::DataConn> = None;
    local
        .fetch_once(&mut conn, connector, md, true, owner)
        .await?;
    let (s, o) = (local.store.clone(), owner.to_string());
    let (m, missing) = tokio::task::spawn_blocking(move || -> Result<(Manifest, Vec<Digest>)> {
        let m = s.get_manifest(&md)?;
        s.pin_manifest(&m, Some(&md), &o)?;
        let missing = s.missing(&m)?;
        Ok((m, missing))
    })
    .await??;
    for d in missing {
        local
            .fetch_once(&mut conn, connector, d, false, owner)
            .await?;
    }
    Ok(m)
}

/// Collects the task's outputs into the local cache. Returns their manifest
/// and its digest.
async fn collect_outputs(
    store: &BlobStore,
    task: &TaskSpec,
    ws: &Path,
    owner: &str,
    busy: &Busy,
) -> Result<(Manifest, Digest)> {
    let pats = task
        .collect
        .iter()
        .map(|p| GlobPattern::parse(p))
        .collect::<Result<Vec<_>, _>>()?;
    let limits = CollectLimits {
        max_total_bytes: task
            .max_output_bytes
            .unwrap_or_else(crate::hub::default_max_output_bytes),
        ..CollectLimits::default()
    };
    let (s, w, o, busy) = (
        store.clone(),
        ws.to_path_buf(),
        owner.to_string(),
        busy.clone(),
    );
    tokio::task::spawn_blocking(move || {
        let _busy = enter(&busy)?;
        let m = collect(&s, &w, &pats, &limits, Some(&o))?;
        let md = s.put_manifest(&m, Some(&o))?;
        Ok((m, md))
    })
    .await?
}

/// Uploads collected outputs until `deadline` (`None` if it passed). If the
/// coordinator's disk is full, waits until they fit, however long that
/// takes: the task did its work, and running it again would not help. That
/// time does not count against `deadline`. The task still holds its slot,
/// so a full disk also stops this worker from producing more outputs, and a
/// cancel still ends it (it drops this future).
async fn upload_when_space(
    connector: &Connector,
    store: &BlobStore,
    task: &TaskSpec,
    m: &Manifest,
    md: Digest,
    mut deadline: Option<Instant>,
) -> Option<Result<()>> {
    let mut pause = SPACE_RETRY_MIN;
    loop {
        let start = Instant::now();
        match within(deadline, upload_with_retry(connector, store, m, md)).await {
            Some(Err(e)) if transfer::is_disk_full(&e) => {
                warn!(
                    job = task.job,
                    index = task.index,
                    "outputs not uploaded, trying again in {pause:?}: {e:#}"
                );
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(SPACE_RETRY_MAX);
                deadline = deadline.map(|d| d + start.elapsed());
            }
            done => return done,
        }
    }
}

/// Pause between attempts to upload to a coordinator whose disk is full: the
/// first one, doubled each time up to the last one.
const SPACE_RETRY_MIN: Duration = Duration::from_secs(1);
const SPACE_RETRY_MAX: Duration = Duration::from_secs(15);

/// [`upload_outputs`] with one retry on a fresh connection: a dropped
/// connection or a transient refusal (coordinator restart, busy) should not
/// fail a task that already did its work. Uploads are idempotent: what
/// arrived is skipped. A full disk is left to [`upload_when_space`].
async fn upload_with_retry(
    connector: &Connector,
    store: &BlobStore,
    m: &Manifest,
    md: Digest,
) -> Result<()> {
    let e = match upload_outputs(connector, store, m, md).await {
        Err(e) if !transfer::is_disk_full(&e) => e,
        done => return done,
    };
    warn!("uploading outputs failed, retrying once: {e:#}");
    tokio::time::sleep(OUTPUT_RETRY_DELAY).await;
    upload_outputs(connector, store, m, md).await.map_err(|e2| {
        // Say the first error only when it differs from the second.
        if format!("{e:#}") == format!("{e2:#}") {
            e2.context("failed twice")
        } else {
            e2.context(format!("after an earlier failure: {e:#}"))
        }
    })
}

/// Pause before the retry of a failed output upload.
const OUTPUT_RETRY_DELAY: Duration = Duration::from_millis(500);

/// Uploads every blob of `m` the hub lacks, then the manifest `md`.
async fn upload_outputs(
    connector: &Connector,
    store: &BlobStore,
    m: &Manifest,
    md: Digest,
) -> Result<()> {
    let mut conn = connector.connect().await?;
    let mut all = m.blob_digests();
    all.push(md);
    let missing = conn.missing(&all).await?;
    for d in missing.iter().filter(|d| **d != md) {
        transfer::upload_from_store(&mut conn, store, *d, false).await?;
    }
    if missing.contains(&md) {
        transfer::upload_from_store(&mut conn, store, md, true).await?;
    }
    Ok(())
}

/// Owns a task's workspace and its pins in the local cache. Dropping it
/// (after the result is sent, or when the task is aborted) deletes the
/// workspace unless `--keep-workspaces`, unpins the lease's blobs and trims
/// the cache to its quota, on a background thread.
///
/// Aborting the task future does not stop blocking work it started
/// (creating or staging the workspace, collecting outputs) or kill its
/// processes synchronously, so the cleanup thread first waits for `busy`
/// (held by every blocking step that writes into the workspace) and closes
/// it, so that a step that has not started yet does nothing. It retries the
/// removal briefly while a killed process may still finish a write, and
/// unpins twice, the second time after any in-flight pin has landed.
pub(crate) struct WorkspaceGuard {
    path: PathBuf,
    keep: bool,
    store: BlobStore,
    owner: String,
    busy: Busy,
    tree: Arc<std::sync::Mutex<()>>,
}

/// Held by a blocking step while it works in the workspace; `true` once the
/// workspace is being removed.
type Busy = Arc<std::sync::Mutex<bool>>;

/// Lets a blocking step into the workspace, unless its task has ended.
fn enter(busy: &Busy) -> std::io::Result<std::sync::MutexGuard<'_, bool>> {
    let closed = lock_busy(busy);
    if *closed {
        return Err(std::io::Error::other("the task has ended"));
    }
    Ok(closed)
}

/// Creates an empty workspace at `w` (removing a stale one first).
fn make_workspace(w: &Path, busy: &Busy, tree: &std::sync::Mutex<()>) -> std::io::Result<()> {
    let _busy = enter(busy)?;
    if w.exists() {
        remove_tree(w)?;
    }
    let _tree = lock_busy(tree);
    std::fs::create_dir_all(w)?;
    // Private to the worker's user whatever the umask: Sandbox's broker
    // refuses a workspace that group or others can write (1.3), and nobody
    // else needs to read a task's files.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(w, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Locks a workspace's `busy` mutex. A step that panicked while holding it
/// changed nothing the cleanup cares about, so poisoning is ignored.
fn lock_busy<T>(busy: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    busy.lock().unwrap_or_else(|e| e.into_inner())
}

/// How long the cleanup keeps retrying a workspace removal, and how long it
/// waits before the second unpin.
const CLEANUP_RETRY: Duration = Duration::from_millis(100);
const CLEANUP_ATTEMPTS: u32 = 30;

impl Drop for WorkspaceGuard {
    fn drop(&mut self) {
        let (path, keep, store, owner, busy, tree) = (
            std::mem::take(&mut self.path),
            self.keep,
            self.store.clone(),
            std::mem::take(&mut self.owner),
            self.busy.clone(),
            self.tree.clone(),
        );
        std::thread::spawn(move || {
            // Blocking steps of an aborted task finish before anything is
            // removed, and none starts after that (they would recreate what
            // was deleted).
            *lock_busy(&busy) = true;
            // A broker task's request (it holds the job's environment) and
            // result live beside the workspace. `isolation::run` removes
            // them when it finishes; an aborted, cancelled or disconnected
            // task never gets there, so remove them here, even with
            // --keep-workspaces.
            let control = crate::isolation::control_dir(&path);
            if control.exists() {
                if let Err(e) = remove_tree(&control) {
                    warn!("cannot remove {}: {e}", control.display());
                }
            }
            if !keep {
                let mut attempt = 1;
                loop {
                    match remove_tree(&path) {
                        Ok(()) if !path.exists() => break,
                        Ok(()) => {}
                        Err(e) if attempt >= CLEANUP_ATTEMPTS => {
                            warn!("cannot remove workspace {}: {e}", path.display());
                            break;
                        }
                        Err(_) => {}
                    }
                    if attempt >= CLEANUP_ATTEMPTS {
                        warn!("workspace {} keeps reappearing", path.display());
                        break;
                    }
                    attempt += 1;
                    std::thread::sleep(CLEANUP_RETRY);
                }
                // Drop the empty task-<S> and job-<J> directories too, never
                // while another task is creating its workspace under them.
                let _tree = lock_busy(&tree);
                let mut p = path.parent();
                for _ in 0..2 {
                    match p {
                        Some(d) if std::fs::remove_dir(d).is_ok() => p = d.parent(),
                        _ => break,
                    }
                }
            }
            let _ = store.unpin(&owner);
            // A pin still in flight when the task was aborted (input fetch,
            // output collection) lands within milliseconds; catch it too.
            // The owner names this lease only, so a late unpin is harmless.
            std::thread::sleep(CLEANUP_RETRY * 5);
            let _ = store.unpin(&owner);
            let _ = store.gc(&GcPolicy {
                target_bytes: None,
                min_idle: Duration::from_secs(60),
            });
        });
    }
}

/// `remove_dir_all` that also copes with read-only directories a task left
/// behind (it makes them writable and retries). Never follows symlinks.
fn remove_tree(p: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(p) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => {
            make_writable(p);
            std::fs::remove_dir_all(p)
        }
    }
}

fn make_writable(p: &Path) {
    let Ok(md) = std::fs::symlink_metadata(p) else {
        return;
    };
    if !md.is_dir() {
        return;
    }
    let mut perm = md.permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        perm.set_mode(perm.mode() | 0o700);
    }
    #[cfg(not(unix))]
    #[allow(clippy::permissions_set_readonly_false)]
    perm.set_readonly(false);
    let _ = std::fs::set_permissions(p, perm);
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            make_writable(&e.path());
        }
    }
}

/// Kills a task's whole process tree when dropped (timeout, abort, lost
/// connection), unless disarmed after the task exited normally.
///
/// Unix: the task's process group, killed with `killpg(SIGKILL)`.
/// Windows: the task's Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`),
/// killed by closing its handle; the kernel also closes it if the worker
/// process dies.
///
/// After a normal exit the guard is disarmed on both platforms, so
/// background processes a task deliberately leaves running survive it.
/// Killing them would change the documented 1.0 failure semantics, and on
/// Unix the group leader has already been reaped, so a late `killpg` could
/// in principle hit a reused process group id.
pub(crate) struct TreeGuard {
    #[cfg(unix)]
    pgid: Option<u32>,
    #[cfg(windows)]
    job: Option<crate::winjob::Job>,
}

impl TreeGuard {
    #[cfg(not(windows))]
    fn new(pid: Option<u32>) -> Self {
        #[cfg(not(unix))]
        let _ = pid;
        Self {
            #[cfg(unix)]
            pgid: pid,
        }
    }

    /// Puts a child spawned with `CREATE_SUSPENDED` in `job`, then lets it
    /// run. On error the child is still suspended or already killed (the
    /// guard is dropped, closing the job), never running unconfined.
    #[cfg(windows)]
    pub(crate) fn confine(
        child: &tokio::process::Child,
        job: crate::winjob::Job,
    ) -> std::io::Result<Self> {
        let not_running = || std::io::Error::other("process exited before it was resumed");
        let handle = child.raw_handle().ok_or_else(not_running)?;
        let pid = child.id().ok_or_else(not_running)?;
        job.assign(handle)?;
        // From here on, dropping the guard (also on the error path below)
        // kills the child through the job.
        let guard = Self { job: Some(job) };
        crate::winjob::resume_process(pid)?;
        Ok(guard)
    }

    fn disarm(&mut self) {
        #[cfg(unix)]
        {
            self.pgid = None;
        }
        #[cfg(windows)]
        if let Some(job) = self.job.take() {
            job.release();
        }
    }
}

impl Drop for TreeGuard {
    fn drop(&mut self) {
        // Windows: dropping the `job` field closes the handle, which kills
        // the tree. Nothing else to do here.
        #[cfg(unix)]
        if let Some(pid) = self.pgid.take() {
            // SAFETY: killpg only sends a signal; a stale pgid is harmless
            // (ESRCH) and the guard is disarmed once the task exits normally.
            unsafe {
                libc::killpg(pid as libc::pid_t, libc::SIGKILL);
            }
        }
    }
}

/// Detects this machine's hardware. `slots` defaults to the logical CPU count.
pub fn detect_node_info(name: Option<String>, slots: Option<u32>, tags: Vec<String>) -> NodeInfo {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1);
    NodeInfo {
        name: name.unwrap_or_else(hostname),
        os: std::env::consts::OS.into(),
        arch: std::env::consts::ARCH.into(),
        cpus,
        slots: slots.unwrap_or(cpus).max(1),
        mem_mb: crate::hardware::total_memory_mb().unwrap_or(0),
        tags,
        features: vec![],
        gpus: vec![],
        cpu_model: crate::hardware::cpu_model(),
        broker: None,
    }
}

fn hostname() -> String {
    for var in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(h) = std::env::var(var) {
            if !h.is_empty() {
                return h;
            }
        }
    }
    std::process::Command::new("hostname")
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "worker".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 1.2.1 (debug review): a finishing task removed the shared empty
    /// `job-<J>/task-<S>` parents while another task of the job was creating
    /// its workspace under them, which failed with EINVAL/ENOENT.
    #[test]
    fn concurrent_workspaces_never_lose_their_parents() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            BlobStore::open_dir(dir.path().join("artifacts"), StoreConfig::default()).unwrap();
        let root = dir.path().join("workspaces");
        let tree: Arc<std::sync::Mutex<()>> = Arc::default();
        let threads: Vec<_> = (0..4u64)
            .map(|t| {
                let (root, store, tree) = (root.clone(), store.clone(), tree.clone());
                std::thread::spawn(move || {
                    for i in 0..400u64 {
                        let lease = t * 100_000 + i;
                        let w = root
                            .join("job-1")
                            .join(format!("task-{}", i % 3))
                            .join(format!("lease-{lease}"));
                        let busy = Busy::default();
                        make_workspace(&w, &busy, &tree)
                            .unwrap_or_else(|e| panic!("creating {}: {e}", w.display()));
                        drop(WorkspaceGuard {
                            path: w,
                            keep: false,
                            store: store.clone(),
                            owner: format!("lease:{lease}"),
                            busy,
                            tree: tree.clone(),
                        });
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
    }

    /// 1.3 review I1/I2: workspaces are private (0700) whatever the umask (the
    /// broker refuses group-writable ones), and an aborted broker task's
    /// request and result (the request holds the job's environment) are
    /// removed with its workspace, even with --keep-workspaces.
    #[cfg(unix)]
    #[test]
    fn workspaces_are_private_and_broker_files_never_outlive_them() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let store =
            BlobStore::open_dir(dir.path().join("artifacts"), StoreConfig::default()).unwrap();
        // One `tree` lock for both workspaces, as a worker has: the first
        // one's cleanup removes the empty `task-0`/`job-1` directories, and
        // without the shared lock that races the second one creating them
        // (macOS CI saw `EINVAL` from `make_workspace`).
        let tree: Arc<std::sync::Mutex<()>> = Arc::default();
        for keep in [false, true] {
            let ws = dir
                .path()
                .join(format!("workspaces/job-1/task-0/lease-{}", keep as u8));
            let (busy, tree) = (Busy::default(), tree.clone());
            // Not under a changed umask: it is process-wide and would leak
            // into tests running in parallel. Any usual umask (022, 002)
            // gives 0755 or 0775, so 0700 shows the explicit chmod ran.
            make_workspace(&ws, &busy, &tree).unwrap();
            let mode = std::fs::metadata(&ws).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700, "workspace mode {mode:o}");
            let control = crate::isolation::control_dir(&ws);
            std::fs::create_dir(&control).unwrap();
            std::fs::write(control.join("request.json"), "{\"env\":{}}").unwrap();
            drop(WorkspaceGuard {
                path: ws.clone(),
                keep,
                store: store.clone(),
                owner: format!("lease:{}", keep as u8),
                busy,
                tree,
            });
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while control.exists() && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            assert!(
                !control.exists(),
                "broker control dir left behind (keep={keep})"
            );
            if keep {
                assert!(ws.exists(), "--keep-workspaces keeps the workspace itself");
            }
        }
    }

    /// Regression: cancelling a task while a blocking step was still
    /// creating its workspace left the workspace behind, because the cleanup
    /// thread removed it first and the step then recreated it.
    #[test]
    fn workspace_cleanup_waits_for_blocking_steps() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            BlobStore::open_dir(dir.path().join("artifacts"), StoreConfig::default()).unwrap();
        let ws = dir.path().join("workspaces/job-1/task-0/lease-9");
        let guard = WorkspaceGuard {
            path: ws.clone(),
            keep: false,
            store,
            owner: "lease:9".into(),
            busy: Arc::default(),
            tree: Arc::default(),
        };
        let busy = guard.busy.clone();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let step = std::thread::spawn(move || {
            let _busy = enter(&busy).unwrap();
            locked_tx.send(()).unwrap();
            // The task is aborted while this step runs...
            std::thread::sleep(Duration::from_millis(200));
            // ...and the step still creates the workspace afterwards.
            std::fs::create_dir_all(ws.join("out")).unwrap();
            std::fs::write(ws.join("out/a"), b"x").unwrap();
        });
        locked_rx.recv().unwrap();
        drop(guard);
        step.join().unwrap();
        let root = dir.path().join("workspaces");
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::fs::read_dir(&root).unwrap().next().is_some() {
            assert!(Instant::now() < deadline, "workspace left behind");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// What a task that uses a workspace needs, without a coordinator.
    fn local_ctx(dir: &Path) -> Arc<TaskCtx> {
        let local = Local {
            store: BlobStore::open_dir(dir.join("artifacts"), StoreConfig::default()).unwrap(),
            workspaces: dir.join("workspaces"),
            keep: false,
            downloads: Arc::default(),
            tree: Arc::default(),
            broker: None,
        };
        std::fs::create_dir(&local.workspaces).unwrap();
        let data = Some(DataAccess {
            addr: "127.0.0.1:1".into(),
            fingerprint: String::new(),
            token: String::new(),
            worker_id: 1,
            session: String::new(),
        });
        Arc::new(TaskCtx { local, data })
    }

    /// A task that ended before the step that creates its workspace got a
    /// thread left the workspace behind: the cleanup found nothing to remove
    /// or to wait for, and the step created it afterwards. A coordinator
    /// that is killed right after it assigned tasks does that.
    #[test]
    fn workspace_of_a_task_aborted_at_once_is_never_created() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = local_ctx(dir.path());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        rt.block_on(async {
            // The only thread for such steps is taken.
            let (free, taken) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || taken.recv());
            let mut running = JoinSet::new();
            let mut t = task("true", None);
            t.collect = vec!["out".into()];
            let env = InheritedEnv::default();
            running.spawn(run_workspace_task(
                t,
                "w".into(),
                Some(ctx),
                env,
                Control::default(),
            ));
            tokio::time::sleep(Duration::from_millis(50)).await;
            running.shutdown().await;
            // Time for the cleanup, then the step runs.
            tokio::time::sleep(Duration::from_millis(300)).await;
            free.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();
        });
        let left = || {
            std::fs::read_dir(dir.path().join("workspaces"))
                .unwrap()
                .next()
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while let Some(d) = left() {
            assert!(Instant::now() < deadline, "left behind: {d:?}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn task(cmd: &str, timeout: Option<u64>) -> TaskSpec {
        TaskSpec {
            job: 1,
            slot: 0,
            index: 7,
            attempt: 1,
            lease: 1,
            command: cmd.into(),
            cpus: 1,
            timeout_secs: timeout,
            cwd: None,
            env: vec![("GREETING".into(), "hi".into())],
            inputs: None,
            collect: vec![],
            max_output_bytes: None,
            gpus: vec![],
            service: None,
            isolation: Default::default(),
            broker: None,
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn assigned_gpus_are_exposed_and_override_job_env() {
        let mut t = task(
            "echo $CUDA_VISIBLE_DEVICES/$CMESH_GPUS/$CUDA_DEVICE_ORDER",
            None,
        );
        t.env
            .push(("CUDA_VISIBLE_DEVICES".into(), "0,1,2,3".into()));
        t.gpus = vec![2, 0];
        let r = run_task(t.clone(), "w".into()).await;
        assert_eq!(r.stdout_tail.trim(), "2,0/2,0/PCI_BUS_ID");
        // Without a reservation the job's own value is left alone.
        t.gpus.clear();
        let r = run_task(t, "w".into()).await;
        assert_eq!(r.stdout_tail.trim(), "0,1,2,3//");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn captures_output_env_and_exit_code() {
        let r = run_task(
            task(
                "echo $GREETING $CMESH_TASK_INDEX; echo oops >&2; exit 3",
                None,
            ),
            "w".into(),
        )
        .await;
        assert!(!r.success);
        assert_eq!(r.exit_code, Some(3));
        assert_eq!(r.stdout_tail.trim(), "hi 7");
        assert_eq!(r.stderr_tail.trim(), "oops");
    }

    /// Runs `cmd` and returns its CPU time (ms) and peak memory (MiB).
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    async fn used(cmd: &str, timeout: Option<u64>) -> (u64, Option<u64>, TaskResult) {
        let r = run_task(task(cmd, timeout), "w".into()).await;
        let u = r.usage.expect("nothing measured");
        (u.cpu_ms.expect("no CPU time"), u.peak_mem_mb, r)
    }

    /// A process that holds `mb` MiB for `secs` seconds. (With a constant
    /// length, Perl would keep a second copy of the string.)
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn hold(mb: u32, secs: f32) -> String {
        format!("perl -e '$n = {mb} << 20; $x = \"a\" x $n; select(undef, undef, undef, {secs})'")
    }

    /// Two processes at the same time count together. The system's own
    /// number for a finished task is that of the larger one.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[tokio::test]
    async fn memory_of_all_processes_of_a_task_counts() {
        let (big, small) = (hold(150, 2.5), hold(100, 2.5));
        let both = format!("{big} & {small} & wait");
        let in_turn = format!("{}; {}", hold(150, 1.5), hold(100, 1.5));
        // Another task at the same time is not mixed in.
        let (a, b) = tokio::join!(used(&both, None), used(&in_turn, None));
        assert!(a.2.success, "{:?}", a.2);
        let (a, b) = (a.1.unwrap(), b.1.unwrap());
        assert!((250..330).contains(&a), "together: {a} MiB");
        assert!((150..230).contains(&b), "one after the other: {b} MiB");
    }

    /// The process says itself how much CPU time it used. That includes much
    /// system time, and how much differs a lot between machines.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[tokio::test]
    async fn cpu_time_is_measured_also_when_nobody_waits_for_the_process() {
        let burn =
            "perl -e '1 while (times)[0] < 1.3; @t = times; print int(1000 * ($t[0] + $t[1]))'";
        let own = |r: &TaskResult| r.stdout_tail.trim().parse::<u64>().unwrap();
        let (idle, _, _) = used("sleep 1.2", None).await;
        assert!(idle < 300, "{idle} ms for sleeping");
        let (cpu, _, r) = used(burn, None).await;
        let own_ms = own(&r);
        assert!(
            (own_ms - 50..own_ms + 200).contains(&cpu),
            "{cpu} ms, but the process says {own_ms}"
        );
        // Left behind by the shell, which ends first; the task ends with it,
        // because it holds the output open. The time after the last look is
        // missing.
        let (cpu, _, r) = used(&format!("{burn} & true"), None).await;
        let own_ms = own(&r);
        assert!(
            (700..own_ms + 200).contains(&cpu),
            "in the background: {cpu} ms, but the process says {own_ms}"
        );
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[tokio::test]
    async fn a_task_that_is_killed_was_measured() {
        let dir = tempfile::tempdir().unwrap();
        let has_it = dir.path().join("has_it");
        let hold = format!(
            "perl -e '$n = 150 << 20; $x = \"a\" x $n; mkdir $ARGV[0]; sleep 60' '{}'",
            has_it.display()
        );
        // On a busy machine a second can be too short to get the memory.
        for timeout in [1, 5, 25] {
            let (_, mem, r) = used(&hold, Some(timeout)).await;
            assert!(r.error.unwrap().contains("timed out"));
            if has_it.exists() {
                assert!((150..230).contains(&mem.unwrap()), "{mem:?}");
                return;
            }
        }
        panic!("the process never had its memory");
    }

    /// The exit code, and nothing left over: measuring must not take the
    /// child away from the code that waits for it.
    #[cfg(unix)]
    #[tokio::test]
    async fn measuring_does_not_disturb_short_tasks() {
        let run = |i: i32| async move {
            let r = run_task(task(&format!("exit {}", i % 5), None), "w".into()).await;
            assert_eq!((r.exit_code, r.error), (Some(i % 5), None));
        };
        let t0 = Instant::now();
        futures_join((0..200).map(run)).await;
        assert!(t0.elapsed() < Duration::from_secs(20), "{:?}", t0.elapsed());
    }

    #[cfg(unix)]
    async fn futures_join<F: std::future::Future<Output = ()>>(all: impl Iterator<Item = F>) {
        let mut all: Vec<_> = all.map(Box::pin).collect();
        std::future::poll_fn(|cx| {
            all.retain_mut(|f| f.as_mut().poll(cx).is_pending());
            if all.is_empty() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_counts_what_a_task_used() {
        // Two processes with 150 and 100 MiB at the same time.
        let hold = |mb: u32| {
            format!(
                "powershell -NoProfile -Command \"$x = New-Object byte[] ({mb}MB); \
                 for ($i = 0; $i -lt $x.Length; $i += 4096) {{ $x[$i] = 1 }}; Start-Sleep 5\""
            )
        };
        let both = format!("start /b {} & {}", hold(100), hold(150));
        let r = run_task(task(&both, None), "w".into()).await;
        assert!(r.success, "{r:?}");
        let u = r.usage.unwrap();
        assert!(u.cpu_ms.unwrap() > 100, "{u:?}");
        assert!((250..900).contains(&u.peak_mem_mb.unwrap()), "{u:?}");
    }

    /// CM13-06: a result says whether the process started. A failed run
    /// and a timed-out one both started; a failed spawn did not.
    #[cfg(unix)]
    #[tokio::test]
    async fn results_say_whether_the_process_started() {
        let r = run_task(task("exit 3", None), "w".into()).await;
        assert_eq!(r.started, Some(true));
        let r = run_task(task("sleep 30", Some(1)), "w".into()).await;
        assert_eq!(r.started, Some(true), "a timeout ran");
        let mut t = task("true", None);
        t.cwd = Some("/nonexistent/cmesh-cm13-06".into());
        let r = run_task(t, "w".into()).await;
        assert!(r.error.unwrap().starts_with("failed to start"));
        assert_eq!(r.started, Some(false));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_kills_task() {
        let t0 = Instant::now();
        let r = run_task(task("sleep 30", Some(1)), "w".into()).await;
        assert!(!r.success);
        assert!(r.error.unwrap().contains("timed out"));
        assert!(t0.elapsed() < Duration::from_secs(5));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_timed_out_task_keeps_its_output() {
        let cmd = "yes abcdefgh | head -c 200000; echo END; echo oops >&2; sleep 30";
        let r = run_task(task(cmd, Some(3)), "w".into()).await;
        assert_eq!(r.error.as_deref(), Some("timed out after 3s"));
        assert_eq!((r.success, r.exit_code), (false, None));
        assert!(r.stdout_tail.len() <= OUTPUT_TAIL);
        assert!(r.stdout_tail.ends_with("END\n"));
        assert_eq!(r.stderr_tail, "oops\n");

        // Also when it closed its streams long before.
        let cmd = "echo out; echo err >&2; exec >&- 2>&-; sleep 30";
        let r = run_task(task(cmd, Some(3)), "w".into()).await;
        assert_eq!(r.error.as_deref(), Some("timed out after 3s"));
        assert_eq!((&*r.stdout_tail, &*r.stderr_tail), ("out\n", "err\n"));
    }

    /// The worker has usually read nothing yet when this task is killed: the
    /// only thread is busy until the task has printed. Several times, as it
    /// is up to chance whether the worker looks at the output or the kill
    /// first.
    #[cfg(unix)]
    #[tokio::test]
    async fn output_still_in_the_pipe_of_a_killed_task_is_kept() {
        let tmp = tempfile::tempdir().unwrap();
        for i in 0..10 {
            let printed = tmp.path().join(format!("printed-{i}"));
            let cmd = format!(
                "echo last; echo words >&2; touch {}; sleep 30",
                printed.display()
            );
            let (tx, rx) = tokio::sync::oneshot::channel();
            let ctl = Control {
                kill: Some(rx),
                ..Default::default()
            };
            let env = InheritedEnv::default();
            let (r, ()) = tokio::join!(
                run_task_killable(task(&cmd, None), "w".into(), &env, ctl),
                async {
                    let t0 = Instant::now();
                    while !printed.exists() {
                        assert!(t0.elapsed() < Duration::from_secs(30));
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    tx.send("health check failed".into()).unwrap();
                }
            );
            assert_eq!(r.error.as_deref(), Some("health check failed"));
            assert_eq!((&*r.stdout_tail, &*r.stderr_tail), ("last\n", "words\n"));
        }
    }

    /// A process that left the task's process group survives the kill and
    /// holds the streams open; the result does not wait for it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_process_that_escaped_does_not_hold_up_the_result() {
        let cmd = "echo out; python3 -c 'import os,time; os.setsid(); \
                   print(\"away\", flush=True); time.sleep(15)' & sleep 30";
        let t0 = Instant::now();
        let r = run_task(task(cmd, Some(3)), "w".into()).await;
        let took = t0.elapsed();
        assert_eq!(r.error.as_deref(), Some("timed out after 3s"));
        assert!(r.stdout_tail.starts_with("out\n"), "{r:?}");
        assert!(took < Duration::from_secs(10), "{took:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn output_is_truncated_to_tail() {
        let r = run_task(
            task("yes abcdefgh | head -c 200000; echo END", None),
            "w".into(),
        )
        .await;
        assert!(r.success);
        assert!(r.stdout_tail.len() <= OUTPUT_TAIL);
        assert!(r.stdout_tail.trim_end().ends_with("END"));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_captures_output_env_and_exit_code() {
        // Runs suspended, is assigned to a job and resumed: the whole
        // `confine` path, plus the `release` path on normal exit.
        let r = run_task(
            task(
                "echo %GREETING% %CMESH_TASK_INDEX%& echo oops 1>&2& exit /b 3",
                None,
            ),
            "w".into(),
        )
        .await;
        assert_eq!(r.error, None);
        assert!(!r.success);
        assert_eq!(r.exit_code, Some(3));
        assert_eq!(r.stdout_tail.trim(), "hi 7");
        assert_eq!(r.stderr_tail.trim(), "oops");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_double_quotes_reach_cmd_intact() {
        // Regression: default MSVC-style escaping turned `"` into `\"`, which
        // cmd.exe passes through literally.
        let r = run_task(
            task(r#"echo "a b" & if "x y"=="x y" (echo same)"#, None),
            "w".into(),
        )
        .await;
        assert_eq!(r.error, None, "{:?}", r.stderr_tail);
        assert!(r.success, "stderr: {}", r.stderr_tail);
        let out: Vec<&str> = r.stdout_tail.lines().map(str::trim).collect();
        assert_eq!(out, ["\"a b\"", "same"]);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_timeout_kills_task() {
        let t0 = Instant::now();
        let cmd = "echo before& echo oops 1>&2& ping -n 30 127.0.0.1 >nul";
        let r = run_task(task(cmd, Some(3)), "w".into()).await;
        assert!(!r.success);
        assert_eq!(r.stdout_tail.trim(), "before");
        assert_eq!(r.stderr_tail.trim(), "oops");
        assert!(r.error.unwrap().contains("timed out"));
        assert!(t0.elapsed() < Duration::from_secs(12));
    }

    const ENV_CHILD: &str = "CMESH_TEST_ENV_SCRUB_CHILD";

    /// Child half of `tasks_never_see_worker_credentials`: runs a task that
    /// dumps its environment, with the secrets set in *this* process's
    /// environment (as `cmesh worker` started from a shell that exported
    /// them would have). Does nothing in a normal test run.
    #[tokio::test]
    async fn env_scrub_child_helper() {
        if std::env::var_os(ENV_CHILD).is_none() {
            return;
        }
        // Filtered so the dump fits in the 8 KiB output tail.
        let dump = if cfg!(windows) {
            r#"set | findstr /I "CMESH UNRELATED GREETING SECRET INJECTED 10.0.0.1""#
        } else {
            r"env | grep -i -E 'cmesh|unrelated|greeting|secret|injected|10\.0\.0\.1'"
        };
        let mut t = task(dump, Some(30));
        t.env = vec![
            ("CMESH_ADMIN_TOKEN".into(), "a_injected_by_job".into()),
            ("cmesh_worker_token".into(), "w_injected_by_job".into()),
            ("CMESH_JOB".into(), "999".into()),
            ("GREETING".into(), "hi".into()),
        ];
        let inherit = match std::env::var("CMESH_TEST_ENV_ALLOW") {
            Ok(names) => InheritedEnv::only(names.split(',').map(String::from).collect()).unwrap(),
            Err(_) => InheritedEnv::default(),
        };
        let r = run_task_killable(t, "w".into(), &inherit, Control::default()).await;
        assert!(r.success, "{r:?}");
        print!("BEGIN-ENV\n{}\nEND-ENV", r.stdout_tail);
    }

    /// The environment a task sees on a worker holding secrets, with
    /// `allow` as its allowlist.
    fn dumped_env(allow: Option<&str>) -> String {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "worker::tests::env_scrub_child_helper",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(ENV_CHILD, "1")
        .env("CMESH_WORKER_TOKEN", "w_secret_worker_token")
        .env("CMESH_ADMIN_TOKEN", "a_secret_admin_token")
        .env("CMESH_FINGERPRINT", "sha256:secretfp")
        .env("CMESH_COORDINATOR", "10.0.0.1:7878")
        .env("CMESH_SOMETHING_NEW", "x")
        .env("UNRELATED_VAR", "kept")
        .env("UNRELATED_SECRET", "other");
        if let Some(a) = allow {
            cmd.env("CMESH_TEST_ENV_ALLOW", a);
        }
        let out = cmd.output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "child failed: {stdout}");
        stdout
            .split("BEGIN-ENV\n")
            .nth(1)
            .and_then(|s| s.split("\nEND-ENV").next())
            .unwrap_or_else(|| panic!("no env dump in {stdout}"))
            .to_string()
    }

    /// Issue #10: with an allowlist, only the listed variables, the job's
    /// own and ComputeMesh's reach the task.
    #[test]
    fn an_allowlist_limits_what_tasks_inherit() {
        let env = dumped_env(Some("PATH,UNRELATED_VAR"));
        let has = |line: &str| env.lines().any(|l| l.trim_end() == line);
        for v in ["UNRELATED_VAR=kept", "GREETING=hi", "CMESH_JOB=1"] {
            assert!(has(v), "{v} missing:\n{env}");
        }
        assert!(!env.contains("UNRELATED_SECRET"), "{env}");
        assert!(!env.contains("secret_admin_token"), "{env}");
        assert!(dumped_env(None).contains("UNRELATED_SECRET=other"));
    }

    #[test]
    fn tasks_never_see_worker_credentials() {
        let env = dumped_env(None);
        for secret in [
            "w_secret_worker_token",
            "a_secret_admin_token",
            "secretfp",
            "10.0.0.1",
            "CMESH_SOMETHING_NEW",
            "CMESH_WORKER_TOKEN",
            "CMESH_ADMIN_TOKEN",
            "injected_by_job",
        ] {
            assert!(
                !env.contains(secret),
                "{secret} leaked into the task:\n{env}"
            );
        }
        let has = |line: &str| env.lines().any(|l| l.trim_end() == line);
        assert!(has("UNRELATED_VAR=kept"), "{env}");
        assert!(has("GREETING=hi"), "{env}");
        // The variables ComputeMesh sets on purpose are still there, and a
        // job cannot override them.
        for v in [
            "CMESH_JOB=1",
            "CMESH_TASK_INDEX=7",
            "CMESH_ATTEMPT=1",
            "CMESH_CPUS=1",
        ] {
            assert!(has(v), "{v} missing:\n{env}");
        }
    }

    #[test]
    fn detects_hardware() {
        let n = detect_node_info(Some("x".into()), None, vec!["gpu".into()]);
        assert_eq!(n.name, "x");
        assert!(n.cpus >= 1 && n.slots == n.cpus);
        assert_eq!(n.tags, vec!["gpu".to_string()]);
    }
}
