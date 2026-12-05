//! The coordinator: accepts workers and clients, owns the [`Scheduler`], and
//! pushes assignments to workers over their connections.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::Result;
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};
use tokio::sync::{mpsc, Notify, Semaphore};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::protocol::{
    read_msg, read_msg_max, token_eq, write_msg, Msg, NodeInfo, WorkerId, WorkerView,
    MAX_HELLO_FRAME, PROTOCOL_VERSION,
};

/// Connections allowed to sit in the unauthenticated handshake at once.
const MAX_PENDING_HANDSHAKES: usize = 64;
/// Task rows per job report (fewer when output tails are included) so a
/// report always fits in one frame.
const REPORT_LIMIT: usize = 10_000;
const REPORT_LIMIT_WITH_OUTPUT: usize = 500;
use crate::scheduler::Scheduler;
use crate::util::AbortOnDrop;

#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    pub token: String,
    /// A worker silent for this long is considered dead and its tasks requeued.
    pub heartbeat_timeout: Duration,
}

impl CoordinatorConfig {
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            heartbeat_timeout: Duration::from_secs(15),
        }
    }
}

struct Conn {
    tx: mpsc::UnboundedSender<Msg>,
    kill: Arc<Notify>,
    addr: SocketAddr,
    connected: Instant,
    last_seen: Instant,
}

struct State {
    sched: Scheduler,
    conns: HashMap<WorkerId, Conn>,
}

struct Shared {
    cfg: CoordinatorConfig,
    state: Mutex<State>,
    handshakes: Arc<Semaphore>,
    next_id: AtomicU64,
}

pub struct Coordinator {
    listener: TcpListener,
    shared: Arc<Shared>,
}

impl Shared {
    /// Locks the state. A panic while holding the lock must not take the whole
    /// coordinator down with it, so poisoning is ignored: every mutation of
    /// the scheduler leaves it consistent at each step.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Coordinator {
    pub async fn bind(addr: impl ToSocketAddrs, cfg: CoordinatorConfig) -> Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        Ok(Self {
            listener,
            shared: Arc::new(Shared {
                cfg,
                state: Mutex::new(State {
                    sched: Scheduler::new(),
                    conns: HashMap::new(),
                }),
                next_id: AtomicU64::new(1),
                handshakes: Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES)),
            }),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .expect("bound listener has an address")
    }

    /// Serves until the returned future is dropped. Every connection task is
    /// owned by this future, so dropping it disconnects all workers and
    /// clients (they will reconnect to the next coordinator).
    pub async fn run(self) -> Result<()> {
        let mut tasks = JoinSet::new();
        tasks.spawn(reaper(self.shared.clone()));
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

/// Periodically disconnects workers that stopped heartbeating. The worker's
/// own connection task does the cleanup, so there is one removal path.
async fn reaper(shared: Arc<Shared>) {
    let timeout = shared.cfg.heartbeat_timeout;
    let mut tick = tokio::time::interval((timeout / 4).max(Duration::from_millis(50)));
    loop {
        tick.tick().await;
        let st = shared.lock();
        for (id, c) in &st.conns {
            if c.last_seen.elapsed() > timeout {
                warn!(worker = id, "heartbeat timeout, dropping worker");
                c.kill.notify_one();
            }
        }
    }
}

/// Runs the scheduler and ships assignments. If a worker's channel is closed
/// its connection task is told to shut down; that task's cleanup requeues the
/// work, so removal still happens in exactly one place.
fn dispatch(st: &mut State) {
    {
        let assignments = st.sched.schedule();
        for a in assignments {
            let ok = st
                .conns
                .get(&a.worker)
                .map(|c| {
                    c.tx.send(Msg::Assign {
                        task: a.task.clone(),
                    })
                    .is_ok()
                })
                .unwrap_or(false);
            if ok {
                debug!(
                    worker = a.worker,
                    job = a.task.job,
                    index = a.task.index,
                    "assigned"
                );
            } else if let Some(c) = st.conns.get(&a.worker) {
                c.kill.notify_one();
            }
        }
    }
}

async fn handle_conn(shared: Arc<Shared>, stream: TcpStream, addr: SocketAddr) -> Result<()> {
    stream.set_nodelay(true)?;
    let (mut rd, mut wr) = stream.into_split();

    // Bound the cost of unauthenticated peers: few at a time, small frames.
    let Ok(permit) = shared.handshakes.clone().try_acquire_owned() else {
        debug!(%addr, "too many pending handshakes, dropping connection");
        return Ok(());
    };
    let hello = tokio::time::timeout(
        Duration::from_secs(10),
        read_msg_max(&mut rd, MAX_HELLO_FRAME),
    )
    .await;
    drop(permit);
    let hello = match hello {
        Ok(Ok(Some(m))) => m,
        _ => return Ok(()),
    };

    let (version, token) = match &hello {
        Msg::HelloWorker { version, token, .. } | Msg::HelloClient { version, token } => {
            (*version, token.as_str())
        }
        _ => {
            write_msg(
                &mut wr,
                &Msg::Rejected {
                    reason: "expected hello".into(),
                },
            )
            .await?;
            return Ok(());
        }
    };
    if version != PROTOCOL_VERSION {
        let reason = format!(
            "protocol version {version} unsupported (coordinator speaks {PROTOCOL_VERSION})"
        );
        write_msg(&mut wr, &Msg::Rejected { reason }).await?;
        return Ok(());
    }
    if !token_eq(token, &shared.cfg.token) {
        warn!(%addr, "rejected connection with bad token");
        write_msg(
            &mut wr,
            &Msg::Rejected {
                reason: "invalid token".into(),
            },
        )
        .await?;
        return Ok(());
    }

    match hello {
        Msg::HelloWorker { info, .. } => serve_worker(shared, rd, wr, addr, info).await,
        Msg::HelloClient { .. } => {
            write_msg(&mut wr, &Msg::Welcome { id: 0 }).await?;
            while let Some(req) = read_msg(&mut rd).await? {
                let resp = handle_client(&shared, req);
                write_msg(&mut wr, &resp).await?;
            }
            Ok(())
        }
        _ => unreachable!(),
    }
}

async fn serve_worker(
    shared: Arc<Shared>,
    mut rd: OwnedReadHalf,
    mut wr: tokio::net::tcp::OwnedWriteHalf,
    addr: SocketAddr,
    mut info: NodeInfo,
) -> Result<()> {
    let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
    info.slots = info.slots.max(1);
    let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
    let kill = Arc::new(Notify::new());

    write_msg(&mut wr, &Msg::Welcome { id }).await?;
    // The writer also pings the worker, so a worker on a half-open
    // connection notices it was dropped and stops running orphaned tasks.
    let ping_every =
        (shared.cfg.heartbeat_timeout / 3).clamp(Duration::from_millis(50), Duration::from_secs(5));
    let _writer = AbortOnDrop(tokio::spawn(async move {
        let mut ping = tokio::time::interval(ping_every);
        loop {
            let msg = tokio::select! {
                m = rx.recv() => match m { Some(m) => m, None => break },
                _ = ping.tick() => Msg::Heartbeat { running: 0 },
            };
            if write_msg(&mut wr, &msg).await.is_err() {
                break;
            }
        }
    }));

    info!(
        worker = id,
        name = %info.name,
        %addr,
        slots = info.slots,
        mem_mb = info.mem_mb,
        tags = ?info.tags,
        "worker joined"
    );
    {
        let mut st = shared.lock();
        st.sched.add_worker(id, info);
        let now = Instant::now();
        st.conns.insert(
            id,
            Conn {
                tx,
                kill: kill.clone(),
                addr,
                connected: now,
                last_seen: now,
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

    loop {
        let msg = tokio::select! {
            m = in_rx.recv() => match m { Some(m) => m, None => break },
            _ = kill.notified() => break,
        };
        let mut st = shared.lock();
        if let Some(c) = st.conns.get_mut(&id) {
            c.last_seen = Instant::now();
        }
        match msg {
            Msg::Heartbeat { .. } => {}
            Msg::TaskDone { result } => {
                let (job, index, ok) = (result.job, result.index, result.success);
                if st.sched.complete(id, result).is_accepted() {
                    debug!(worker = id, job, index, ok, "task finished");
                    if let Some(j) = st.sched.job(job) {
                        if j.is_finished() {
                            let v = j.view();
                            info!(
                                job,
                                succeeded = v.succeeded,
                                failed = v.failed,
                                "job finished"
                            );
                        }
                    }
                } else {
                    debug!(worker = id, job, index, "ignored stale result");
                }
                dispatch(&mut st);
            }
            other => debug!(worker = id, "unexpected message from worker: {other:?}"),
        }
    }

    let mut st = shared.lock();
    st.conns.remove(&id);
    let requeued = st.sched.remove_worker(id);
    info!(worker = id, requeued, "worker left");
    dispatch(&mut st);
    Ok(())
}

fn handle_client(shared: &Shared, req: Msg) -> Msg {
    let mut st = shared.lock();
    match req {
        Msg::Submit { job } => {
            let name = job.name.clone();
            match st.sched.submit(job) {
                Ok((id, tasks)) => {
                    info!(job = id, %name, tasks, "job submitted");
                    dispatch(&mut st);
                    Msg::Submitted { id, tasks }
                }
                Err(message) => Msg::Error { message },
            }
        }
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
                        running: w.inflight.len(),
                        completed: w.completed,
                        failed: w.failed,
                        connected_secs: c.map(|c| c.connected.elapsed().as_secs()).unwrap_or(0),
                    }
                })
                .collect();
            workers.sort_by_key(|w| w.id);
            let jobs = st.sched.jobs().map(|j| j.view()).collect();
            Msg::StatusReport { workers, jobs }
        }
        Msg::JobQuery {
            id,
            tasks,
            failed_only,
            output,
            limit,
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
            match st.sched.task_views(id, failed_only, output, limit) {
                Some((job, tasks, truncated)) => Msg::JobReport {
                    job,
                    tasks,
                    truncated,
                },
                None => Msg::Error {
                    message: format!("no job {id}"),
                },
            }
        }
        Msg::CancelJob { id } => {
            // TODO(integration): send each abort to its worker as Msg::Abort.
            // Until then the processes run to completion; their resources are
            // released when their results arrive.
            match st.sched.cancel(id) {
                Some(aborts) => {
                    info!(job = id, running = aborts.len(), "job cancelled");
                    Msg::Ok
                }
                None => Msg::Error {
                    message: format!("no job {id}"),
                },
            }
        }
        other => Msg::Error {
            message: format!("unsupported request: {other:?}"),
        },
    }
}
