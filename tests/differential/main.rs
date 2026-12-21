//! Differential harness for Chronos, ported to ComputeMesh 1.3.0-rc.3 (ADR-0053 of the Chronos project, milestones
//! E2, services in E5; first written for 1.2.1 under ADR-0052, milestone D2).
//!
//! Each test runs one Chronos scenario against **real, separate `cmesh` processes** on this host: a coordinator
//! process, worker processes, real TLS over loopback TCP, and real task processes. Faults are real too: `SIGKILL` of a
//! worker or of the coordinator, a restart on the same state directory, `cancel` from an admin client, and a TCP relay
//! that stops forwarding without closing either socket (a half-open partition).
//!
//! The harness observes from the outside only, through documented outputs: `cmesh ... --json` documents (schema
//! `computemesh.cli/v1`, docs/json-output.md; any other schema is refused), their exit codes, the files `cmesh fetch`
//! downloads, the files each task writes about itself (`pid-*`), and the process table. The coordinator's log is read
//! only for the credentials and the epoch it prints at start. Nothing in `src/` is changed or instrumented. Each run is written as a `chronos-observation/2` file that Chronos's `compare` command checks against
//! its model's prediction. That file is an implementation test on one host, not a production observation, and its
//! counts are not performance figures.
//!
//! The tests are `#[ignore]`: they take a minute or more each and start processes. Run them with
//!
//! ```sh
//! cargo build --release && cargo test --release --test differential -- --ignored --test-threads 1
//! ```
//!
//! Observation files go to `$CHRONOS_OBSERVATION_DIR` (default `target/chronos-observations`). `$CHRONOS_RUNS` repeats
//! each scenario (default 1).
#![cfg(unix)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// The ComputeMesh revision every Chronos prediction is made for (1.3.0-rc.3, Chronos model `computemesh-1.3.0-rc.3`).
const PINNED: &str = "101532e42e9cbb011858aa4f836abb805122bd1b";
/// The only JSON schema the harness reads.
const CLI_SCHEMA: &str = "computemesh.cli/v1";
/// One Chronos tick: 250 ms, the unit the model reads ComputeMesh's constants in.
const TICK: Duration = Duration::from_millis(250);
/// How often the process monitor looks at the task processes.
const SAMPLE: Duration = Duration::from_millis(100);
const EVIDENCE: &str = "implementation test (ComputeMesh, local host)";
const HARNESS: &str = "computemesh tests/differential";

// ---------------------------------------------------------------------------------------------------------------
// Scenarios: the Chronos files in `rust/differential/1.3.0-rc.3/` of the Chronos repository, translated by hand. The digests
// are those files' SHA-256; Chronos refuses to compare an observation whose digest differs from its prediction's.
// ---------------------------------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Fault {
    /// `SIGKILL` of a worker process.
    KillWorker(&'static str),
    /// The same worker started again with its name and state directory.
    RestartWorker(&'static str),
    /// `SIGKILL` of the coordinator process.
    KillCoordinator,
    /// The coordinator started again on its state directory and port.
    RestartCoordinator,
    /// The relay in front of these workers stops forwarding; no socket is closed.
    Partition,
    /// The relay forwards again, buffered bytes and closes included.
    Heal,
    /// `cancel` of the job from the admin client.
    Cancel,
    /// `SIGSTOP` of a worker process: frozen, sockets open, its task processes still running.
    StopWorker(&'static str),
    /// `SIGCONT` of a stopped worker process.
    ContinueWorker(&'static str),
    /// `SIGKILL` of the running process of a service's replica (by slot).
    KillReplica(usize),
    /// From now on the replica's exec health check fails: the harness creates the file the check tests.
    HealthFail(usize),
    /// From now on the replica's exec health check passes: the harness removes that file.
    HealthPass(usize),
}

/// A service's health check, in seconds and checks, as `cmesh service run` takes it.
#[derive(Clone, Copy)]
struct Health {
    interval: u64,
    threshold: u32,
    start_period: u64,
}

/// A service scenario: `cmesh service run` instead of `submit` (ADR-0053 §4.4, milestone E5).
#[derive(Clone, Copy)]
struct Svc {
    replicas: u32,
    /// `--max-backoff`, in seconds: the model's default is 60, `cmesh`'s 300, so the harness always passes it.
    max_backoff: u64,
    health: Option<Health>,
    /// A replica that exits with code 1 after this many milliseconds; `None`, one that runs until it is stopped.
    exit_after_ms: Option<u64>,
}

struct Scenario {
    file: &'static str,
    sha256: &'static str,
    workers: &'static [&'static str],
    /// Workers whose every connection goes through the relay.
    relayed: &'static [&'static str],
    slots: u32,
    /// Task length in ticks, low and high (inclusive), as the model's `task_ticks`.
    task_ticks: (u64, u64),
    tasks: i64,
    submit_at: u64,
    faults: &'static [(u64, Fault)],
    durable_fsync: bool,
    horizon: u64,
    /// A service scenario; `tasks` is then its number of replicas and `task_ticks` is unused.
    service: Option<Svc>,
}

const CANCEL_RUNNING: Scenario = Scenario {
    file: "cancel-running.json",
    sha256: "93f04f81c73296e4766ce3320d59c9dcd397615ec816280637ed7cbafc896e97",
    workers: &["n2", "n3"],
    relayed: &[],
    slots: 2,
    task_ticks: (80, 120),
    tasks: 6,
    submit_at: 5,
    faults: &[(60, Fault::Cancel)],
    durable_fsync: false,
    horizon: 600,
    service: None,
};

const WORKER_KILL: Scenario = Scenario {
    file: "worker-kill.json",
    sha256: "e2a302c3199a125dfbd6287256d98fc98d51e7c82b7bab99c2d2db0834003a02",
    workers: &["n2", "n3", "n4"],
    relayed: &[],
    slots: 2,
    task_ticks: (20, 60),
    tasks: 12,
    submit_at: 5,
    faults: &[
        (30, Fault::KillWorker("n3")),
        (50, Fault::RestartWorker("n3")),
    ],
    durable_fsync: false,
    horizon: 1200,
    service: None,
};

const STALE_PARTITION: Scenario = Scenario {
    file: "stale-partition.json",
    sha256: "7b342d2a671aea54529e0448df43060cdbae0a37d003d856a08c37b75afc4926",
    workers: &["n2", "n3", "n4"],
    relayed: &["n2"],
    slots: 2,
    task_ticks: (100, 140),
    tasks: 4,
    submit_at: 5,
    faults: &[(20, Fault::Partition), (200, Fault::Heal)],
    durable_fsync: false,
    horizon: 1200,
    service: None,
};

const PUBLISH_RESTART: Scenario = Scenario {
    file: "publish-restart.json",
    sha256: "134cb8d032ab4cc0ecbffef0126163e4bb6718b9295afd0660d273518fdde562",
    workers: &["n2", "n3", "n4"],
    relayed: &[],
    slots: 2,
    task_ticks: (20, 60),
    tasks: 6,
    submit_at: 5,
    faults: &[
        (45, Fault::KillCoordinator),
        (65, Fault::RestartCoordinator),
    ],
    durable_fsync: true,
    horizon: 1200,
    service: None,
};

/// The model has no pause, so `worker-stop.json` models the freeze as its nearest fault, a partition of the worker;
/// a frozen worker, unlike a partitioned one, runs no timer of its own until it resumes.
const WORKER_STOP: Scenario = Scenario {
    file: "worker-stop.json",
    sha256: "bbf17eb05c62a0defcf230dac723e09c25867a55895bc2548ad5a2722f6f8897",
    workers: &["n2", "n3", "n4"],
    relayed: &[],
    slots: 2,
    task_ticks: (80, 120),
    tasks: 6,
    submit_at: 5,
    faults: &[
        (30, Fault::StopWorker("n3")),
        (130, Fault::ContinueWorker("n3")),
    ],
    durable_fsync: false,
    horizon: 1200,
    service: None,
};

/// New for 1.3 (ADR-0053 §4.1): cancel while four run, then one tick later SIGKILL of a worker, and a restart.
const CANCEL_THEN_WORKER_KILL: Scenario = Scenario {
    file: "cancel-then-worker-kill.json",
    sha256: "d5e4b9073f842a6de28670b983fe947429eda33d60d957a889f77407fcc849a1",
    workers: &["n2", "n3"],
    relayed: &[],
    slots: 2,
    task_ticks: (80, 120),
    tasks: 6,
    submit_at: 5,
    faults: &[
        (60, Fault::Cancel),
        (61, Fault::KillWorker("n3")),
        (80, Fault::RestartWorker("n3")),
    ],
    durable_fsync: false,
    horizon: 600,
    service: None,
};

/// Chronos ADR-0055 D3, the guard of E6-1: the same cancel, but the worker is killed ten ticks (2.5 s) later, well
/// after the abort has reached it, so no task process may be left to orphan. `cancel_then_worker_kill` keeps the race
/// one tick after the cancel; Chronos sweeps that kill by one tick, and this scenario keeps h4 strict.
const CANCEL_THEN_LATE_WORKER_KILL: Scenario = Scenario {
    file: "cancel-then-late-worker-kill.json",
    sha256: "b64e6e93678467982b26d442fa76516783c22fefdd9050ec79fd90206c80d98c",
    workers: &["n2", "n3"],
    relayed: &[],
    slots: 2,
    task_ticks: (80, 120),
    tasks: 6,
    submit_at: 5,
    faults: &[
        (60, Fault::Cancel),
        (70, Fault::KillWorker("n3")),
        (80, Fault::RestartWorker("n3")),
    ],
    durable_fsync: false,
    horizon: 600,
    service: None,
};

/// New for 1.3 (ADR-0053 §4.2): the only worker is killed five times while it runs the one task.
const WORKER_LOSS_BOUND: Scenario = Scenario {
    file: "worker-loss-bound.json",
    sha256: "dbc88753780e354d124396f2e7b5500331e73a8768293d110063f3d5b63fdd08",
    workers: &["n2"],
    relayed: &[],
    slots: 1,
    task_ticks: (400, 400),
    tasks: 1,
    submit_at: 5,
    faults: &[
        (40, Fault::KillWorker("n2")),
        (45, Fault::RestartWorker("n2")),
        (120, Fault::KillWorker("n2")),
        (125, Fault::RestartWorker("n2")),
        (200, Fault::KillWorker("n2")),
        (205, Fault::RestartWorker("n2")),
        (280, Fault::KillWorker("n2")),
        (285, Fault::RestartWorker("n2")),
        (360, Fault::KillWorker("n2")),
        (365, Fault::RestartWorker("n2")),
    ],
    durable_fsync: false,
    horizon: 900,
    service: None,
};

// Services (ADR-0053 §4.4, milestone E5): the files E4 added to `rust/differential/1.3.0-rc.3/`. Two workers of two
// slots, a service submitted at tick 5. A service never finishes, so each run lasts until its horizon.

const SERVICE_HEALTH: Health = Health {
    interval: 1,
    threshold: 3,
    start_period: 2,
};

const fn svc(replicas: u32, health: Option<Health>) -> Option<Svc> {
    Some(Svc {
        replicas,
        max_backoff: 60,
        health,
        exit_after_ms: None,
    })
}

const REPLICA_CRASH: Scenario = Scenario {
    file: "replica-crash.json",
    sha256: "fb6391ddede172613b52c2049dae3cd81fe6a51486bf4a3abd40f08776a10b70",
    workers: &["n2", "n3"],
    relayed: &[],
    slots: 2,
    task_ticks: (0, 0),
    tasks: 2,
    submit_at: 5,
    faults: &[(100, Fault::KillReplica(0))],
    durable_fsync: false,
    horizon: 600,
    service: svc(2, None),
};

/// The model's `run_ticks: 2`: the replica exits with code 1 half a second after it starts.
const REPLICA_CRASH_LOOP: Scenario = Scenario {
    file: "replica-crash-loop.json",
    sha256: "f078a2030be2b06fb1662c8d62789ca42d31b1030a3e249948fcf29b0e2a4e98",
    workers: &["n2", "n3"],
    relayed: &[],
    slots: 2,
    task_ticks: (0, 0),
    tasks: 1,
    submit_at: 5,
    faults: &[],
    durable_fsync: false,
    horizon: 600,
    service: Some(Svc {
        replicas: 1,
        max_backoff: 30,
        health: None,
        exit_after_ms: Some(500),
    }),
};

/// The model's scheduled probe outcomes are a file the exec check tests: present, the check fails.
const REPLICA_UNHEALTHY: Scenario = Scenario {
    file: "replica-unhealthy.json",
    sha256: "5f1a4f0e5291dc8bf3182209b0f789c2c381bd40e96ef9c81247d6715fced01c",
    workers: &["n2", "n3"],
    relayed: &[],
    slots: 2,
    task_ticks: (0, 0),
    tasks: 1,
    submit_at: 5,
    faults: &[(100, Fault::HealthFail(0)), (200, Fault::HealthPass(0))],
    durable_fsync: false,
    horizon: 400,
    service: svc(1, Some(SERVICE_HEALTH)),
};

const REPLICA_WORKER_KILL: Scenario = Scenario {
    file: "replica-worker-kill.json",
    sha256: "6bd043ad7ca502b69864368025a1bf25ea4732a12c7f94c6c659344ace440027",
    workers: &["n2", "n3"],
    relayed: &[],
    slots: 2,
    task_ticks: (0, 0),
    tasks: 2,
    submit_at: 5,
    faults: &[
        (100, Fault::KillWorker("n2")),
        (200, Fault::RestartWorker("n2")),
    ],
    durable_fsync: false,
    horizon: 600,
    service: svc(2, None),
};

const REPLICA_COORDINATOR_RESTART: Scenario = Scenario {
    file: "replica-coordinator-restart.json",
    sha256: "74f2206b7d6ca1d4278e9a68170ef131d7d45053491b6181fa14a7dd8051f6c4",
    workers: &["n2", "n3"],
    relayed: &[],
    slots: 2,
    task_ticks: (0, 0),
    tasks: 2,
    submit_at: 5,
    faults: &[
        (100, Fault::KillCoordinator),
        (140, Fault::RestartCoordinator),
    ],
    durable_fsync: false,
    horizon: 600,
    service: svc(2, None),
};

/// Worker `n2` behind the relay, cut off past the 15 s eviction while the checks fail.
const REPLICA_STALE_REPORT: Scenario = Scenario {
    file: "replica-stale-report.json",
    sha256: "0bc62072a754c26478b64016a6d63c7e497a1567ee1b1477983f7898afc1ecf8",
    workers: &["n2", "n3"],
    relayed: &["n2"],
    slots: 2,
    task_ticks: (0, 0),
    tasks: 2,
    submit_at: 5,
    faults: &[
        (100, Fault::Partition),
        (130, Fault::HealthFail(0)),
        (135, Fault::HealthFail(1)),
        (170, Fault::Heal),
        (300, Fault::HealthPass(0)),
        (300, Fault::HealthPass(1)),
    ],
    durable_fsync: false,
    horizon: 700,
    service: svc(2, Some(SERVICE_HEALTH)),
};

/// `cmesh service stop ID --json` at tick 100, then `cmesh wait ID --json`.
const SERVICE_STOP: Scenario = Scenario {
    file: "service-stop.json",
    sha256: "9a910dec9747ac5b55d5c823e57d629c59ed08bb52102e07fe69925c6f9fda2e",
    workers: &["n2", "n3"],
    relayed: &[],
    slots: 2,
    task_ticks: (0, 0),
    tasks: 2,
    submit_at: 5,
    faults: &[(100, Fault::Cancel)],
    durable_fsync: false,
    horizon: 400,
    service: svc(2, Some(SERVICE_HEALTH)),
};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about two and a half minutes; run with --ignored"]
async fn replica_crash() {
    observe(&REPLICA_CRASH).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about two and a half minutes; run with --ignored"]
async fn replica_crash_loop() {
    observe(&REPLICA_CRASH_LOOP).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about two minutes; run with --ignored"]
async fn replica_unhealthy() {
    observe(&REPLICA_UNHEALTHY).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about two and a half minutes; run with --ignored"]
async fn replica_worker_kill() {
    observe(&REPLICA_WORKER_KILL).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about two and a half minutes; run with --ignored"]
async fn replica_coordinator_restart() {
    observe(&REPLICA_COORDINATOR_RESTART).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about three minutes; run with --ignored"]
async fn replica_stale_report() {
    observe(&REPLICA_STALE_REPORT).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about two minutes; run with --ignored"]
async fn service_stop() {
    observe(&SERVICE_STOP).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about a minute; run with --ignored (see the module documentation)"]
async fn cancel_then_worker_kill() {
    observe(&CANCEL_THEN_WORKER_KILL).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about a minute; run with --ignored (see the module documentation)"]
async fn cancel_then_late_worker_kill() {
    observe(&CANCEL_THEN_LATE_WORKER_KILL).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about four minutes; run with --ignored (see the module documentation)"]
async fn worker_loss_bound() {
    observe(&WORKER_LOSS_BOUND).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about a minute; run with --ignored (see the module documentation)"]
async fn worker_stop() {
    observe(&WORKER_STOP).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about a minute; run with --ignored (see the module documentation)"]
async fn cancel_running() {
    observe(&CANCEL_RUNNING).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about a minute; run with --ignored (see the module documentation)"]
async fn worker_kill() {
    observe(&WORKER_KILL).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about a minute; run with --ignored (see the module documentation)"]
async fn stale_partition() {
    observe(&STALE_PARTITION).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about a minute; run with --ignored (see the module documentation)"]
async fn publish_restart() {
    observe(&PUBLISH_RESTART).await;
}

// ---------------------------------------------------------------------------------------------------------------
// Processes
// ---------------------------------------------------------------------------------------------------------------

/// A child process killed with `SIGKILL` when dropped, so a failed test leaves nothing running.
struct Proc {
    child: Child,
}

impl Proc {
    fn pid(&self) -> u32 {
        self.child.id()
    }

    /// `SIGKILL`, then reap.
    fn kill(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn cmesh() -> Command {
    Command::new(env!("CARGO_BIN_EXE_cmesh"))
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// What the coordinator printed on its first start.
struct Credentials {
    fingerprint: String,
    worker_token: String,
    admin_token: String,
}

struct CoordinatorProc {
    proc: Proc,
    /// The epoch it printed when it started.
    epoch: u64,
}

fn start_coordinator(
    dir: &Path,
    port: u16,
    durable: bool,
    start: usize,
) -> (CoordinatorProc, Option<Credentials>) {
    let log_path = dir.join(format!("coordinator-{start}.log"));
    let log = fs::File::create(&log_path).unwrap();
    let mut cmd = cmesh();
    cmd.arg("coordinator")
        .arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--state-dir")
        .arg(dir.join("coordinator"))
        .stdin(Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    if durable {
        cmd.arg("--durable-fsync");
    }
    let proc = Proc {
        child: cmd.spawn().unwrap(),
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let text = fs::read_to_string(&log_path).unwrap_or_default();
        let field = |name: &str| {
            text.lines()
                .find_map(|l| l.trim_start().strip_prefix(name))
                .map(|v| v.trim().to_string())
        };
        if let (Some(fingerprint), Some(admin)) = (field("fingerprint:"), field("admin token:")) {
            let epoch = text
                .split("epoch ")
                .nth(1)
                .and_then(|r| r.split(|c: char| !c.is_ascii_digit()).next())
                .and_then(|n| n.parse().ok())
                .expect("the coordinator prints its epoch");
            let creds = (start == 1).then(|| Credentials {
                fingerprint,
                worker_token: field("worker token:").expect("first start prints the worker token"),
                admin_token: admin,
            });
            return (CoordinatorProc { proc, epoch }, creds);
        }
        // A restart prints placeholders for the tokens but still prints the fingerprint and an "admin token" line.
        assert!(
            Instant::now() < deadline,
            "the coordinator never started:\n{text}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn start_worker(dir: &Path, name: &str, addr: &str, creds: &Credentials, slots: u32) -> Proc {
    let log = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(format!("worker-{name}.log")))
        .unwrap();
    let child = cmesh()
        .arg("worker")
        .arg("--coordinator")
        .arg(addr)
        .arg("--fingerprint")
        .arg(&creds.fingerprint)
        .arg("--slots")
        .arg(slots.to_string())
        .arg("--name")
        .arg(name)
        .arg("--memory")
        .arg("1024")
        .arg("--gpus")
        .arg("none")
        .arg("--state-dir")
        .arg(dir.join(format!("worker-{name}")))
        .env("CMESH_WORKER_TOKEN", &creds.worker_token)
        .stdin(Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    Proc { child }
}

// ---------------------------------------------------------------------------------------------------------------
// The half-open relay
// ---------------------------------------------------------------------------------------------------------------

/// A TCP relay in front of the coordinator. While partitioned it reads nothing it could forward, forwards nothing it
/// has read, opens no upstream connection and closes no socket, so both ends see a silent but open connection. A heal
/// lets everything held back through, closes included.
struct Relay {
    addr: SocketAddr,
    open: watch::Sender<bool>,
}

async fn until_open(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut rx: watch::Receiver<bool>,
) {
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        until_open(&mut rx).await;
        let n: usize = from.read(&mut buf).await.unwrap_or_default();
        until_open(&mut rx).await;
        if n == 0 {
            let _ = to.shutdown().await;
            return;
        }
        if to.write_all(&buf[..n]).await.is_err() {
            return;
        }
    }
}

impl Relay {
    async fn start(upstream: SocketAddr) -> Relay {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (open, rx) = watch::channel(true);
        tokio::spawn(async move {
            while let Ok((inbound, _)) = listener.accept().await {
                let mut rx = rx.clone();
                tokio::spawn(async move {
                    until_open(&mut rx).await;
                    let Ok(outbound) = TcpStream::connect(upstream).await else {
                        return;
                    };
                    let (ir, iw) = inbound.into_split();
                    let (or, ow) = outbound.into_split();
                    tokio::spawn(pump(ir, ow, rx.clone()));
                    tokio::spawn(pump(or, iw, rx));
                });
            }
        });
        Relay { addr, open }
    }

    fn set(&self, open: bool) {
        self.open.send_replace(open);
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Task processes, seen from outside
// ---------------------------------------------------------------------------------------------------------------

/// One task process, from the `pid-INDEX-ATTEMPT-PID` file it wrote and the process monitor's samples.
#[derive(Clone, Debug)]
struct Run {
    index: i64,
    attempt: u32,
    pid: i32,
    ppid: i32,
    /// When the file appeared (its modification time).
    created: SystemTime,
    first_seen: Option<Instant>,
    last_seen: Option<Instant>,
    /// The first sample that found the process gone.
    gone_at: Option<Instant>,
}

fn alive(pid: i32) -> bool {
    match fs::read_to_string(format!("/proc/{pid}/stat")) {
        // The state follows the parenthesised command name; a zombie has exited.
        Ok(stat) => stat
            .rsplit_once(')')
            .map(|(_, rest)| !rest.trim_start().starts_with('Z'))
            .unwrap_or(false),
        Err(_) if procfs() => false,
        // No procfs (macOS): the process table from `ps`, where a zombie has exited too.
        Err(_) => ps_table()
            .get(&pid)
            .map(|p| !p.state.starts_with('Z'))
            .unwrap_or(false),
    }
}

/// When a process started, as a token that two processes with the same pid do not share: the start time in clock
/// ticks from `/proc/PID/stat`, or `ps`'s start time (to the second) without procfs. A pid that names a process
/// started later than the one first seen with it was reused.
fn started(pid: i32) -> Option<String> {
    if procfs() {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // Fields after the command name start at field 3 (the state); the start time is field 22.
        return stat
            .rsplit_once(')')?
            .1
            .split_whitespace()
            .nth(19)
            .map(str::to_string);
    }
    ps_table().get(&pid).map(|p| p.started.clone())
}

/// A process as `ppid P pgid G state S: COMMAND`, for the notes: from `/proc`, or from `ps` without one.
fn describe(pid: i32) -> Option<String> {
    let (ppid, pgid, state) = if procfs() {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let rest: Vec<String> = stat
            .rsplit_once(')')?
            .1
            .split_whitespace()
            .take(3)
            .map(str::to_string)
            .collect();
        if rest.len() < 3 {
            return None;
        }
        (rest[1].clone(), rest[2].clone(), rest[0].clone())
    } else {
        let p = ps_table().get(&pid)?.clone();
        (p.ppid, p.pgid, p.state)
    };
    Some(format!(
        "ppid {ppid} pgid {pgid} state {state}: {}",
        command_line(pid).unwrap_or_default()
    ))
}

/// A process's command line, its arguments joined by single spaces: from `/proc`, or from `ps` without one.
fn command_line(pid: i32) -> Option<String> {
    if procfs() {
        return fs::read(format!("/proc/{pid}/cmdline")).ok().map(|c| {
            String::from_utf8_lossy(&c)
                .trim_end_matches('\0')
                .replace('\0', " ")
        });
    }
    ps_table().get(&pid).map(|p| p.command.clone())
}

fn procfs() -> bool {
    Path::new("/proc/self/stat").exists()
}

/// Every process's state and command line from one `ps -A` call, kept for at most [`PS_FRESH`] so that the
/// monitor's many `alive` calls per sample cost one `ps` (macOS has no procfs).
fn ps_table() -> PsTable {
    static TABLE: Mutex<Option<(Instant, PsTable)>> = Mutex::new(None);
    let mut cached = TABLE.lock().unwrap();
    if let Some((at, table)) = cached.as_ref() {
        if at.elapsed() < PS_FRESH {
            return table.clone();
        }
    }
    let mut table = BTreeMap::new();
    if let Ok(out) = Command::new("ps")
        .args(["-A", "-ww", "-o", "pid=,ppid=,pgid=,stat=,lstart=,command="])
        .output()
    {
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            let fields: Vec<&str> = line.split_whitespace().collect();
            // pid, ppid, pgid, state, the five words of `lstart` (as in `Mon Dec 21 10:00:00 2026`), then the command.
            if fields.len() < 9 {
                continue;
            }
            if let Ok(pid) = fields[0].parse::<i32>() {
                table.insert(
                    pid,
                    PsEntry {
                        ppid: fields[1].to_string(),
                        pgid: fields[2].to_string(),
                        state: fields[3].to_string(),
                        started: fields[4..9].join(" "),
                        command: fields[9..].join(" "),
                    },
                );
            }
        }
    }
    *cached = Some((Instant::now(), table.clone()));
    table
}

/// One process in the `ps` table.
#[derive(Clone, Debug)]
struct PsEntry {
    ppid: String,
    pgid: String,
    state: String,
    started: String,
    command: String,
}

/// Each process's `ps` state, start time and command line, by pid.
type PsTable = BTreeMap<i32, PsEntry>;

/// How long one `ps` table answers `alive` and `command_line` without procfs.
const PS_FRESH: Duration = Duration::from_millis(20);

/// Our task processes only: their command line names the marker directory.
fn ours(pid: i32, markers: &Path) -> bool {
    command_line(pid)
        .map(|c| c.contains(&*markers.to_string_lossy()))
        .unwrap_or(false)
}

fn read_runs(markers: &Path, runs: &mut BTreeMap<String, Run>) {
    let Ok(entries) = fs::read_dir(markers) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if !name.starts_with("pid-") || runs.contains_key(&name) {
            continue;
        }
        let parts: Vec<&str> = name.split('-').collect();
        let Ok(text) = fs::read_to_string(entry.path()) else {
            continue;
        };
        let ids: Vec<i32> = text
            .split_whitespace()
            .filter_map(|s| s.parse().ok())
            .collect();
        if parts.len() != 4 || ids.len() != 2 {
            continue; // still being written; the next sample reads it
        }
        runs.insert(
            name.clone(),
            Run {
                index: parts[1].parse().unwrap(),
                attempt: parts[2].parse().unwrap(),
                pid: ids[0],
                ppid: ids[1],
                created: entry.metadata().and_then(|m| m.modified()).unwrap(),
                first_seen: None,
                last_seen: None,
                gone_at: None,
            },
        );
    }
}

/// A process a service's exec health check started in the background. The harness's check writes that process's pid
/// to `check-pids`, tests its file and exits; CM13-01 (CHANGELOG, 1.3.0) says nothing it started may outlive it.
#[derive(Clone, Debug)]
struct CheckChild {
    first_seen: Instant,
    last_alive: Option<Instant>,
    /// The start time of the process first seen with this pid ([`started`]); a later process with the pid is not it.
    identity: Option<String>,
    /// Set once the pid named another process (it was reused after the child ended).
    reused: bool,
    /// Set once the child has been sampled (its identity is taken then, or never).
    sampled: bool,
    /// Set when the child was already gone at its first sample: it is never counted alive.
    gone: bool,
    /// The process as [`describe`] saw it at its latest sample past [`CHECK_CHILD_BOUND`] (for the notes).
    late: Option<String>,
}

/// s7's bound: how long after it was first seen a check child may still be alive.
const CHECK_CHILD_BOUND: Duration = Duration::from_secs(2);

impl CheckChild {
    /// Samples the child: alive only while its pid still names the process first seen with it.
    fn sample(&mut self, pid: i32, now: Instant) {
        // The identity is taken at the first sample after the pid was read, or never: a child already gone then was
        // never seen alive, and a later process with its pid (after the pids wrap) is not it.
        let first = !self.sampled;
        self.sampled = true;
        if self.reused || self.gone {
            return;
        }
        let start = if alive(pid) { started(pid) } else { None };
        let Some(start) = start else {
            if first {
                self.gone = true;
            }
            return;
        };
        match &self.identity {
            None if first => self.identity = Some(start),
            None => {
                self.gone = true;
                return;
            }
            Some(first) if *first != start => {
                self.reused = true;
                return;
            }
            Some(_) => {}
        }
        self.last_alive = Some(now);
        if now.saturating_duration_since(self.first_seen) > CHECK_CHILD_BOUND {
            self.late = describe(pid).or(self.late.take());
        }
    }
}

fn read_check_pids(markers: &Path, checks: &mut BTreeMap<i32, CheckChild>, now: Instant) {
    let Ok(text) = fs::read_to_string(markers.join("check-pids")) else {
        return;
    };
    for pid in text.lines().filter_map(|l| l.trim().parse::<i32>().ok()) {
        checks.entry(pid).or_insert(CheckChild {
            first_seen: now,
            last_alive: None,
            identity: None,
            reused: false,
            sampled: false,
            gone: false,
            late: None,
        });
    }
}

/// Samples the task processes, and the health-check children, every [`SAMPLE`] until stopped.
struct Monitor {
    runs: Arc<Mutex<BTreeMap<String, Run>>>,
    checks: Arc<Mutex<BTreeMap<i32, CheckChild>>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Monitor {
    fn start(markers: PathBuf) -> Monitor {
        let runs = Arc::new(Mutex::new(BTreeMap::new()));
        let checks = Arc::new(Mutex::new(BTreeMap::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (r, c, s) = (runs.clone(), checks.clone(), stop.clone());
        let thread = std::thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                {
                    let mut runs = r.lock().unwrap();
                    read_runs(&markers, &mut runs);
                    let now = Instant::now();
                    for run in runs.values_mut() {
                        if alive(run.pid) {
                            run.first_seen.get_or_insert(now);
                            run.last_seen = Some(now);
                        } else {
                            run.gone_at.get_or_insert(now);
                        }
                    }
                }
                {
                    let mut checks = c.lock().unwrap();
                    let now = Instant::now();
                    read_check_pids(&markers, &mut checks, now);
                    for (pid, child) in checks.iter_mut() {
                        child.sample(*pid, now);
                    }
                }
                std::thread::sleep(SAMPLE);
            }
        });
        Monitor {
            runs,
            checks,
            stop,
            thread: Some(thread),
        }
    }

    fn snapshot(&self) -> Vec<Run> {
        self.runs.lock().unwrap().values().cloned().collect()
    }

    fn finish(&mut self) -> Vec<Run> {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        self.snapshot()
    }

    fn check_children(&self) -> BTreeMap<i32, CheckChild> {
        self.checks.lock().unwrap().clone()
    }
}

impl Drop for Monitor {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// `SIGKILL` to the process group of every task process of ours still alive (each task leads its own group).
fn kill_leftovers(markers: &Path) -> usize {
    let mut runs = BTreeMap::new();
    read_runs(markers, &mut runs);
    let mut killed = 0;
    for run in runs.values() {
        if alive(run.pid) && ours(run.pid, markers) {
            // SAFETY: a negative pid names the process group our own task process leads.
            unsafe {
                libc::kill(-run.pid, libc::SIGKILL);
            }
            killed += 1;
        }
    }
    killed
}

/// The task command. It records its pid, its parent (the worker) and its attempt, runs for its share of the
/// scenario's `task_ticks` range, writes the one output the job collects, and prints the same line, so that the
/// recorded result's attempt number is visible in `stdout_tail`.
fn task_command(markers: &Path, ticks: (u64, u64)) -> String {
    let (lo, hi) = ticks;
    let m = markers.display();
    // Task i runs lo + (7 i mod (hi - lo + 1)) ticks: spread over the range, the same in every run.
    format!(
        "echo $$ $PPID > {m}/pid-{{i}}-$CMESH_ATTEMPT-$$; \
         T=$(( ({lo} + ({{i}} * 7) % {span}) * 250 )); \
         sleep $((T / 1000)).$(printf %03d $((T % 1000))); \
         echo {{i}} $CMESH_ATTEMPT > out.txt; echo {{i}} $CMESH_ATTEMPT",
        span = hi - lo + 1
    )
}

// ---------------------------------------------------------------------------------------------------------------
// The client side: `cmesh ... --json`, schema `computemesh.cli/v1` (docs/json-output.md), nothing else
// ---------------------------------------------------------------------------------------------------------------

/// The admin client's address and credentials, passed to every `cmesh` command through its documented variables.
#[derive(Clone)]
struct Cli {
    addr: String,
    fingerprint: String,
    admin_token: String,
}

/// One `cmesh ... --json` call: its exit code and its document. A document whose schema is not exactly
/// `computemesh.cli/v1` is refused, and so is anything on stdout that is not one JSON document.
struct Reply {
    code: i32,
    doc: Value,
}

impl Cli {
    async fn call(&self, args: &[String]) -> anyhow::Result<Reply> {
        // `--json` goes right after the subcommand (`service run`, `service list` and `service stop` are two words):
        // after `--` it would be part of the task's command.
        let words = if args[0] == "service" { 2 } else { 1 };
        let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_cmesh"))
            .args(&args[..words])
            .arg("--json")
            .args(&args[words..])
            .env("CMESH_COORDINATOR", &self.addr)
            .env("CMESH_FINGERPRINT", &self.fingerprint)
            .env("CMESH_ADMIN_TOKEN", &self.admin_token)
            .stdin(Stdio::null())
            .output()
            .await?;
        let code = out.status.code().unwrap_or(-1);
        let text = String::from_utf8_lossy(&out.stdout);
        let doc: Value = serde_json::from_str(text.trim()).map_err(|e| {
            anyhow::anyhow!(
                "cmesh {args:?} printed no JSON document (exit {code}): {e}; stderr: {}",
                String::from_utf8_lossy(&out.stderr)
            )
        })?;
        let schema = doc.get("schema").and_then(Value::as_str).unwrap_or("");
        assert_eq!(
            schema, CLI_SCHEMA,
            "cmesh {args:?}: refused a document whose schema is not {CLI_SCHEMA}: {doc}"
        );
        if doc["kind"] == "error" {
            anyhow::bail!("cmesh {args:?} (exit {code}): {}", doc["error"]);
        }
        Ok(Reply { code, doc })
    }

    async fn workers(&self) -> anyhow::Result<Vec<(u64, String)>> {
        let r = self.call(&["status".into()]).await?;
        Ok(r.doc["workers"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|w| {
                (
                    w["id"].as_u64().unwrap_or(0),
                    w["name"].as_str().unwrap_or("").to_string(),
                )
            })
            .collect())
    }

    async fn submit(&self, s: &Scenario, markers: &Path) -> anyhow::Result<(u64, i64)> {
        let args: Vec<String> = vec![
            "submit".into(),
            "--range".into(),
            format!("1:{}", s.tasks),
            "--name".into(),
            s.file.trim_end_matches(".json").into(),
            "--attempts".into(),
            "3".into(),
            "--collect".into(),
            "out.txt".into(),
            "--".into(),
            task_command(markers, s.task_ticks),
        ];
        let r = self.call(&args).await?;
        assert_eq!(r.doc["kind"], "submitted", "{}", r.doc);
        Ok((
            r.doc["job_id"].as_u64().expect("job_id"),
            r.doc["tasks"].as_i64().expect("tasks"),
        ))
    }

    async fn cancel(&self, id: u64) -> anyhow::Result<Reply> {
        let r = self.call(&["cancel".into(), id.to_string()]).await?;
        assert_eq!(r.doc["kind"], "cancelled", "{}", r.doc);
        Ok(r)
    }

    /// `cmesh job ID --json --output`: the job and every task, with each task's output tail.
    async fn job(&self, id: u64) -> anyhow::Result<(JobDoc, Vec<TaskDoc>)> {
        let r = self
            .call(&["job".into(), id.to_string(), "--output".into()])
            .await?;
        assert_eq!(r.doc["kind"], "job", "{}", r.doc);
        assert_eq!(
            r.doc["tasks_truncated"], false,
            "the task list was truncated"
        );
        let job = JobDoc::of(&r.doc["job"]);
        let tasks = r.doc["tasks"]
            .as_array()
            .into_iter()
            .flatten()
            .map(TaskDoc::of)
            .collect();
        Ok((job, tasks))
    }

    /// `cmesh wait ID --json`: its exit code (0 succeeded, 2 failed or cancelled, 1 error) and the job's state.
    async fn wait(&self, id: u64) -> anyhow::Result<(i32, String)> {
        let r = self.call(&["wait".into(), id.to_string()]).await?;
        Ok((
            r.code,
            r.doc["job"]["state"].as_str().unwrap_or("").to_string(),
        ))
    }

    /// `cmesh service run --json …`: the service's job id.
    async fn service_run(&self, s: &Scenario, v: &Svc, markers: &Path) -> anyhow::Result<u64> {
        let mut args: Vec<String> = vec![
            "service".into(),
            "run".into(),
            "--name".into(),
            s.file.trim_end_matches(".json").into(),
            "--replicas".into(),
            v.replicas.to_string(),
            "--port".into(),
            "--max-backoff".into(),
            v.max_backoff.to_string(),
        ];
        if let Some(h) = v.health {
            args.extend([
                "--health".into(),
                health_check(markers),
                "--health-interval".into(),
                h.interval.to_string(),
                "--health-threshold".into(),
                h.threshold.to_string(),
                "--start-period".into(),
                h.start_period.to_string(),
            ]);
        }
        args.push("--".into());
        args.push(replica_command(markers, v.exit_after_ms));
        let r = self.call(&args).await?;
        assert_eq!(r.doc["kind"], "submitted", "{}", r.doc);
        assert_eq!(
            r.doc["tasks"].as_u64(),
            Some(v.replicas as u64),
            "{}",
            r.doc
        );
        Ok(r.doc["job_id"].as_u64().expect("job_id"))
    }

    /// `cmesh service stop ID --json`.
    async fn service_stop(&self, id: u64) -> anyhow::Result<Reply> {
        let r = self
            .call(&["service".into(), "stop".into(), id.to_string()])
            .await?;
        assert_eq!(r.doc["kind"], "cancelled", "{}", r.doc);
        Ok(r)
    }

    /// `cmesh service list --json`: each running service's `ready` count and endpoints.
    async fn services(&self) -> anyhow::Result<Vec<(u64, u64, BTreeSet<String>)>> {
        let r = self.call(&["service".into(), "list".into()]).await?;
        assert_eq!(r.doc["kind"], "services", "{}", r.doc);
        Ok(r.doc["services"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|v| {
                (
                    v["id"].as_u64().unwrap_or(0),
                    v["ready"].as_u64().unwrap_or(0),
                    strings(&v["endpoints"]),
                )
            })
            .collect())
    }

    /// `cmesh job ID --json` of a service: the job's restarts and endpoints, and each replica's slot, index, status,
    /// health state and endpoint.
    async fn service_view(&self, id: u64) -> anyhow::Result<ServiceView> {
        let r = self.call(&["job".into(), id.to_string()]).await?;
        assert_eq!(r.doc["kind"], "job", "{}", r.doc);
        assert_eq!(r.doc["job"]["service"], true, "{}", r.doc);
        Ok(ServiceView {
            finished: r.doc["job"]["finished"].as_bool().expect("job.finished"),
            restarts: r.doc["job"]["restarts"].as_u64().expect("job.restarts"),
            endpoints: strings(&r.doc["job"]["endpoints"]),
            replicas: r.doc["tasks"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|t| ReplicaDoc {
                    slot: t["slot"].as_u64().expect("task.slot") as usize,
                    index: t["index"].as_i64().expect("task.index"),
                    status: t["status"].as_str().unwrap_or("").to_string(),
                    replica: t["replica"].as_str().map(str::to_string),
                    endpoint: t["endpoint"].as_str().map(str::to_string),
                })
                .collect(),
        })
    }

    /// `cmesh fetch ID --out DIR` (no `--json` in 1.3): the exit status and the files written.
    async fn fetch(&self, id: u64, out: &Path) -> anyhow::Result<usize> {
        let o = tokio::process::Command::new(env!("CARGO_BIN_EXE_cmesh"))
            .arg("fetch")
            .arg(id.to_string())
            .arg("--out")
            .arg(out)
            .env("CMESH_COORDINATOR", &self.addr)
            .env("CMESH_FINGERPRINT", &self.fingerprint)
            .env("CMESH_ADMIN_TOKEN", &self.admin_token)
            .stdin(Stdio::null())
            .output()
            .await?;
        anyhow::ensure!(
            o.status.success(),
            "cmesh fetch exited {:?}: {}",
            o.status.code(),
            String::from_utf8_lossy(&o.stderr)
        );
        Ok(count_files(out))
    }
}

fn count_files(dir: &Path) -> usize {
    fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| {
            let p = e.path();
            if p.is_dir() {
                count_files(&p)
            } else {
                1
            }
        })
        .sum()
}

/// The fields of a `Job` object the harness reads.
#[derive(Clone, Debug)]
struct JobDoc {
    id: u64,
    state: String,
    finished: bool,
    durable: bool,
    total: i64,
}

impl JobDoc {
    fn of(v: &Value) -> JobDoc {
        JobDoc {
            id: v["id"].as_u64().expect("job.id"),
            state: v["state"].as_str().unwrap_or("").to_string(),
            finished: v["finished"].as_bool().expect("job.finished"),
            durable: v["durable"].as_bool().expect("job.durable"),
            total: v["total"].as_i64().expect("job.total"),
        }
    }
}

/// The fields of a `Task` object the harness reads.
#[derive(Clone, Debug)]
struct TaskDoc {
    slot: i64,
    index: i64,
    status: String,
    attempts: u64,
    exit_code: Option<i64>,
    /// The attempt number the recorded result ran under, from the `{i} $CMESH_ATTEMPT` line the task printed.
    recorded_attempt: Option<u32>,
}

impl TaskDoc {
    fn of(v: &Value) -> TaskDoc {
        let index = v["index"].as_i64().expect("task.index");
        let recorded_attempt = v["stdout_tail"].as_str().and_then(|t| {
            t.lines().rev().find_map(|l| {
                let mut f = l.split_whitespace();
                (f.next()? == index.to_string()).then_some(())?;
                f.next()?.parse().ok()
            })
        });
        TaskDoc {
            slot: v["slot"].as_i64().expect("task.slot"),
            index,
            status: v["status"].as_str().expect("task.status").to_string(),
            attempts: v["attempts"].as_u64().expect("task.attempts"),
            exit_code: v["exit_code"].as_i64(),
            recorded_attempt,
        }
    }

    fn finished(&self) -> bool {
        self.status == "succeeded" || self.status == "failed"
    }
}

fn letter(status: &str) -> char {
    match status {
        "pending" => 'P',
        "running" => 'R',
        "succeeded" => 'S',
        "failed" => 'F',
        "cancelled" => 'C',
        // docs/json-output.md: an unknown value means "not finished".
        _ => '?',
    }
}

/// Chronos's outcome string: `JOB:LETTERS`, the letters in slot order.
fn outcome(id: u64, tasks: &[TaskDoc]) -> String {
    let mut sorted: Vec<&TaskDoc> = tasks.iter().collect();
    sorted.sort_by_key(|t| t.slot);
    format!(
        "{id}:{}",
        sorted.iter().map(|t| letter(&t.status)).collect::<String>()
    )
}

// ---------------------------------------------------------------------------------------------------------------
// One run
// ---------------------------------------------------------------------------------------------------------------

struct Facts {
    outcome: Option<String>,
    properties: BTreeMap<&'static str, &'static str>,
    measurements: BTreeMap<&'static str, u64>,
    /// `chronos-observation/2`: each job's `cmesh wait --json` exit code, null when the job had not finished.
    exit_codes: BTreeMap<u64, Option<i32>>,
    /// `chronos-observation/2`: properties the model does not check, each with the documentation it is held to.
    harness_only: BTreeMap<&'static str, (&'static str, &'static str)>,
    volatile: Value,
}

fn verdict(ok: bool) -> &'static str {
    if ok {
        "pass"
    } else {
        "fail"
    }
}

fn ms(d: Duration) -> u64 {
    d.as_millis() as u64
}

async fn run_once(s: &Scenario, run: usize) -> Facts {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let markers = dir.join("markers");
    fs::create_dir_all(&markers).unwrap();
    let port = free_port();
    let coord_addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let (first, creds) = start_coordinator(&dir, port, s.durable_fsync, 1);
    let creds = creds.unwrap();
    let mut epochs = vec![first.epoch];
    let mut coordinator = Some(first);
    let relay = Relay::start(coord_addr).await;
    let worker_addr = |name: &str| {
        if s.relayed.contains(&name) {
            relay.addr.to_string()
        } else {
            coord_addr.to_string()
        }
    };
    let mut workers: BTreeMap<&str, Proc> = BTreeMap::new();
    // Workers join one at a time, in the scenario's order. The coordinator numbers workers as they join and breaks
    // placement ties by the lowest number, so the join order decides which worker gets the extra task; the model's
    // workers join as n2, n3, n4, … and the harness reproduces that instead of leaving it to a race.
    let client = Cli {
        addr: coord_addr.to_string(),
        fingerprint: creds.fingerprint.clone(),
        admin_token: creds.admin_token.clone(),
    };
    for (joined, &w) in s.workers.iter().enumerate() {
        workers.insert(w, start_worker(&dir, w, &worker_addr(w), &creds, s.slots));
        let deadline = Instant::now() + Duration::from_secs(30);
        while client.workers().await.map(|v| v.len()).unwrap_or(0) <= joined {
            assert!(Instant::now() < deadline, "worker {w} never connected");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let mut joined: Vec<(u64, String)> = client.workers().await.unwrap();
    joined.sort();
    let join_order: Vec<String> = joined.into_iter().map(|(_, n)| n).collect();
    assert_eq!(
        join_order,
        s.workers.iter().map(|w| w.to_string()).collect::<Vec<_>>(),
        "workers joined out of order"
    );

    // Tick 0 is the moment every worker is connected, as in the model.
    let t0 = Instant::now();
    let mut monitor = Monitor::start(markers.clone());
    let at = |tick: u64| t0 + TICK * tick as u32;
    let mut injected_at: Vec<Value> = Vec::new();

    tokio::time::sleep_until(at(s.submit_at).into()).await;
    let (id, n) = client.submit(s, &markers).await.unwrap();
    assert_eq!(n, s.tasks);
    let submitted = Instant::now();

    let mut cancel_acked: Option<SystemTime> = None;
    let mut cancel_exit: Option<i32> = None;
    let mut killed_worker_pids: BTreeSet<i32> = BTreeSet::new();
    let mut orphans_seen: BTreeSet<i32> = BTreeSet::new();
    let mut before_crash: Option<(JobDoc, Vec<TaskDoc>)> = None;
    let mut restarts = 0u64;
    for &(tick, fault) in s.faults {
        tokio::time::sleep_until(at(tick).into()).await;
        let late = ms(Instant::now() - at(tick));
        // How many task processes were alive just before the fault: it settles races such as a cancel's abort
        // against a worker kill one tick later.
        let live_before = monitor.snapshot().iter().filter(|r| alive(r.pid)).count();
        match fault {
            Fault::Cancel => {
                let reply = client.cancel(id).await.unwrap();
                cancel_acked = Some(SystemTime::now());
                cancel_exit = Some(reply.code);
            }
            Fault::KillWorker(name) => {
                let p = workers.remove(name).unwrap();
                killed_worker_pids.insert(p.pid() as i32);
                p.kill();
                // What outlives the worker: its task processes still alive half a second after the kill.
                tokio::time::sleep(Duration::from_millis(500)).await;
                for r in monitor.snapshot() {
                    if killed_worker_pids.contains(&r.ppid) && alive(r.pid) {
                        orphans_seen.insert(r.pid);
                    }
                }
            }
            Fault::StopWorker(name) | Fault::ContinueWorker(name) => {
                let signal = if matches!(fault, Fault::StopWorker(_)) {
                    libc::SIGSTOP
                } else {
                    libc::SIGCONT
                };
                // SAFETY: the pid is our own live child, and SIGSTOP/SIGCONT only pause and resume it.
                unsafe {
                    libc::kill(workers[name].pid() as i32, signal);
                }
            }
            Fault::RestartWorker(name) => {
                workers.insert(
                    name,
                    start_worker(&dir, name, &worker_addr(name), &creds, s.slots),
                );
            }
            Fault::KillCoordinator => {
                before_crash = client.job(id).await.ok();
                if let Some(c) = coordinator.take() {
                    c.proc.kill();
                }
            }
            Fault::RestartCoordinator => {
                let (c, _) = start_coordinator(&dir, port, s.durable_fsync, 2);
                epochs.push(c.epoch);
                coordinator = Some(c);
                restarts += 1;
                let deadline = Instant::now() + Duration::from_secs(30);
                while client.workers().await.is_err() {
                    assert!(
                        Instant::now() < deadline,
                        "the restarted coordinator never answered"
                    );
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
            Fault::Partition => relay.set(false),
            Fault::Heal => relay.set(true),
            Fault::KillReplica(_) | Fault::HealthFail(_) | Fault::HealthPass(_) => {
                unreachable!("a service fault in a batch scenario")
            }
        }
        injected_at.push(json!({
            "tick": tick, "fault": format!("{fault:?}"), "late_ms": late,
            "live_task_processes_before": live_before,
        }));
    }

    // The end: the job finished, the last fault at least 5 s behind, and no task process of ours left alive
    // (an orphan or a stale task still running would change the counts), or the horizon.
    let last_fault = s.faults.iter().map(|f| f.0).max().unwrap_or(0);
    let settle = at(last_fault) + Duration::from_secs(5);
    let horizon = at(s.horizon);
    let (view, final_tasks) = loop {
        let now = Instant::now();
        let seen = client.job(id).await;
        if let Ok((view, ts)) = &seen {
            let busy = monitor.snapshot().iter().any(|r| alive(r.pid));
            if view.finished && now >= settle && !busy {
                break (view.clone(), ts.clone());
            }
        }
        if now >= horizon {
            let (view, ts) = seen.expect("the coordinator answers at the horizon");
            break (view, ts);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let ended = Instant::now();
    let runs = monitor.finish();

    // `cmesh wait ID --json`, once the job has finished: the documented exit code (0 succeeded, 2 failed or
    // cancelled). It returns only once the outcome is durable.
    let waited = if view.finished {
        tokio::time::timeout(Duration::from_secs(60), client.wait(id))
            .await
            .map_err(anyhow::Error::from)
            .and_then(|r| r)
            .map_err(|e| format!("{e:#}"))
    } else {
        Err("the job had not finished at the horizon".into())
    };
    // The outputs, downloaded by `cmesh fetch`.
    let fetched = dir.join("fetched");
    let fetch = client.fetch(id, &fetched).await;

    let mut properties = BTreeMap::new();
    let mut notes: Vec<String> = Vec::new();

    // i3 (proxy): each finished task's recorded result carries the highest attempt number any of its processes ran
    // under, so no result of an earlier, fenced-off assignment replaced a later one. (`TaskView::attempts` counts
    // completed attempts only; an assignment's number also counts losses, so the processes are the reference.)
    // Only tasks with a recorded result: a task failed by the loss bound never exited (`exit_code` null), so it has
    // no result for a stale one to replace, and it does not exercise i3.
    let finished: Vec<&TaskDoc> = final_tasks
        .iter()
        .filter(|t| t.finished() && t.exit_code.is_some())
        .collect();
    if !finished.is_empty() {
        let ok = finished.iter().all(|t| {
            let latest = runs
                .iter()
                .filter(|r| r.index == t.index)
                .map(|r| r.attempt)
                .max();
            t.recorded_attempt == latest
        });
        properties.insert("i3-fenced-results", verdict(ok));
        notes.push(
            "i3 is a proxy: every finished task's recorded result (the attempt number it printed, read from \
             stdout_tail) carries the highest attempt number its processes ran under; two assignments with one \
             number (seen after a coordinator restart) cannot be told apart"
                .into(),
        );
    }
    // i4: computemesh.cli/v1 leaves leases out (docs/json-output.md), so the harness records nothing for it and
    // Chronos reads it as not_observable.
    notes.push("i4 is not observable: computemesh.cli/v1 does not expose leases".into());
    // i6 (partial): attempts within the job's max_attempts; losses are not visible.
    properties.insert(
        "i6-bounded-counters",
        verdict(final_tasks.iter().all(|t| t.attempts <= 3)),
    );
    notes.push("i6 is partial: attempts are visible, loss counts are not".into());
    // i7: no task process started after the cancel was acknowledged.
    match cancel_acked {
        Some(acked) => {
            let after = runs.iter().filter(|r| r.created > acked).count();
            properties.insert("i7-no-requeue-after-cancel", verdict(after == 0));
        }
        None => {
            properties.insert("i7-no-requeue-after-cancel", "not_exercised");
        }
    }
    // h2: each succeeded task's fetched output names its index and its recorded attempt, one per task.
    let succeeded: Vec<&TaskDoc> = final_tasks
        .iter()
        .filter(|t| t.status == "succeeded")
        .collect();
    let mut fetch_note = String::new();
    if succeeded.is_empty() {
        properties.insert("h2-published-matches-record", "not_exercised");
    } else {
        let ok = match &fetch {
            Ok(files) => {
                fetch_note = format!("fetch wrote {files} files");
                succeeded.iter().all(|t| {
                    let got = fs::read_to_string(fetched.join(t.index.to_string()).join("out.txt"));
                    let want = format!("{} {}", t.index, t.recorded_attempt.unwrap_or(0));
                    got.map(|g| g.trim() == want).unwrap_or(false)
                })
            }
            Err(e) => {
                fetch_note = format!("fetch failed: {e:#}");
                false
            }
        };
        properties.insert("h2-published-matches-record", verdict(ok));
    }
    // h3: after a coordinator restart the acknowledged job is still there, whole, and the epoch moved on.
    if restarts > 0 {
        let job_kept = view.id == id && view.total == s.tasks;
        let epochs_rise = epochs.windows(2).all(|w| w[1] > w[0]);
        let durable_kept = match &before_crash {
            Some((v, ts)) if v.durable => ts.iter().all(|t| {
                final_tasks
                    .iter()
                    .any(|f| f.slot == t.slot && f.status == t.status)
            }),
            _ => true,
        };
        properties.insert(
            "h3-acknowledged-survives-restart",
            verdict(job_kept && epochs_rise && durable_kept),
        );
    } else {
        properties.insert("h3-acknowledged-survives-restart", "not_exercised");
    }
    // h4: no task process outlived its worker.
    if killed_worker_pids.is_empty() {
        properties.insert("h4-no-orphans", "not_exercised");
    } else {
        properties.insert("h4-no-orphans", verdict(orphans_seen.is_empty()));
    }

    // Counts.
    let runs_started = runs.len() as u64;
    let task_indices: BTreeSet<i64> = runs.iter().map(|r| r.index).collect();
    let tasks_run = task_indices.len() as u64;
    let mut overlapping = 0u64;
    for i in &task_indices {
        let spans: Vec<(Instant, Instant)> = runs
            .iter()
            .filter(|r| r.index == *i)
            .filter_map(|r| Some((r.first_seen?, r.last_seen?)))
            .collect();
        let overlaps = spans
            .iter()
            .enumerate()
            .any(|(a, x)| spans.iter().skip(a + 1).any(|y| x.0 < y.1 && y.0 < x.1));
        if overlaps {
            overlapping += 1;
        }
    }
    let mut measurements = BTreeMap::new();
    measurements.insert("runs_started", runs_started);
    measurements.insert("tasks_run", tasks_run);
    measurements.insert("reruns", runs_started - tasks_run);
    measurements.insert("overlapping_tasks", overlapping);
    measurements.insert("orphaned_runs", orphans_seen.len() as u64);
    measurements.insert("restarts", restarts);

    let leftovers = kill_leftovers(&markers);
    let host = Command::new("uname")
        .arg("-srm")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    let volatile = json!({
        "host": host,
        "join_order": join_order,
        "run": run,
        "job": id,
        "epochs": epochs,
        "submitted_ms_after_tick0": ms(submitted - t0),
        "ended_ms_after_tick0": ms(ended - t0),
        "faults": injected_at,
        "finished": view.finished,
        "durable": view.durable,
        "task_runs": runs.iter().map(|r| json!({
            "index": r.index, "attempt": r.attempt,
            "seen_ms": r.first_seen.zip(r.last_seen).map(|(a, b)| [ms(a - t0), ms(b - t0)]),
        })).collect::<Vec<_>>(),
        "fetch": fetch_note,
        "job_state": view.state,
        "cancel_exit_code": cancel_exit,
        "wait": match &waited {
            Ok((code, state)) => json!({"exit_code": code, "state": state}),
            Err(e) => json!({"error": e}),
        },
        "tasks": final_tasks.iter().map(|t| json!({
            "index": t.index, "status": t.status, "attempts": t.attempts,
            "exit_code": t.exit_code, "recorded_attempt": t.recorded_attempt,
        })).collect::<Vec<_>>(),
        "leftover_task_processes_killed": leftovers,
        "notes": notes,
    });

    for (_, w) in workers {
        w.kill();
    }
    if let Some(c) = coordinator {
        c.proc.kill();
    }
    if std::env::var_os("CHRONOS_KEEP_LOGS").is_some() {
        let keep = output_dir().join(format!("logs-{}-{run}", s.file.trim_end_matches(".json")));
        let _ = fs::create_dir_all(&keep);
        for e in fs::read_dir(&dir).unwrap().flatten() {
            if e.file_name().to_string_lossy().ends_with(".log") {
                let _ = fs::copy(e.path(), keep.join(e.file_name()));
            }
        }
    }

    let exit_code = waited.as_ref().ok().map(|(code, _)| *code);
    Facts {
        outcome: Some(outcome(id, &final_tasks)),
        properties,
        measurements,
        exit_codes: BTreeMap::from([(id, exit_code)]),
        harness_only: BTreeMap::new(),
        volatile,
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Services (ADR-0053 §4.4, milestone E5)
// ---------------------------------------------------------------------------------------------------------------

fn strings(v: &Value) -> BTreeSet<String> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|e| e.as_str().map(str::to_string))
        .collect()
}

/// One replica in `cmesh job ID --json`.
struct ReplicaDoc {
    slot: usize,
    index: i64,
    status: String,
    replica: Option<String>,
    endpoint: Option<String>,
}

/// A service's `cmesh job ID --json`.
struct ServiceView {
    finished: bool,
    restarts: u64,
    endpoints: BTreeSet<String>,
    replicas: Vec<ReplicaDoc>,
}

/// The replica command. It records `pid-INDEX-ATTEMPT-PID` (each run of a replica has its own `CMESH_ATTEMPT`), then
/// sleeps until it is stopped, or exits with code 1 after `exit_after_ms`. The shell stays the replica's process, so
/// its command line names the marker directory and a leftover can be recognised.
fn replica_command(markers: &Path, exit_after_ms: Option<u64>) -> String {
    let m = markers.display();
    let record = format!("echo $$ $PPID > {m}/pid-$CMESH_TASK_INDEX-$CMESH_ATTEMPT-$$");
    match exit_after_ms {
        None => format!("{record}; sleep 100000; :"),
        Some(ms) => format!("{record}; sleep {}.{:03}; exit 1", ms / 1000, ms % 1000),
    }
}

/// The exec health check. It starts a background child that records its pid and sleeps (the probe of CM13-01, s7), and
/// it passes unless the file `fail-INDEX` exists (the model's scheduled probe outcomes). It waits (up to 2 s) until the
/// child has recorded its pid, so that the child exists when the check exits.
fn health_check(markers: &Path) -> String {
    let m = markers.display();
    format!(
        "exec:sh -c 'echo $$ >> {m}/check-pids; exec sleep 300' & \
         n=0; while [ $n -lt 40 ] && ! grep -qx $! {m}/check-pids 2>/dev/null; do sleep 0.05; n=$((n+1)); done; \
         test ! -e {m}/fail-$CMESH_TASK_INDEX"
    )
}

/// `scheduler::restart_backoff` as `docs/services.md` describes it: 1 s after a stable run or a first quick exit, then
/// doubling, up to `--max-backoff`.
fn backoff(streak: u32, max_secs: u64) -> Duration {
    let secs = 1u64 << streak.min(20);
    Duration::from_secs(secs.min(max_secs.max(1)))
}

/// `scheduler::STABLE_RUN`: a run this long resets the streak.
const STABLE_RUN: Duration = Duration::from_secs(60);
/// The coordinator applies restart waits about every quarter of its 15 s heartbeat timeout (docs/services.md).
const RESTART_SWEEP: Duration = Duration::from_millis(3750);

/// Is `t` inside any of these windows?
fn within(windows: &[(Instant, Instant)], t: Instant) -> bool {
    windows.iter().any(|(a, b)| *a <= t && t <= *b)
}

/// Does `[from, to]` meet any of these windows?
fn meets(windows: &[(Instant, Instant)], from: Instant, to: Instant) -> bool {
    windows.iter().any(|(a, b)| *a <= to && from <= *b)
}

fn kill_check_children(children: &BTreeMap<i32, CheckChild>) -> usize {
    let mut killed = 0;
    for pid in children.keys() {
        let ours = command_line(*pid).as_deref() == Some("sleep 300");
        if alive(*pid) && ours {
            // SAFETY: the pid is a `sleep 300` our own health check started.
            unsafe {
                libc::kill(*pid, libc::SIGKILL);
            }
            killed += 1;
        }
    }
    killed
}

async fn run_service_once(s: &Scenario, run: usize) -> Facts {
    let v = s.service.expect("a service scenario");
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let markers = dir.join("markers");
    fs::create_dir_all(&markers).unwrap();
    let port = free_port();
    let coord_addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();

    let (first, creds) = start_coordinator(&dir, port, s.durable_fsync, 1);
    let creds = creds.unwrap();
    let mut epochs = vec![first.epoch];
    let mut coordinator = Some(first);
    let relay = Relay::start(coord_addr).await;
    let worker_addr = |name: &str| {
        if s.relayed.contains(&name) {
            relay.addr.to_string()
        } else {
            coord_addr.to_string()
        }
    };
    let client = Cli {
        addr: coord_addr.to_string(),
        fingerprint: creds.fingerprint.clone(),
        admin_token: creds.admin_token.clone(),
    };
    let mut workers: BTreeMap<&str, Proc> = BTreeMap::new();
    for (joined, &w) in s.workers.iter().enumerate() {
        workers.insert(w, start_worker(&dir, w, &worker_addr(w), &creds, s.slots));
        let deadline = Instant::now() + Duration::from_secs(30);
        while client.workers().await.map(|v| v.len()).unwrap_or(0) <= joined {
            assert!(Instant::now() < deadline, "worker {w} never connected");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let mut joined: Vec<(u64, String)> = client.workers().await.unwrap();
    joined.sort();
    let join_order: Vec<String> = joined.into_iter().map(|(_, n)| n).collect();
    assert_eq!(
        join_order,
        s.workers.iter().map(|w| w.to_string()).collect::<Vec<_>>(),
        "workers joined out of order"
    );

    let t0 = Instant::now();
    let mut monitor = Monitor::start(markers.clone());
    let at = |tick: u64| t0 + TICK * tick as u32;
    let horizon = at(s.horizon);
    tokio::time::sleep_until(at(s.submit_at).into()).await;
    let id = client.service_run(s, &v, &markers).await.unwrap();
    let submitted = Instant::now();

    // What the faults did.
    let mut injected_at: Vec<Value> = Vec::new();
    let mut stop_acked: Option<(Instant, SystemTime)> = None;
    // When the harness asked for the stop (it then waits for the acknowledgement).
    let mut stop_requested: Option<Instant> = None;
    let mut stop_exit: Option<i32> = None;
    let mut killed_worker_pids: BTreeSet<i32> = BTreeSet::new();
    let mut orphans_seen: BTreeSet<i32> = BTreeSet::new();
    let mut killed_replicas: Vec<(i32, Instant)> = Vec::new();
    let mut fail_since: BTreeMap<usize, Instant> = BTreeMap::new();
    let mut fail_windows: Vec<(usize, Instant, Instant)> = Vec::new();
    // Times in which a replica can end, or be placed again, for a reason other than its own exit: a worker or the
    // coordinator killed and restarted, a partition. A run that ends in one is a loss, not an exit.
    let mut loss_windows: Vec<(Instant, Instant)> = Vec::new();
    let mut loss_open: Option<Instant> = None;
    let mut coordinator_restarts = 0u64;
    let mut job_kept_after_restart = true;

    // What the samples showed.
    let mut samples = 0u64;
    let mut poll_failures = 0u64;
    let mut s1_bad: Vec<String> = Vec::new();
    let mut s3_bad: Vec<String> = Vec::new();
    let mut s6_bad: Vec<String> = Vec::new();
    let mut pending_since: BTreeMap<usize, Instant> = BTreeMap::new();
    let mut longest_pending = Duration::ZERO;
    let mut unhealthy_seen: Vec<(usize, Instant)> = Vec::new();
    let mut slot_index: BTreeMap<usize, i64> = BTreeMap::new();
    let mut last_view: Option<ServiceView> = None;
    let mut polls = 0u64;

    let mut faults = s.faults.iter().peekable();
    let mut next_poll = Instant::now();
    loop {
        if let Some(&&(tick, fault)) = faults.peek() {
            if at(tick) <= next_poll {
                tokio::time::sleep_until(at(tick).into()).await;
                faults.next();
                let late = ms(Instant::now() - at(tick));
                let live_before = monitor.snapshot().iter().filter(|r| alive(r.pid)).count();
                let now = Instant::now();
                match fault {
                    Fault::Cancel => {
                        stop_requested = Some(Instant::now());
                        let reply = client.service_stop(id).await.unwrap();
                        stop_acked = Some((Instant::now(), SystemTime::now()));
                        stop_exit = Some(reply.code);
                    }
                    Fault::KillReplica(slot) => {
                        let index = slot_index.get(&slot).copied().unwrap_or(slot as i64);
                        let target = monitor
                            .snapshot()
                            .into_iter()
                            .filter(|r| r.index == index && alive(r.pid))
                            .max_by_key(|r| (r.created, r.attempt))
                            .expect("the replica has a running process");
                        // SAFETY: a negative pid names the process group our own replica process leads.
                        unsafe {
                            libc::kill(-target.pid, libc::SIGKILL);
                        }
                        killed_replicas.push((target.pid, now));
                    }
                    Fault::HealthFail(slot) => {
                        let index = slot_index.get(&slot).copied().unwrap_or(slot as i64);
                        fs::write(markers.join(format!("fail-{index}")), b"").unwrap();
                        fail_since.insert(slot, now);
                    }
                    Fault::HealthPass(slot) => {
                        let index = slot_index.get(&slot).copied().unwrap_or(slot as i64);
                        let _ = fs::remove_file(markers.join(format!("fail-{index}")));
                        if let Some(from) = fail_since.remove(&slot) {
                            fail_windows.push((slot, from, now));
                        }
                    }
                    Fault::KillWorker(name) => {
                        let p = workers.remove(name).unwrap();
                        killed_worker_pids.insert(p.pid() as i32);
                        p.kill();
                        loss_open.get_or_insert(now);
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        for r in monitor.snapshot() {
                            if killed_worker_pids.contains(&r.ppid) && alive(r.pid) {
                                orphans_seen.insert(r.pid);
                            }
                        }
                    }
                    Fault::RestartWorker(name) => {
                        workers.insert(
                            name,
                            start_worker(&dir, name, &worker_addr(name), &creds, s.slots),
                        );
                        // The lost replica was placed again long before; the window ends once the worker is back.
                        if let Some(from) = loss_open.take() {
                            loss_windows.push((from, now + Duration::from_secs(5)));
                        }
                    }
                    Fault::KillCoordinator => {
                        if let Some(c) = coordinator.take() {
                            c.proc.kill();
                        }
                        loss_open.get_or_insert(now);
                    }
                    Fault::RestartCoordinator => {
                        let (c, _) = start_coordinator(&dir, port, s.durable_fsync, 2);
                        epochs.push(c.epoch);
                        coordinator = Some(c);
                        coordinator_restarts += 1;
                        let deadline = Instant::now() + Duration::from_secs(30);
                        while client.workers().await.is_err() {
                            assert!(
                                Instant::now() < deadline,
                                "the restarted coordinator never answered"
                            );
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        job_kept_after_restart = matches!(
                            client.service_view(id).await,
                            Ok(view) if view.replicas.len() == v.replicas as usize
                        );
                        // Workers reconnect and the replicas are placed again within the next half minute.
                        if let Some(from) = loss_open.take() {
                            loss_windows.push((from, Instant::now() + Duration::from_secs(30)));
                        }
                    }
                    Fault::Partition => {
                        relay.set(false);
                        loss_open.get_or_insert(now);
                    }
                    Fault::Heal => {
                        relay.set(true);
                        // The worker's session may only now find out it was evicted, and end its replicas.
                        if let Some(from) = loss_open.take() {
                            loss_windows.push((from, now + Duration::from_secs(20)));
                        }
                    }
                    Fault::StopWorker(_) | Fault::ContinueWorker(_) => {
                        unreachable!("no service scenario pauses a worker")
                    }
                }
                injected_at.push(json!({
                    "tick": tick, "fault": format!("{fault:?}"), "late_ms": late,
                    "live_task_processes_before": live_before,
                }));
                continue;
            }
        }
        if next_poll >= horizon {
            break;
        }
        tokio::time::sleep_until(next_poll.into()).await;
        next_poll = (next_poll + TICK).max(Instant::now());
        polls += 1;
        let now = Instant::now();
        match client.service_view(id).await {
            Ok(view) => {
                samples += 1;
                for r in &view.replicas {
                    slot_index.insert(r.slot, r.index);
                    match r.status.as_str() {
                        "succeeded" | "failed" => s1_bad.push(format!(
                            "{} ms: replica slot {} is {}",
                            ms(now - t0),
                            r.slot,
                            r.status
                        )),
                        "cancelled" if stop_acked.is_none() => s1_bad.push(format!(
                            "{} ms: replica slot {} is cancelled, but the service was not stopped",
                            ms(now - t0),
                            r.slot
                        )),
                        _ => {}
                    }
                    if r.status == "pending" && stop_acked.is_none() {
                        let since = *pending_since.entry(r.slot).or_insert(now);
                        longest_pending = longest_pending.max(now - since);
                    } else {
                        pending_since.remove(&r.slot);
                    }
                    if r.replica.as_deref() == Some("unhealthy") {
                        unhealthy_seen.push((r.slot, now));
                    }
                }
                let ready: BTreeSet<String> = view
                    .replicas
                    .iter()
                    .filter(|r| r.status == "running" && r.replica.as_deref() == Some("ready"))
                    .filter_map(|r| r.endpoint.clone())
                    .collect();
                if view.endpoints != ready {
                    s3_bad.push(format!(
                        "{} ms: endpoints {:?}, but the running ready replicas' endpoints are {:?}",
                        ms(now - t0),
                        view.endpoints,
                        ready
                    ));
                }
                if let Some((acked, _)) = stop_acked {
                    if !view.endpoints.is_empty() {
                        s6_bad.push(format!(
                            "{} ms: endpoints {:?} after the stop was acknowledged at {} ms",
                            ms(now - t0),
                            view.endpoints,
                            ms(acked - t0)
                        ));
                    }
                }
                last_view = Some(view);
            }
            Err(_) => {
                // The coordinator is down: nothing is known about how long a replica waits.
                poll_failures += 1;
                pending_since.clear();
            }
        }
        if polls.is_multiple_of(4) {
            if let Ok(list) = client.services().await {
                for (sid, ready, endpoints) in list.into_iter().filter(|e| e.0 == id) {
                    if ready != endpoints.len() as u64 {
                        s3_bad.push(format!(
                            "{} ms: service list says {ready} ready with endpoints {endpoints:?}",
                            ms(now - t0)
                        ));
                    }
                    if let Some((acked, _)) = stop_acked {
                        if now > acked + Duration::from_secs(5) {
                            s6_bad.push(format!(
                                "{} ms: service {sid} is still listed as running",
                                ms(now - t0)
                            ));
                        }
                    }
                }
            }
        }
    }
    for (slot, from) in std::mem::take(&mut fail_since) {
        fail_windows.push((slot, from, horizon));
    }
    if let Some(from) = loss_open.take() {
        loss_windows.push((from, horizon));
    }
    let ended = Instant::now();

    // `cmesh wait ID --json` only for a stopped service; a running one never finishes.
    let waited: Option<Result<(i32, String), String>> = if stop_acked.is_some() {
        Some(
            tokio::time::timeout(Duration::from_secs(60), client.wait(id))
                .await
                .map_err(anyhow::Error::from)
                .and_then(|r| r)
                .map_err(|e| format!("{e:#}")),
        )
    } else {
        None
    };
    let final_view = client.service_view(id).await.ok().or(last_view);
    let runs = monitor.finish();
    let children = monitor.check_children();
    let alive_at_end: BTreeSet<i32> = runs
        .iter()
        .filter(|r| alive(r.pid))
        .map(|r| r.pid)
        .collect();

    let mut properties: BTreeMap<&'static str, &'static str> = BTreeMap::new();
    let mut harness_only: BTreeMap<&'static str, (&'static str, &'static str)> = BTreeMap::new();
    let mut notes: Vec<String> = Vec::new();
    let mut measurements: BTreeMap<&'static str, u64> = BTreeMap::new();

    // The runs of each replica, in start order. A run ended if its process is gone; it ended at its last sample.
    let mut by_index: BTreeMap<i64, Vec<&Run>> = BTreeMap::new();
    for r in &runs {
        by_index.entry(r.index).or_default().push(r);
    }
    // In start order: the pid file's time, then the attempt. Attempt numbers start again at 1 after a coordinator
    // restart, so they alone do not order the runs.
    for list in by_index.values_mut() {
        list.sort_by_key(|r| (r.created, r.attempt));
    }
    let created = |r: &Run| -> Instant {
        // The pid file's modification time, on the monotonic clock.
        let age = SystemTime::now()
            .duration_since(r.created)
            .unwrap_or_default();
        Instant::now().checked_sub(age).unwrap_or(t0)
    };
    let end_of = |r: &Run| -> Option<Instant> {
        if alive_at_end.contains(&r.pid) {
            None
        } else {
            Some(r.last_seen.unwrap_or_else(|| created(r)) + SAMPLE / 2)
        }
    };
    // Did a run end before the stop? Only if a sample taken before the stop was asked for already found it gone: its
    // last sighting alone cannot tell, since a sample is 100 ms apart and the stop can end a run in between.
    let ended_before_stop = |r: &Run| -> bool {
        !alive_at_end.contains(&r.pid)
            && match stop_requested {
                None => true,
                Some(stop) => r.gone_at.is_some_and(|g| g < stop),
            }
    };
    let killed_by_harness = |r: &Run| killed_replicas.iter().any(|(pid, _)| *pid == r.pid);

    // s1: no replica ever Succeeded or Failed, none Cancelled before the stop, and none waited `pending` longer than
    // its longest backoff plus a restart sweep and a margin (while the coordinator answered).
    let pending_bound = Duration::from_secs(v.max_backoff) + RESTART_SWEEP + Duration::from_secs(3);
    if longest_pending > pending_bound {
        s1_bad.push(format!(
            "a replica waited pending for {} ms, longer than {} ms",
            ms(longest_pending),
            ms(pending_bound)
        ));
    }
    // s1 is exercised only when a replica stopped and had to run again or end with its service, as in the model
    // (Chronos ADR-0054): a replica process that ended during the run, a replica placed again (a second run of one
    // index; a killed worker's replicas can outlive it as orphans), or a coordinator restart.
    let stopped_runs = runs
        .iter()
        .filter(|r| !alive_at_end.contains(&r.pid))
        .count();
    let placed_again: usize = by_index.values().map(|l| l.len().saturating_sub(1)).sum();
    properties.insert(
        "s1-replicas-stay-up",
        if samples == 0 || (stopped_runs == 0 && placed_again == 0 && coordinator_restarts == 0) {
            "not_exercised"
        } else {
            verdict(s1_bad.is_empty())
        },
    );
    notes.push(format!(
        "s1 from {samples} samples of job --json every 250 ms, exercised by {stopped_runs} replica runs that ended, \
         {placed_again} placed again and {coordinator_restarts} coordinator restarts: no replica succeeded or failed, none was cancelled \
         before the stop, none waited pending longer than --max-backoff + 3.75 s + 3 s"
    ));

    // s2: each exit (not a loss) is followed by the next run no sooner than its backoff and no later than the backoff
    // plus one restart sweep, with a margin for sampling. The streak follows scheduler.rs: a run of 60 s or more
    // resets it, a shorter one adds one, a loss leaves it alone.
    let mut s2_pairs: Vec<Value> = Vec::new();
    let mut s2_ok = true;
    for (index, list) in &by_index {
        // `None` once a pair the harness cannot classify has passed: an exit inside a loss window still counts for the
        // coordinator, so the streak is unknown until a stable run resets it.
        let mut streak = Some(0u32);
        for pair in list.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            let Some(end) = end_of(a) else { continue };
            let start_b = created(b);
            if meets(&loss_windows, created(a), start_b) {
                streak = None;
                s2_pairs.push(
                    json!({"index": index, "attempt": a.attempt, "judged": false, "why": "loss"}),
                );
                continue;
            }
            streak = if end.saturating_duration_since(created(a)) >= STABLE_RUN {
                Some(1)
            } else {
                streak.map(|n| n + 1)
            };
            let Some(streak) = streak else {
                s2_pairs.push(json!({
                    "index": index, "attempt": a.attempt, "judged": false, "why": "streak unknown after a loss",
                }));
                continue;
            };
            let wait = backoff(streak - 1, v.max_backoff);
            let gap = start_b.saturating_duration_since(end);
            let ok = gap + Duration::from_millis(300) >= wait
                && gap <= wait + RESTART_SWEEP + Duration::from_millis(1500);
            s2_ok &= ok;
            s2_pairs.push(json!({
                "index": index, "attempt": a.attempt, "judged": true, "streak": streak,
                "wait_ms": ms(wait), "gap_ms": ms(gap), "ok": ok,
            }));
        }
    }
    let judged = s2_pairs.iter().filter(|p| p["judged"] == true).count();
    properties.insert(
        "s2-restart-backoff",
        if judged == 0 {
            "not_exercised"
        } else {
            verdict(s2_ok)
        },
    );
    notes.push(
        "s2 judges each pair of runs of a replica whose first run ended by an exit, not a loss (worker or coordinator \
         killed, partition): the next run's pid file is written no sooner than the backoff - 0.3 s after the first \
         run's last sample, and no later than the backoff + 3.75 s + 1.5 s"
            .into(),
    );

    // s3: in every sample, the job's endpoints are exactly the endpoints of its running replicas whose state is
    // `ready`, and `service list` counts as many ready replicas as it lists endpoints.
    properties.insert(
        "s3-endpoints-ready",
        if samples == 0 {
            "not_exercised"
        } else {
            verdict(s3_bad.is_empty())
        },
    );
    // s4: computemesh.cli/v1 does not expose leases, so which worker's report changed a state cannot be told.
    notes.push("s4 is not observable: computemesh.cli/v1 does not expose leases".into());

    // s5 and health_kills, only with a health check, and only for runs no loss touched.
    let mut health_kills = 0u64;
    let mut s5_notes: Vec<String> = Vec::new();
    if let Some(h) = v.health {
        let mut s5_ok = true;
        let index_windows = |index: i64| -> Vec<(Instant, Instant)> {
            fail_windows
                .iter()
                .filter(|(slot, _, _)| {
                    slot_index.get(slot).copied().unwrap_or(*slot as i64) == index
                })
                .map(|(_, a, b)| (*a, *b))
                .collect()
        };
        let interval = Duration::from_secs(h.interval);
        let start_period = Duration::from_secs(h.start_period);
        for (index, list) in &by_index {
            let windows = index_windows(*index);
            for r in list {
                let begin = created(r);
                let end = end_of(r);
                if meets(&loss_windows, begin, end.unwrap_or(ended)) {
                    continue;
                }
                if (stop_requested.is_some() && !ended_before_stop(r)) || killed_by_harness(r) {
                    continue;
                }
                match end {
                    Some(e) => {
                        let window = windows
                            .iter()
                            .find(|(a, b)| *a <= e && e <= *b + Duration::from_millis(1500));
                        match window {
                            None => {
                                s5_ok = false;
                                s5_notes.push(format!(
                                    "index {index} attempt {}: ended at {} ms while its check passed",
                                    r.attempt,
                                    ms(e - t0)
                                ));
                            }
                            Some((a, _)) => {
                                health_kills += 1;
                                let counted_from = (*a).max(begin + start_period);
                                let earliest = counted_from + interval * (h.threshold - 1);
                                if e + Duration::from_millis(600) < earliest {
                                    s5_ok = false;
                                    s5_notes.push(format!(
                                        "index {index} attempt {}: killed at {} ms, before {} failures could count",
                                        r.attempt,
                                        ms(e - t0),
                                        h.threshold
                                    ));
                                }
                            }
                        }
                    }
                    None => {
                        // Still running at the end: no failing window may have lasted long enough to kill it.
                        for (a, b) in &windows {
                            let due = (*a).max(begin + start_period)
                                + interval * h.threshold
                                + Duration::from_millis(2500);
                            if due < *b {
                                s5_ok = false;
                                s5_notes.push(format!(
                                    "index {index} attempt {}: survived failing checks from {} ms to {} ms",
                                    r.attempt,
                                    ms(*a - t0),
                                    ms(*b - t0)
                                ));
                            }
                        }
                    }
                }
                // A run alive through a failing window long enough must have been killed in it.
                if let Some(e) = end {
                    for (a, b) in &windows {
                        let due = (*a).max(begin + start_period)
                            + interval * h.threshold
                            + Duration::from_millis(2500);
                        if *a >= begin && due < *b && e > due {
                            s5_ok = false;
                            s5_notes.push(format!(
                                "index {index} attempt {}: still running {} ms after its checks began to fail",
                                r.attempt,
                                ms(e - *a)
                            ));
                        }
                    }
                }
            }
        }
        // A replica is `unhealthy` only while (or just after) its check fails.
        for (slot, when) in &unhealthy_seen {
            let index = slot_index.get(slot).copied().unwrap_or(*slot as i64);
            let ok = index_windows(index)
                .iter()
                .any(|(a, b)| *a <= *when && *when <= *b + Duration::from_secs(2))
                || within(&loss_windows, *when);
            if !ok {
                s5_ok = false;
                s5_notes.push(format!(
                    "slot {slot}: unhealthy at {} ms while its check passed",
                    ms(*when - t0)
                ));
            }
        }
        properties.insert("s5-health-kills", verdict(s5_ok));
        notes.push(
            "s5 judges runs no loss touched: a replica ends only while its check fails, no sooner than \
             (threshold - 1) checks after the failures can count, and before threshold checks + 2.5 s; it is \
             `unhealthy` only while its check fails or within 2 s after"
                .into(),
        );
        if loss_windows.is_empty() {
            measurements.insert("health_kills", health_kills);
        } else {
            notes.push(
                "health_kills is not reported: a partition or a kill makes the end of some runs ambiguous".into(),
            );
        }
        // s7 (harness-only): no process an exec check started outlives the check by more than 2 s.
        let longest = children
            .values()
            .filter_map(|c| {
                c.last_alive
                    .map(|l| l.saturating_duration_since(c.first_seen))
            })
            .max()
            .unwrap_or_default();
        let observed = if children.is_empty() {
            "not_exercised"
        } else {
            verdict(longest <= CHECK_CHILD_BOUND)
        };
        harness_only.insert(
            "s7-exec-check-tree",
            (
                "CHANGELOG.md 1.3.0 (CM13-01): an exec health check's whole process tree is ended when the check \
                 exits or is abandoned",
                observed,
            ),
        );
        notes.push(format!(
            "s7: {} background processes started by exec checks; the longest seen alive {} ms after it was first \
             seen (the bound is 2000 ms); a child counts as alive only while its pid names the process first seen \
             with it (the same start time), and {} pids were seen naming a later process",
            children.len(),
            ms(longest),
            children.values().filter(|c| c.reused).count()
        ));
        for (pid, c) in children.iter().filter(|(_, c)| c.late.is_some()).take(5) {
            notes.push(format!(
                "s7: pid {pid} alive {} ms after first seen; last seen as {}",
                ms(c.last_alive
                    .map(|l| l.saturating_duration_since(c.first_seen))
                    .unwrap_or_default()),
                c.late.as_deref().unwrap_or("")
            ));
        }
    } else {
        notes.push("s5 is not reported: without a health check a replica is ready at once, which 250 ms samples cannot confirm".into());
    }

    // s6 and i7: after the stop, no run starts, every run ends within 10 s, the endpoints are empty, every replica
    // ends cancelled, and the service leaves `service list`.
    if let Some((acked, acked_wall)) = stop_acked {
        let started_after = runs.iter().filter(|r| r.created > acked_wall).count();
        let lingering = runs
            .iter()
            .filter(|r| end_of(r).is_none_or(|e| e > acked + Duration::from_secs(10)))
            .count();
        if lingering > 0 {
            s6_bad.push(format!(
                "{lingering} replica processes were alive 10 s after the stop"
            ));
        }
        if started_after > 0 {
            s6_bad.push(format!(
                "{started_after} replica processes started after the stop"
            ));
        }
        if let Some(view) = &final_view {
            if !view.finished || view.replicas.iter().any(|r| r.status != "cancelled") {
                s6_bad.push("the stopped service's replicas did not all end cancelled".into());
            }
        }
        properties.insert("s6-cancel-stops-service", verdict(s6_bad.is_empty()));
        properties.insert("i7-no-requeue-after-cancel", verdict(started_after == 0));
    } else {
        properties.insert("s6-cancel-stops-service", "not_exercised");
        properties.insert("i7-no-requeue-after-cancel", "not_exercised");
    }

    // The counts. A replica stopped and had to run again for every run but its last, and for its last if that ended
    // before the horizon (not by the stop).
    let replica_restarts: u64 = by_index
        .values()
        .map(|list| {
            let last = list.last().expect("a run");
            let last_ended = end_of(last).is_some() && ended_before_stop(last);
            (list.len() as u64 - 1) + u64::from(last_ended)
        })
        .sum();
    let reported_restarts = final_view.as_ref().map_or(0, |v| v.restarts);
    // s8 (a hypothesis): the reported restarts count every one of them.
    properties.insert(
        "s8-restarts-counted",
        if final_view.is_none() {
            "not_exercised"
        } else {
            verdict(reported_restarts == replica_restarts)
        },
    );

    // h3: after the coordinator restart the service is still there, whole, and the epoch rose.
    if coordinator_restarts > 0 {
        let epochs_rise = epochs.windows(2).all(|w| w[1] > w[0]);
        properties.insert(
            "h3-acknowledged-survives-restart",
            verdict(job_kept_after_restart && epochs_rise),
        );
    } else {
        properties.insert("h3-acknowledged-survives-restart", "not_exercised");
    }
    // h4: no replica process outlived its worker.
    if killed_worker_pids.is_empty() {
        properties.insert("h4-no-orphans", "not_exercised");
    } else {
        properties.insert("h4-no-orphans", verdict(orphans_seen.is_empty()));
    }

    let runs_started = runs.len() as u64;
    let tasks_run = by_index.len() as u64;
    let mut overlapping = 0u64;
    for list in by_index.values() {
        let spans: Vec<(Instant, Instant)> = list
            .iter()
            .filter_map(|r| Some((r.first_seen?, r.last_seen?)))
            .collect();
        if spans
            .iter()
            .enumerate()
            .any(|(a, x)| spans.iter().skip(a + 1).any(|y| x.0 < y.1 && y.0 < x.1))
        {
            overlapping += 1;
        }
    }
    measurements.insert("runs_started", runs_started);
    measurements.insert("tasks_run", tasks_run);
    measurements.insert("reruns", runs_started - tasks_run);
    measurements.insert("overlapping_tasks", overlapping);
    measurements.insert("orphaned_runs", orphans_seen.len() as u64);
    measurements.insert("restarts", coordinator_restarts);
    measurements.insert("services", 1);
    measurements.insert("replica_runs", runs_started);
    measurements.insert("replica_restarts", replica_restarts);
    measurements.insert("reported_restarts", reported_restarts);

    let leftovers = kill_leftovers(&markers);
    let leftover_checks = kill_check_children(&children);
    let host = Command::new("uname")
        .arg("-srm")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    let window_ms = |w: &[(Instant, Instant)]| -> Vec<[u64; 2]> {
        w.iter()
            .map(|(a, b)| {
                [
                    ms(a.saturating_duration_since(t0)),
                    ms(b.saturating_duration_since(t0)),
                ]
            })
            .collect()
    };
    let volatile = json!({
        "host": host,
        "join_order": join_order,
        "run": run,
        "job": id,
        "epochs": epochs,
        "submitted_ms_after_tick0": ms(submitted - t0),
        "ended_ms_after_tick0": ms(ended - t0),
        "faults": injected_at,
        "samples": samples,
        "poll_failures": poll_failures,
        "longest_pending_ms": ms(longest_pending),
        "loss_windows_ms": window_ms(&loss_windows),
        "fail_windows_ms": fail_windows.iter().map(|(slot, a, b)| json!({
            "slot": slot, "ms": [ms(a.saturating_duration_since(t0)), ms(b.saturating_duration_since(t0))],
        })).collect::<Vec<_>>(),
        "replica_runs": runs.iter().map(|r| json!({
            "index": r.index, "attempt": r.attempt,
            "created_ms": ms(created(r).saturating_duration_since(t0)),
            "seen_ms": r.first_seen.zip(r.last_seen).map(|(a, b)| [ms(a - t0), ms(b - t0)]),
            "alive_at_end": alive_at_end.contains(&r.pid),
        })).collect::<Vec<_>>(),
        "s2_pairs": s2_pairs,
        "s1_violations": s1_bad.iter().take(20).collect::<Vec<_>>(),
        "s3_violations": s3_bad.iter().take(20).collect::<Vec<_>>(),
        "s5_violations": s5_notes.iter().take(20).collect::<Vec<_>>(),
        "s6_violations": s6_bad.iter().take(20).collect::<Vec<_>>(),
        "unhealthy_samples": unhealthy_seen.len(),
        "check_children": children.len(),
        "final": final_view.as_ref().map(|v| json!({
            "finished": v.finished, "restarts": v.restarts, "endpoints": v.endpoints,
            "replicas": v.replicas.iter().map(|r| json!({
                "slot": r.slot, "index": r.index, "status": r.status, "replica": r.replica,
            })).collect::<Vec<_>>(),
        })),
        "stop_exit_code": stop_exit,
        "wait": match &waited {
            None => json!(null),
            Some(Ok((code, state))) => json!({"exit_code": code, "state": state}),
            Some(Err(e)) => json!({"error": e}),
        },
        "leftover_replica_processes_killed": leftovers,
        "leftover_check_processes_killed": leftover_checks,
        "notes": notes,
    });

    for (_, w) in workers {
        w.kill();
    }
    if let Some(c) = coordinator {
        c.proc.kill();
    }
    if std::env::var_os("CHRONOS_KEEP_LOGS").is_some() {
        let keep = output_dir().join(format!("logs-{}-{run}", s.file.trim_end_matches(".json")));
        let _ = fs::create_dir_all(&keep);
        for e in fs::read_dir(&dir).unwrap().flatten() {
            if e.file_name().to_string_lossy().ends_with(".log") {
                let _ = fs::copy(e.path(), keep.join(e.file_name()));
            }
        }
    }

    let outcome = final_view.as_ref().map(|view| {
        let mut rs: Vec<&ReplicaDoc> = view.replicas.iter().collect();
        rs.sort_by_key(|r| r.slot);
        format!(
            "{id}:{}",
            rs.iter().map(|r| letter(&r.status)).collect::<String>()
        )
    });
    let exit_code = match &waited {
        Some(Ok((code, _))) => Some(*code),
        _ => None,
    };
    Facts {
        outcome,
        properties,
        measurements,
        exit_codes: BTreeMap::from([(id, exit_code)]),
        harness_only,
        volatile,
    }
}

// ---------------------------------------------------------------------------------------------------------------
// The observation file
// ---------------------------------------------------------------------------------------------------------------

fn output_dir() -> PathBuf {
    std::env::var_os("CHRONOS_OBSERVATION_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/chronos-observations")
        })
}

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// The revision under test is the pinned one only if nothing the `cmesh` binary is built from differs from it.
fn system_revision() -> String {
    let unchanged = Command::new("git")
        .args([
            "diff",
            "--quiet",
            PINNED,
            "--",
            "src",
            "Cargo.toml",
            "Cargo.lock",
            "build.rs",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if unchanged {
        PINNED.to_string()
    } else {
        // Not the pinned code: name what it is, and Chronos will refuse to compare it with a 1.2.1 prediction.
        git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".into())
    }
}

fn harness_revision() -> String {
    let head = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let dirty =
        git(&["status", "--porcelain", "--", "tests/differential"]).is_some_and(|s| !s.is_empty());
    if dirty {
        format!("{head}+uncommitted")
    } else {
        head
    }
}

fn injected(s: &Scenario) -> Vec<String> {
    let mut out = vec![match s.service {
        None => format!(
            "workload: {} tasks of {}-{} ticks submitted at tick {} to {} worker processes of {} slots",
            s.tasks,
            s.task_ticks.0,
            s.task_ticks.1,
            s.submit_at,
            s.workers.len(),
            s.slots
        ),
        Some(v) => format!(
            "workload: cmesh service run of {} replicas ({}, --max-backoff {}, {}) at tick {} on {} worker processes of {} slots",
            v.replicas,
            match v.exit_after_ms {
                Some(ms) => format!("each exits with code 1 after {ms} ms"),
                None => "each runs until stopped".into(),
            },
            v.max_backoff,
            match v.health {
                Some(h) => format!(
                    "an exec health check, --health-interval {} --health-threshold {} --start-period {}",
                    h.interval, h.threshold, h.start_period
                ),
                None => "no health check".into(),
            },
            s.submit_at,
            s.workers.len(),
            s.slots
        ),
    }];
    for &(tick, f) in s.faults {
        out.push(match f {
            Fault::KillWorker(n) => format!("SIGKILL of the cmesh worker process {n} at tick {tick}"),
            Fault::RestartWorker(n) => {
                format!("cmesh worker {n} started again with its name and state directory at tick {tick}")
            }
            Fault::KillCoordinator => format!("SIGKILL of the cmesh coordinator process at tick {tick}"),
            Fault::RestartCoordinator => {
                format!("cmesh coordinator started again on its state directory and port at tick {tick}")
            }
            Fault::Partition => format!(
                "a TCP relay in front of {} stops forwarding at tick {tick}, closing no socket",
                s.relayed.join(", ")
            ),
            Fault::Heal => format!("the relay forwards again at tick {tick}"),
            Fault::Cancel if s.service.is_some() => {
                format!("cmesh service stop of the service from an admin client at tick {tick}")
            }
            Fault::Cancel => format!("cancel of the job from an admin client at tick {tick}"),
            Fault::StopWorker(n) => format!(
                "SIGSTOP of the cmesh worker process {n} at tick {tick}; its task processes keep running"
            ),
            Fault::ContinueWorker(n) => format!("SIGCONT of the cmesh worker process {n} at tick {tick}"),
            Fault::KillReplica(slot) => {
                format!("SIGKILL of the running process of replica slot {slot} at tick {tick}")
            }
            Fault::HealthFail(slot) => format!(
                "from tick {tick} the exec health check of replica slot {slot} fails (the harness creates the file it tests)"
            ),
            Fault::HealthPass(slot) => format!(
                "from tick {tick} the exec health check of replica slot {slot} passes (the harness removes that file)"
            ),
        });
    }
    if s.durable_fsync {
        out.push("the coordinator runs with --durable-fsync (the model's sync full)".into());
    }
    out
}

impl std::fmt::Debug for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            Fault::KillWorker(n) => format!("kill-worker {n}"),
            Fault::RestartWorker(n) => format!("restart-worker {n}"),
            Fault::KillCoordinator => "kill-coordinator".into(),
            Fault::RestartCoordinator => "restart-coordinator".into(),
            Fault::Partition => "partition".into(),
            Fault::Heal => "heal".into(),
            Fault::Cancel => "cancel".into(),
            Fault::StopWorker(n) => format!("stop-worker {n}"),
            Fault::ContinueWorker(n) => format!("continue-worker {n}"),
            Fault::KillReplica(slot) => format!("kill-replica {slot}"),
            Fault::HealthFail(slot) => format!("health-fail {slot}"),
            Fault::HealthPass(slot) => format!("health-pass {slot}"),
        };
        f.write_str(&s)
    }
}

async fn observe(s: &Scenario) {
    let runs: usize = std::env::var("CHRONOS_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let mut out_runs = Vec::new();
    let mut volatile = Vec::new();
    for run in 1..=runs {
        let facts = if s.service.is_some() {
            run_service_once(s, run).await
        } else {
            run_once(s, run).await
        };
        let exit_codes: serde_json::Map<String, Value> = facts
            .exit_codes
            .iter()
            .map(|(job, code)| (job.to_string(), json!(code)))
            .collect();
        let harness_only: serde_json::Map<String, Value> = facts
            .harness_only
            .iter()
            .map(|(id, (documented, observed))| {
                (
                    id.to_string(),
                    json!({"documented": documented, "observed": observed}),
                )
            })
            .collect();
        out_runs.push(json!({
            "run": run,
            "outcome": facts.outcome,
            "properties": facts.properties,
            "measurements": facts.measurements,
            "exit_codes": exit_codes,
            "harness_only": harness_only,
        }));
        volatile.push(facts.volatile);
    }
    let name = s.file.trim_end_matches(".json");
    let observation = json!({
        "schema": "chronos-observation/2",
        "evidence_class": EVIDENCE,
        "name": format!("{name}-observed"),
        "system": {"name": "computemesh", "revision": system_revision()},
        "harness": {"name": HARNESS, "revision": harness_revision()},
        "scenario": {"file": s.file, "sha256": s.sha256},
        "time_mapping": "1 tick = 250 ms of wall-clock time, measured from the moment every worker is connected; \
                         ComputeMesh runs with its default timings (3 s heartbeat, 15 s eviction), the ones the \
                         model reads in ticks",
        "injected": injected(s),
        "runs": out_runs,
        "volatile": {"runs": volatile},
    });
    let dir = output_dir();
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{name}-observed.json"));
    let mut f = fs::File::create(&path).unwrap();
    f.write_all(
        serde_json::to_string_pretty(&observation)
            .unwrap()
            .as_bytes(),
    )
    .unwrap();
    f.write_all(b"\n").unwrap();
    eprintln!("wrote {}", path.display());
    // The harness records; it does not judge. Chronos's `compare` gives the verdicts.
}
