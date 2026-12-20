//! Differential harness for Chronos, ported to ComputeMesh 1.3.0-rc.3 (ADR-0053 of the Chronos project, milestone
//! E2; first written for 1.2.1 under ADR-0052, milestone D2).
//!
//! Each test runs one Chronos scenario against **real, separate `cmesh` processes** on this host: a coordinator
//! process, worker processes, real TLS over loopback TCP, and real task processes. Faults are real too: `SIGKILL` of a
//! worker or of the coordinator, a restart on the same state directory, `cancel` from an admin client, and a TCP relay
//! that stops forwarding without closing either socket (a half-open partition).
//!
//! The harness observes from the outside only, through documented outputs: `cmesh ... --json` documents (schema
//! `computemesh.cli/v1`, docs/json-output.md; any other schema is refused), their exit codes, the files `cmesh fetch`
//! downloads, the files each task writes about itself (`pid-*`), and the process table. The coordinator's log is read
//! only for the credentials and the epoch it prints at start. Nothing in `src/` is changed or instrumented. Each run is written as a `chronos-observation/1` file that Chronos's `compare` command checks against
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
};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "starts cmesh processes for about a minute; run with --ignored (see the module documentation)"]
async fn cancel_then_worker_kill() {
    observe(&CANCEL_THEN_WORKER_KILL).await;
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
}

fn alive(pid: i32) -> bool {
    match fs::read_to_string(format!("/proc/{pid}/stat")) {
        // The state follows the parenthesised command name; a zombie has exited.
        Ok(stat) => stat
            .rsplit_once(')')
            .map(|(_, rest)| !rest.trim_start().starts_with('Z'))
            .unwrap_or(false),
        Err(_) => {
            // No procfs (macOS): ask the kernel.
            // SAFETY: signal 0 only checks that the process exists.
            unsafe { libc::kill(pid, 0) == 0 }
        }
    }
}

/// Our task processes only: their command line names the marker directory.
fn ours(pid: i32, markers: &Path) -> bool {
    fs::read(format!("/proc/{pid}/cmdline"))
        .map(|c| String::from_utf8_lossy(&c).contains(&*markers.to_string_lossy()))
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
            },
        );
    }
}

/// Samples the task processes every [`SAMPLE`] until stopped.
struct Monitor {
    runs: Arc<Mutex<BTreeMap<String, Run>>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Monitor {
    fn start(markers: PathBuf) -> Monitor {
        let runs = Arc::new(Mutex::new(BTreeMap::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (r, s) = (runs.clone(), stop.clone());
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
                        }
                    }
                }
                std::thread::sleep(SAMPLE);
            }
        });
        Monitor {
            runs,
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
        let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_cmesh"))
            // `--json` goes right after the subcommand: after `--` it would be part of the task's command.
            .arg(&args[0])
            .arg("--json")
            .args(&args[1..])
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

    Facts {
        outcome: Some(outcome(id, &final_tasks)),
        properties,
        measurements,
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
    let mut out = vec![format!(
        "workload: {} tasks of {}-{} ticks submitted at tick {} to {} worker processes of {} slots",
        s.tasks,
        s.task_ticks.0,
        s.task_ticks.1,
        s.submit_at,
        s.workers.len(),
        s.slots
    )];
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
            Fault::Cancel => format!("cancel of the job from an admin client at tick {tick}"),
            Fault::StopWorker(n) => format!(
                "SIGSTOP of the cmesh worker process {n} at tick {tick}; its task processes keep running"
            ),
            Fault::ContinueWorker(n) => format!("SIGCONT of the cmesh worker process {n} at tick {tick}"),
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
        let facts = run_once(s, run).await;
        out_runs.push(json!({
            "run": run,
            "outcome": facts.outcome,
            "properties": facts.properties,
            "measurements": facts.measurements,
        }));
        volatile.push(facts.volatile);
    }
    let name = s.file.trim_end_matches(".json");
    let observation = json!({
        "schema": "chronos-observation/1",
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
