//! Dispatch latency over real TLS on localhost: the time from the later of
//! "the task is ready" and "a slot for it is free" until the worker has
//! received the assignment.
//!
//! ```text
//! cargo bench --bench dispatch
//! CMESH_BENCH_RUNS=3 cargo bench --bench dispatch     # default 5
//! CMESH_BENCH_DELAY_MS=5 cargo bench --bench dispatch # see "Self-check"
//! ```
//!
//! The coordinator is the real one (SQLite persistence on, fresh state
//! directory per run). The workers are stand-ins that speak the worker
//! protocol but run nothing, so starting processes is **not** included. They
//! have their own tokio runtime. All timestamps are `Instant`s of this one
//! process, so there is no clock to synchronise.
//!
//! How the two starting points are observed:
//!
//! * Slot free: just before the worker sends the result of the task that held
//!   the slot. Every other slot is taken and more tasks wait, so each result
//!   leads to exactly one assignment on the same connection, in order.
//! * Task ready: when the coordinator logs `job submitted`, which it does as
//!   soon as the saved job is in its queue. Saving the job comes before that
//!   and is shown separately (`submit`).
//!
//! `loopback` is the control: a one-byte round trip over plain TCP between
//! the same two runtimes, taken all through each scenario. It contains no
//! ComputeMesh code, so what it shows is the machine: if its tail is long,
//! so is every other tail, whatever the coordinator does.
//!
//! Self-check: with `CMESH_BENCH_DELAY_MS=d` the workers, and the control,
//! connect through a proxy that holds back every byte for at least `d` ms in
//! each direction. The control then shows the delay really added per round
//! trip. `idle` has to grow by half of it (assignment), the others by all of
//! it (result and assignment).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{
    read_msg, write_msg, JobId, JobSpec, Msg, NodeInfo, TaskResult, TaskSpec, PROTOCOL_VERSION,
};
use computemesh::transport;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};

// ---------------------------------------------------------------- scenarios

struct Scenario {
    name: &'static str,
    what: &'static str,
    workers: u32,
    slots: u32,
    /// Tasks waiting before the first measured one.
    backlog: i64,
    /// Mean time a task holds its slot, in microseconds.
    hold_us: u64,
    /// Recorded per run.
    samples: usize,
    kind: Kind,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    /// One-task jobs submitted one at a time to an idle mesh.
    Idle,
    /// A long queue; a slot frees and the next task gets it.
    Queue,
    /// One-task jobs, each waiting for the one before it.
    Chain,
}

const SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "idle",
        what: "new 1-task job, 8 free slots",
        workers: 1,
        slots: 8,
        backlog: 0,
        hold_us: 1_000,
        samples: 1_000,
        kind: Kind::Idle,
    },
    Scenario {
        name: "chain",
        what: "job released by the one before it (`after`)",
        workers: 1,
        slots: 8,
        backlog: 0,
        hold_us: 2_000,
        samples: 1_000,
        kind: Kind::Chain,
    },
    Scenario {
        name: "queue",
        what: "slot freed, 1 worker x 8 slots, 10k tasks queued",
        workers: 1,
        slots: 8,
        backlog: 10_000,
        hold_us: 40_000,
        samples: 1_000,
        kind: Kind::Queue,
    },
    Scenario {
        name: "queue-32",
        what: "slot freed, 32 workers x 8 slots, 100k tasks queued, about 250 results/s",
        workers: 32,
        slots: 8,
        backlog: 100_000,
        hold_us: 1_000_000,
        samples: 1_000,
        kind: Kind::Queue,
    },
    Scenario {
        name: "busy-32",
        what: "the same with about 2,500 results/s",
        workers: 32,
        slots: 8,
        backlog: 100_000,
        hold_us: 100_000,
        samples: 10_000,
        kind: Kind::Queue,
    },
];

// --------------------------------------------------------------- timestamps

/// When the coordinator logged that a job was in its queue.
fn ready_times() -> &'static Mutex<HashMap<JobId, Instant>> {
    static T: OnceLock<Mutex<HashMap<JobId, Instant>>> = OnceLock::new();
    T.get_or_init(Default::default)
}

struct ReadyLayer;

#[derive(Default)]
struct Fields {
    job: Option<u64>,
    submitted: bool,
}

impl Visit for Fields {
    fn record_u64(&mut self, f: &Field, v: u64) {
        if f.name() == "job" {
            self.job = Some(v);
        }
    }
    fn record_debug(&mut self, f: &Field, v: &dyn std::fmt::Debug) {
        if f.name() == "message" {
            self.submitted = format!("{v:?}") == "job submitted";
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for ReadyLayer {
    // Only what the coordinator logs by default, so nothing extra is paid.
    fn enabled(&self, m: &tracing::Metadata<'_>, _: Context<'_, S>) -> bool {
        *m.level() <= tracing::Level::INFO
    }
    fn on_event(&self, e: &tracing::Event<'_>, _: Context<'_, S>) {
        let now = Instant::now();
        let mut f = Fields::default();
        e.record(&mut f);
        if let (true, Some(job)) = (f.submitted, f.job) {
            ready_times().lock().unwrap().insert(job, now);
        }
    }
}

// ---------------------------------------------------------- stand-in worker

struct Assigned {
    task: TaskSpec,
    received: Instant,
    /// When the slot it runs in became free. `None` for the first tasks.
    freed: Option<Instant>,
}

/// A small, fast random generator: task lengths must not run in step.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    /// Uniform in 0.5..1.5 of `mean`.
    fn around(&mut self, mean: u64) -> Duration {
        Duration::from_micros(mean / 2 + self.next() % mean.max(1))
    }
}

async fn stand_in(
    addr: String,
    fp: String,
    token: String,
    n: u32,
    slots: u32,
    hold_us: u64,
    out: mpsc::UnboundedSender<Assigned>,
) {
    let name = format!("stand-in-{n}");
    let tls = transport::connect(&addr, &fp).await.expect("connect");
    let (mut rd, mut wr) = tokio::io::split(tls);
    let info = NodeInfo {
        name: name.clone(),
        os: std::env::consts::OS.into(),
        arch: std::env::consts::ARCH.into(),
        cpus: slots,
        slots,
        mem_mb: 0,
        tags: vec![],
        features: vec![],
        gpus: vec![],
        cpu_model: None,
        broker: None,
    };
    write_msg(
        &mut wr,
        &Msg::HelloWorker {
            version: PROTOCOL_VERSION,
            token,
            info,
        },
    )
    .await
    .expect("hello");
    match read_msg(&mut rd).await.expect("welcome") {
        Some(Msg::Welcome { .. }) => {}
        other => panic!("not welcome: {other:?}"),
    }
    // When each result that is still unanswered was sent, oldest first.
    let freed: Arc<Mutex<VecDeque<Instant>>> = Default::default();
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<TaskResult>();
    let sent = freed.clone();
    tokio::spawn(async move {
        let mut beat = tokio::time::interval(Duration::from_secs(1));
        loop {
            let msg = tokio::select! {
                r = done_rx.recv() => match r {
                    Some(result) => {
                        sent.lock().unwrap().push_back(Instant::now());
                        Msg::TaskDone { result }
                    }
                    None => return,
                },
                _ = beat.tick() => Msg::Heartbeat { running: 0 },
            };
            if write_msg(&mut wr, &msg).await.is_err() {
                return;
            }
        }
    });
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ (u64::from(n) + 1));
    while let Ok(Some(msg)) = read_msg(&mut rd).await {
        let received = Instant::now();
        let Msg::Assign { task } = msg else { continue };
        let freed = freed.lock().unwrap().pop_front();
        let mut r = TaskResult::for_task(&task, name.clone());
        r.success = true;
        r.exit_code = Some(0);
        let (hold, tx) = (rng.around(hold_us), done_tx.clone());
        tokio::spawn(async move {
            tokio::time::sleep(hold).await;
            let _ = tx.send(r);
        });
        let a = Assigned {
            task,
            received,
            freed,
        };
        if out.send(a).is_err() {
            return;
        }
    }
}

/// Forwards connections to `to`, `delay` late in each direction.
async fn slow_proxy(to: String, delay: Duration) -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.expect("proxy");
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((a, _)) = l.accept().await {
            let b = TcpStream::connect(&to).await.expect("proxy target");
            a.set_nodelay(true).unwrap();
            b.set_nodelay(true).unwrap();
            let ((ar, aw), (br, bw)) = (a.into_split(), b.into_split());
            for (mut r, mut w) in [(ar, bw), (br, aw)] {
                let (tx, mut rx) = mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
                tokio::spawn(async move {
                    let mut buf = vec![0; 64 * 1024];
                    while let Ok(n @ 1..) = r.read(&mut buf).await {
                        if tx.send((Instant::now() + delay, buf[..n].into())).is_err() {
                            return;
                        }
                    }
                });
                tokio::spawn(async move {
                    while let Some((at, data)) = rx.recv().await {
                        tokio::time::sleep_until(at.into()).await;
                        if w.write_all(&data).await.is_err() {
                            return;
                        }
                    }
                });
            }
        }
    });
    addr
}

// ------------------------------------------------------------------ control

/// Echoes bytes from the workers' runtime.
async fn echo() -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.expect("echo");
    let addr = l.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            s.set_nodelay(true).unwrap();
            tokio::spawn(async move {
                let mut b = [0u8; 1];
                while s.read_exact(&mut b).await.is_ok() {
                    if s.write_all(&b).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

/// Round trips every few milliseconds, until aborted.
async fn control(addr: String, out: Arc<Mutex<Vec<f64>>>) {
    let mut s = TcpStream::connect(addr).await.expect("control");
    s.set_nodelay(true).unwrap();
    let mut rng = Rng(42);
    let mut b = [0u8; 1];
    loop {
        tokio::time::sleep(rng.around(3_000)).await;
        let t = Instant::now();
        s.write_all(&b).await.expect("control");
        s.read_exact(&mut b).await.expect("control");
        out.lock().unwrap().push(ms(t.elapsed()));
    }
}

// ---------------------------------------------------------------- measuring

#[derive(Default)]
struct Samples {
    dispatch: Vec<f64>,
    /// Submit sent -> assignment received, where a client is waiting.
    submit: Vec<f64>,
    control: Vec<f64>,
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

fn job(tasks: i64, after: Option<JobId>) -> JobSpec {
    serde_json::from_value(serde_json::json!({
        "name": "bench", "command": "true", "start": 1, "end": tasks,
        "max_attempts": 1, "after": after.into_iter().collect::<Vec<_>>(),
    }))
    .expect("job spec")
}

/// The next assignment. If none comes, says what the coordinator thinks is
/// going on instead of waiting for ever.
async fn next(rx: &mut mpsc::UnboundedReceiver<Assigned>, c: &mut Client) -> Assigned {
    match tokio::time::timeout(Duration::from_secs(20), rx.recv()).await {
        Ok(a) => a.expect("workers are connected"),
        Err(_) => {
            let (workers, jobs, _) = c.status().await.expect("status");
            let open: Vec<_> = jobs.iter().filter(|j| !j.finished).take(3).collect();
            panic!("no assignment for 20 s; workers: {workers:#?}, first open jobs: {open:#?}");
        }
    }
}

async fn run(s: &Scenario, workers_rt: &tokio::runtime::Handle, delay: Duration) -> Samples {
    ready_times().lock().unwrap().clear();
    let dir = tempfile::tempdir().expect("temp dir");
    let coord = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(dir.path()))
        .await
        .expect("coordinator binds");
    let addr = coord.local_addr().to_string();
    let fp = coord.fingerprint().to_string();
    let creds = coord.credentials().clone();
    let mut tasks = vec![tokio::spawn(async move { drop(coord.run().await) })];
    let mut c = Client::connect(&addr, &fp, &creds.admin_token)
        .await
        .expect("client connects");

    let worker_addr = if delay.is_zero() {
        addr
    } else {
        workers_rt.spawn(slow_proxy(addr, delay)).await.unwrap()
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    for n in 0..s.workers {
        tasks.push(workers_rt.spawn(stand_in(
            worker_addr.clone(),
            fp.clone(),
            creds.worker_token.clone(),
            n,
            s.slots,
            s.hold_us,
            tx.clone(),
        )));
        // One by one: the coordinator limits handshakes per address.
        while c.status().await.expect("status").0.len() <= n as usize {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    drop(tx);
    let mut echo = workers_rt.spawn(echo()).await.unwrap();
    if !delay.is_zero() {
        echo = workers_rt.spawn(slow_proxy(echo, delay)).await.unwrap();
    }
    let trips = Arc::new(Mutex::new(Vec::new()));

    // Not recorded: first commits, connection buffers.
    let samples = s.samples;
    let warm_up = samples / 10;
    let mut out = Samples::default();
    let total = (s.workers * s.slots) as usize;
    let mut rng = Rng(7);
    match s.kind {
        Kind::Idle => {
            for i in 0..warm_up + samples {
                if i == warm_up {
                    tasks.push(tokio::spawn(control(echo.clone(), trips.clone())));
                }
                // Longer than a task holds its slot, and not in step.
                tokio::time::sleep(rng.around(5_000)).await;
                let t = Instant::now();
                let (id, _) = c.submit(job(1, None)).await.expect("submit");
                let a = next(&mut rx, &mut c).await;
                assert_eq!(a.task.job, id, "an assignment of another job");
                let ready = ready_times().lock().unwrap()[&id];
                assert!(t < ready && ready < a.received);
                if i >= warm_up {
                    out.dispatch.push(ms(a.received - ready));
                    out.submit.push(ms(a.received - t));
                }
            }
        }
        Kind::Chain => {
            // All submitted before the first one can finish: it needs a slot
            // more than there is until the blocker ends.
            let mut last = None;
            let mut ids = Vec::new();
            let mut first = job(1, None);
            first.require_tags = vec!["bench-gate".into()];
            for i in 0..warm_up + samples + 1 {
                let spec = if i == 0 { first.clone() } else { job(1, last) };
                let (id, _) = c.submit(spec).await.expect("submit");
                ids.push(id);
                last = Some(id);
            }
            // A worker with the tag starts the chain. It has the only slot
            // for the first job; the rest may run on either worker.
            tasks.push(workers_rt.spawn(gate(
                worker_addr.clone(),
                fp.clone(),
                creds.worker_token.clone(),
            )));
            for (i, id) in ids.iter().enumerate().skip(1) {
                if i == warm_up + 1 {
                    tasks.push(tokio::spawn(control(echo.clone(), trips.clone())));
                }
                let a = next(&mut rx, &mut c).await;
                assert_eq!(a.task.job, *id, "out of order");
                if i > warm_up {
                    // One task runs at a time, so the last result sent is
                    // the one that released this job.
                    out.dispatch
                        .push(ms(a.received - a.freed.expect("a result came before")));
                }
            }
        }
        Kind::Queue => {
            let n = s.backlog + (total + warm_up + samples) as i64;
            c.submit(job(n, None)).await.expect("submit");
            let mut seen = 0;
            while out.dispatch.len() < samples {
                let a = next(&mut rx, &mut c).await;
                let Some(freed) = a.freed else { continue };
                seen += 1;
                if seen == warm_up {
                    tasks.push(tokio::spawn(control(echo.clone(), trips.clone())));
                }
                if seen > warm_up {
                    out.dispatch.push(ms(a.received - freed));
                }
            }
        }
    }
    for t in &tasks {
        t.abort();
    }
    for t in tasks {
        let _ = t.await;
    }
    out.control = std::mem::take(&mut *trips.lock().unwrap());
    out
}

/// Runs the task that requires the tag `bench-gate`. It stays connected: a
/// worker that hangs up right after a result can lose it, and its task is
/// then run again.
async fn gate(addr: String, fp: String, token: String) {
    let tls = transport::connect(&addr, &fp).await.expect("connect");
    let (mut rd, mut wr) = tokio::io::split(tls);
    let info: NodeInfo = serde_json::from_value(serde_json::json!({
        "name": "gate", "os": "bench", "arch": "bench", "cpus": 1, "slots": 1,
        "mem_mb": 0, "tags": ["bench-gate"],
    }))
    .expect("node info");
    let hello = Msg::HelloWorker {
        version: PROTOCOL_VERSION,
        token,
        info,
    };
    write_msg(&mut wr, &hello).await.expect("hello");
    while let Ok(Some(msg)) = read_msg(&mut rd).await {
        if let Msg::Assign { task } = msg {
            let mut result = TaskResult::for_task(&task, "gate".into());
            result.success = true;
            result.exit_code = Some(0);
            write_msg(&mut wr, &Msg::TaskDone { result })
                .await
                .expect("gate");
        }
    }
}

// ------------------------------------------------------------------- report

/// Nearest-rank percentile of sorted samples.
fn pct(sorted: &[f64], p: f64) -> f64 {
    let rank = (p / 100.0 * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

fn row(name: &str, runs: &[Vec<f64>]) {
    let mut all: Vec<f64> = runs.concat();
    all.sort_by(f64::total_cmp);
    let per_run = |p: f64| {
        let v: Vec<f64> = runs
            .iter()
            .map(|r| {
                let mut r = r.clone();
                r.sort_by(f64::total_cmp);
                pct(&r, p)
            })
            .collect();
        let lo = v.iter().copied().fold(f64::INFINITY, f64::min);
        let hi = v.iter().copied().fold(0.0, f64::max);
        format!("{:.2} ({lo:.2}..{hi:.2})", pct(&all, p))
    };
    println!(
        "| {name} | {} | {} | {} | {} | {:.2} |",
        all.len(),
        per_run(50.0),
        per_run(95.0),
        per_run(99.0),
        all[all.len() - 1]
    );
}

fn load() -> String {
    std::process::Command::new("uptime")
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| s.split("load average").nth(1).map(str::to_owned))
        .map_or("unknown".into(), |s| {
            s.trim_start_matches(['s', ':', ' ']).trim().to_owned()
        })
}

fn env_num(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    // A failed worker must end the run, not leave it waiting.
    let print = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |p| {
        print(p);
        std::process::exit(1);
    }));
    let subscriber = tracing_subscriber::registry().with(ReadyLayer);
    tracing::subscriber::set_global_default(subscriber).expect("first subscriber");
    let runs = env_num("CMESH_BENCH_RUNS", 5).max(1);
    let delay = Duration::from_millis(env_num("CMESH_BENCH_DELAY_MS", 0));
    let only: Vec<String> = std::env::args()
        .skip(1)
        .filter(|a| !a.starts_with('-'))
        .collect();

    println!(
        "# Dispatch latency ({} build)\n",
        if cfg!(debug_assertions) {
            "DEBUG, numbers are meaningless"
        } else {
            "optimized"
        }
    );
    println!(
        "Milliseconds from the later of \"task ready\" and \"slot free\" until the worker has the \
         assignment. {runs} runs, all together; in brackets the lowest and highest \
         run."
    );
    if !delay.is_zero() {
        println!("\n**Self-check: {delay:?} added in each direction.**");
    }
    println!("\nLoad average at the start: {}\n", load());
    println!("| scenario | samples | p50 | p95 | p99 | max |");
    println!("|---|---:|---:|---:|---:|---:|");

    let rt = |name: &str| {
        tokio::runtime::Builder::new_multi_thread()
            .thread_name(name)
            .enable_all()
            .build()
            .expect("tokio runtime")
    };
    let (coordinator_rt, workers_rt) = (rt("coordinator"), rt("workers"));
    let chosen: Vec<&Scenario> = SCENARIOS
        .iter()
        .filter(|s| only.is_empty() || only.iter().any(|o| o == s.name))
        .collect();
    // Runs take turns, so a noisy minute does not hit just one scenario.
    let mut results: Vec<Vec<Samples>> = chosen.iter().map(|_| Vec::new()).collect();
    for _ in 0..runs {
        for (s, r) in chosen.iter().zip(&mut results) {
            r.push(coordinator_rt.block_on(run(s, workers_rt.handle(), delay)));
        }
    }
    let col = |r: &[Samples], f: fn(&Samples) -> &Vec<f64>| -> Vec<Vec<f64>> {
        r.iter().map(|s| f(s).clone()).collect()
    };
    for (s, r) in chosen.iter().zip(&results) {
        row(s.name, &col(r, |s| &s.dispatch));
        if s.kind == Kind::Idle {
            row("- submit to assignment", &col(r, |s| &s.submit));
        }
        row("- loopback (control)", &col(r, |s| &s.control));
    }
    println!("\nLoad average at the end: {}\n", load());
    for s in &chosen {
        println!("* `{}`: {}", s.name, s.what);
    }
}
