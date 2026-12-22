//! End-to-end benchmark over real TLS on localhost: one coordinator (fresh
//! temporary state directory, SQLite persistence on) plus N in-process
//! workers, all in this process, running the command `true`.
//!
//! This measures coordinator + protocol + TLS + persistence + fork/exec
//! overhead, **not** useful work: every task does nothing.
//!
//! ```text
//! cargo bench --bench e2e
//! CMESH_BENCH_RUNS=3 cargo bench --bench e2e
//! ```
//!
//! * throughput: submit one 1,000-task job and time submit -> job finished.
//! * latency: submit a 1-task job and time submit -> job finished, 20 times
//!   per run; the per-run median is reported.
//!
//! "Finished" is observed by polling the job every millisecond from the same
//! client, so latencies include up to ~1 ms of polling slack.

use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{JobId, JobSpec, NodeInfo};
use computemesh::worker::{self, WorkerConfig};
use tokio::task::JoinHandle;

const SLOTS_PER_WORKER: u32 = 8;
const THROUGHPUT_TASKS: i64 = 1_000;
const LATENCY_SAMPLES: usize = 20;
const POLL: Duration = Duration::from_millis(1);

struct Mesh {
    client: Client,
    handles: Vec<JoinHandle<anyhow::Result<()>>>,
    _dir: tempfile::TempDir,
}

impl Drop for Mesh {
    fn drop(&mut self) {
        for h in &self.handles {
            h.abort();
        }
    }
}

async fn mesh(workers: u32) -> Mesh {
    let dir = tempfile::tempdir().expect("temp dir");
    let coord = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(dir.path()))
        .await
        .expect("coordinator binds");
    let addr = coord.local_addr().to_string();
    let fp = coord.fingerprint().to_string();
    let creds = coord.credentials().clone();
    let mut handles = vec![tokio::spawn(coord.run())];
    for i in 0..workers {
        let info = NodeInfo {
            name: format!("bench-{i}"),
            os: std::env::consts::OS.into(),
            arch: std::env::consts::ARCH.into(),
            cpus: SLOTS_PER_WORKER,
            slots: SLOTS_PER_WORKER,
            mem_mb: 0,
            tags: vec![],
            features: vec![],
            gpus: vec![],
            cpu_model: None,
            broker: None,
            tiers: None,
        };
        let cfg = WorkerConfig::new(&addr, &fp, &creds.worker_token, info);
        handles.push(tokio::spawn(worker::run(cfg)));
    }
    let mut client = Client::connect(&addr, &fp, &creds.admin_token)
        .await
        .expect("client connects");
    let deadline = Instant::now() + Duration::from_secs(10);
    while client.status().await.expect("status").0.len() < workers as usize {
        assert!(Instant::now() < deadline, "workers did not connect");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Mesh {
        client,
        handles,
        _dir: dir,
    }
}

fn job(tasks: i64) -> JobSpec {
    JobSpec {
        name: "bench".into(),
        command: "true".into(),
        start: 1,
        end: tasks,
        step: 1,
        cpus: 1,
        min_mem_mb: 0,
        mem_mb: 0,
        require_tags: vec![],
        max_attempts: 1,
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
        workspace_copy: None,
    }
}

/// Submits `tasks` tasks and returns submit -> finished wall time.
async fn run_job(c: &mut Client, tasks: i64) -> Duration {
    let start = Instant::now();
    let (id, n): (JobId, usize) = c.submit(job(tasks)).await.expect("submit");
    assert_eq!(n as i64, tasks);
    loop {
        let v = c.job(id).await.expect("job query");
        if v.finished {
            assert_eq!(v.succeeded as i64, tasks, "every task must succeed: {v:?}");
            return start.elapsed();
        }
        tokio::time::sleep(POLL).await;
    }
}

fn runs() -> usize {
    std::env::var("CMESH_BENCH_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5)
        .max(1)
}

fn stats(mut xs: Vec<f64>) -> (f64, f64, f64) {
    xs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = xs.len();
    let median = if n % 2 == 1 {
        xs[n / 2]
    } else {
        (xs[n / 2 - 1] + xs[n / 2]) / 2.0
    };
    (median, xs[0], xs[n - 1])
}

async fn bench() {
    println!(
        "# ComputeMesh end-to-end benchmark ({} build)\n",
        if cfg!(debug_assertions) {
            "DEBUG, numbers are meaningless"
        } else {
            "optimized"
        }
    );
    println!(
        "Localhost, TLS 1.3, SQLite state, in-process workers with {SLOTS_PER_WORKER} slots, \
         command `true`. Median [min..max] of {} runs, each on a fresh coordinator.\n",
        runs()
    );
    println!(
        "| workers | slots | 1,000 tiny tasks: tasks/s | range | 1-task job latency (ms) | range |"
    );
    println!("|---:|---:|---:|---:|---:|---:|");
    for workers in [1u32, 2, 4] {
        let mut rates = Vec::new();
        let mut lat = Vec::new();
        for _ in 0..runs() {
            let mut m = mesh(workers).await;
            // Warm-up: first fork, first SQLite commit, connection buffers.
            run_job(&mut m.client, 10).await;
            let t = run_job(&mut m.client, THROUGHPUT_TASKS).await;
            rates.push(THROUGHPUT_TASKS as f64 / t.as_secs_f64());
            let mut samples = Vec::new();
            for _ in 0..LATENCY_SAMPLES {
                samples.push(run_job(&mut m.client, 1).await.as_secs_f64() * 1e3);
            }
            lat.push(stats(samples).0);
        }
        let (r, rlo, rhi) = stats(rates);
        let (l, llo, lhi) = stats(lat);
        println!(
            "| {workers} | {} | {r:.0} | {rlo:.0} .. {rhi:.0} | {l:.2} | {llo:.2} .. {lhi:.2} |",
            workers * SLOTS_PER_WORKER
        );
    }
}

fn main() {
    if cfg!(windows) {
        eprintln!("e2e bench skipped: tasks run `true` through `sh -c` (Unix only)");
        return;
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(bench());
}
