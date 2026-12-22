//! Scheduler micro-benchmarks, driven only through the public
//! `computemesh::scheduler` API. No sockets, no processes, no storage: this
//! measures the pure state machine the coordinator runs under its lock.
//!
//! ```text
//! cargo bench --bench scheduler                 # everything, 5 runs each
//! cargo bench --bench scheduler -- throughput   # one section
//! CMESH_BENCH_RUNS=3 cargo bench --bench scheduler
//! ```
//!
//! Sections:
//!
//! * `throughput`: one job of 10k / 100k / 1M tasks on 1 / 10 / 100 simulated
//!   workers with 8 slots each. Every task is scheduled, then completed in
//!   FIFO order, and `schedule()` is called after every completion (exactly
//!   what the coordinator does on each `TaskDone`). Reports tasks scheduled
//!   and completed per second, including the cost of `submit`.
//! * `completion`: the v0.1 regression scenario from docs/AUDIT.md: one
//!   worker with 8 slots, ~1,000,000 tasks pending, time 1,000 rounds of
//!   complete + schedule.
//! * `memory`: resident memory of this process before and after submitting
//!   one 1,000,000-task job, read with `ps -o rss=` (macOS and Linux). Prints
//!   nothing on platforms without `ps`.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use computemesh::protocol::{JobSpec, NodeInfo, TaskResult};
use computemesh::scheduler::{Assignment, Scheduler};

const SLOTS_PER_WORKER: u32 = 8;

fn node(i: u64) -> NodeInfo {
    NodeInfo {
        name: format!("w{i}"),
        os: "bench".into(),
        arch: "bench".into(),
        cpus: SLOTS_PER_WORKER,
        slots: SLOTS_PER_WORKER,
        mem_mb: 0,
        tags: vec![],
        features: vec![],
        gpus: vec![],
        cpu_model: None,
        broker: None,
        tiers: None,
    }
}

fn job(tasks: i64) -> JobSpec {
    JobSpec {
        name: "bench".into(),
        command: "true {i}".into(),
        start: 0,
        end: tasks - 1,
        step: 1,
        cpus: 1,
        min_mem_mb: 0,
        mem_mb: 0,
        require_tags: vec![],
        max_attempts: 3,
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

fn ok(a: &Assignment) -> TaskResult {
    let mut r = TaskResult::for_task(&a.task, "w".into());
    r.success = true;
    r.exit_code = Some(0);
    r
}

fn runs() -> usize {
    std::env::var("CMESH_BENCH_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5)
        .max(1)
}

/// (median, min, max) of the samples.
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

/// Submits one job of `tasks` tasks, runs it to completion on `workers`
/// workers and returns the wall time.
fn drain(tasks: i64, workers: u64) -> Duration {
    let mut s = Scheduler::new();
    for i in 1..=workers {
        s.add_worker(i, node(i));
    }
    let start = Instant::now();
    let (id, n) = s.submit(job(tasks)).expect("valid job");
    let mut running: VecDeque<Assignment> = s.schedule().into();
    let mut done = 0usize;
    while let Some(a) = running.pop_front() {
        let accepted = s.complete(a.worker, ok(&a));
        debug_assert!(accepted.is_accepted());
        done += 1;
        running.extend(s.schedule());
    }
    let elapsed = start.elapsed();
    assert_eq!(done, n);
    assert!(s.job(id).expect("job exists").is_finished());
    elapsed
}

fn throughput() {
    println!("## throughput: tasks scheduled + completed per second");
    println!("(8 slots per worker; median [min..max] of {} runs)", runs());
    println!("| tasks | workers | median tasks/s | range tasks/s | median wall time |");
    println!("|---:|---:|---:|---:|---:|");
    for tasks in [10_000i64, 100_000, 1_000_000] {
        for workers in [1u64, 10, 100] {
            let mut rates = Vec::new();
            let mut secs = Vec::new();
            for _ in 0..runs() {
                let t = drain(tasks, workers).as_secs_f64();
                secs.push(t);
                rates.push(tasks as f64 / t);
            }
            let (m, lo, hi) = stats(rates);
            let (ms, _, _) = stats(secs);
            println!(
                "| {tasks} | {workers} | {m:.0} | {lo:.0} .. {hi:.0} | {:.1} ms |",
                ms * 1e3
            );
        }
    }
    println!();
}

/// docs/AUDIT.md finding #1: 1,000 completions with ~1M tasks pending.
fn completion_cost() {
    const ROUNDS: usize = 1_000;
    const PENDING: i64 = 1_000_000;
    println!("## completion: cost of 1,000 completions with ~1,000,000 pending");
    println!("(1 worker, 8 slots; each round = complete one task + schedule)");
    let mut samples = Vec::new();
    for _ in 0..runs() {
        let mut s = Scheduler::new();
        s.add_worker(1, node(1));
        s.submit(job(PENDING)).expect("valid job");
        let mut running: VecDeque<Assignment> = s.schedule().into();
        assert_eq!(running.len(), SLOTS_PER_WORKER as usize);
        let start = Instant::now();
        for _ in 0..ROUNDS {
            let a = running.pop_front().expect("a running task");
            assert!(s.complete(a.worker, ok(&a)).is_accepted());
            let next = s.schedule();
            assert_eq!(next.len(), 1);
            running.extend(next);
        }
        samples.push(start.elapsed().as_secs_f64());
    }
    let (m, lo, hi) = stats(samples);
    println!(
        "per 1,000 completions: median {:.3} ms [{:.3} .. {:.3}] ({:.0} ns per completion)",
        m * 1e3,
        lo * 1e3,
        hi * 1e3,
        m * 1e9 / ROUNDS as f64
    );
    println!("v0.1 baseline (docs/AUDIT.md, not re-measured): 15.3 s per 1,000 completions");
    println!("speed-up vs v0.1: {:.0}x", 15.3 / m);
    println!();
}

/// Resident set size of this process in KiB, via `ps` (macOS / Linux).
fn rss_kib() -> Option<u64> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    String::from_utf8(out.stdout).ok()?.trim().parse().ok()
}

/// One measurement in a fresh process (`scheduler __memory_probe`), so pages
/// the allocator kept from an earlier run cannot hide the cost.
fn memory_probe() {
    const TASKS: i64 = 1_000_000;
    let mut s = Scheduler::new();
    s.add_worker(1, node(1));
    let before = rss_kib().expect("ps available");
    s.submit(job(TASKS)).expect("valid job");
    let after = rss_kib().expect("ps available");
    assert_eq!(s.job(1).expect("job").pending_len(), TASKS as usize);
    println!(
        "{}",
        (after.saturating_sub(before) * 1024) as f64 / TASKS as f64
    );
}

fn memory() {
    println!("## memory: resident memory per pending task");
    if rss_kib().is_none() {
        println!("(skipped: `ps -o rss=` not available on this platform)\n");
        return;
    }
    let exe = std::env::current_exe().expect("current exe");
    let mut per_task = Vec::new();
    for _ in 0..runs() {
        let out = std::process::Command::new(&exe)
            .arg("__memory_probe")
            .output()
            .expect("spawn memory probe");
        let text = String::from_utf8_lossy(&out.stdout);
        per_task.push(text.trim().parse::<f64>().expect("probe prints a number"));
    }
    let (m, lo, hi) = stats(per_task);
    println!(
        "1,000,000 pending tasks: median {m:.1} bytes/task [{lo:.1} .. {hi:.1}] \
         (RSS delta around submit in a fresh process; approximate)"
    );
    println!(
        "structural size: Task = {} bytes + {} bytes queue entry",
        std::mem::size_of::<computemesh::scheduler::Task>(),
        std::mem::size_of::<usize>()
    );
    println!();
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("__memory_probe") {
        memory_probe();
        return;
    }
    // `cargo bench` passes `--bench`; anything else is a section filter.
    let filters: Vec<String> = std::env::args()
        .skip(1)
        .filter(|a| !a.starts_with("--"))
        .collect();
    let want = |name: &str| filters.is_empty() || filters.iter().any(|f| name.contains(f.as_str()));
    println!(
        "# ComputeMesh scheduler benchmark ({} build)\n",
        if cfg!(debug_assertions) {
            "DEBUG, numbers are meaningless"
        } else {
            "optimized"
        }
    );
    // Memory first, while the heap is still small and clean.
    if want("memory") {
        memory();
    }
    if want("completion") {
        completion_cost();
    }
    if want("throughput") {
        throughput();
    }
}
