//! Many jobs of different kinds while the coordinator and the workers are
//! killed and frozen at random. Everything a client was told must stay true,
//! every job must end the way its kind says, and every output must have the
//! right bytes.
//!
//! The coordinator and the workers are the real `cmesh` binary. `cargo test`
//! runs a short version. The long one:
//!
//! ```sh
//! CMESH_SOAK_JOBS=1000 cargo test --test soak -- --nocapture
//! ```
//!
//! `CMESH_SOAK_SEED=<n>` repeats the same jobs and the same order of faults
//! (not the same timing). `CMESH_SOAK_DIR=<empty dir>` keeps the state and
//! the logs.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use computemesh::client::{Client, ServerError};
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{JobId, JobSpec, JobView, TaskStatus};
use computemesh::transfer;
use tokio::process::{Child, Command};
use tokio::sync::Notify;

/// Slots of each worker.
const WORKERS: [u32; 4] = [2, 3, 3, 4];
/// Clients that submit at the same time.
const SUBMITTERS: usize = 4;
/// Unfinished jobs at which the clients pause.
const BACKLOG: usize = 60;
/// Nothing may take longer than this without any progress.
const STUCK: Duration = Duration::from_secs(180);

struct Rng(u64);

impl Rng {
    fn new(seed: u64, stream: u64) -> Self {
        let mut r = Rng((seed << 20 ^ stream).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        r.below(2);
        r
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }

    fn ms(&mut self, from: u64, to: u64) -> Duration {
        Duration::from_millis(from + self.below(to - from))
    }
}

/// How a job must end.
#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    /// Every task succeeds.
    Success,
    /// Task 2 fails, the others succeed.
    TaskFails,
    /// A client cancels it. Its tasks never end on their own.
    Cancelled,
    /// A job it depends on fails, so the coordinator cancels it.
    DependencyFails,
}

/// What a client was told about a job, and what must come of it.
struct Told {
    /// Its name and request id.
    key: String,
    id: JobId,
    tasks: usize,
    end: End,
    /// `out.txt` of each task that succeeds, by index.
    outputs: BTreeMap<i64, Vec<u8>>,
    cancel_confirmed: bool,
    /// Its state when it was first reported durable.
    durable: Option<Outcome>,
}

/// Counts, reason of a cancel, and per task: status, attempts, outputs.
type Outcome = ([usize; 3], Option<String>, Vec<(TaskStatus, u32, String)>);

struct Mesh {
    dir: PathBuf,
    addr: String,
    fp: String,
    admin: String,
    worker_token: String,
}

/// See `restart_port` in tests/crash_consistency.rs.
fn restart_port() -> u16 {
    let mut port = 10_000 + (std::process::id().wrapping_mul(89) % 20_000) as u16;
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
        port += 1;
    }
    port
}

impl Mesh {
    /// Creates the state (identity, credentials) in-process, on another port
    /// than the binary gets.
    async fn new(dir: &Path) -> Self {
        let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(dir.join("coord")))
            .await
            .unwrap();
        Mesh {
            dir: dir.to_path_buf(),
            addr: format!("127.0.0.1:{}", restart_port()),
            fp: c.fingerprint().to_string(),
            admin: c.credentials().admin_token.clone(),
            worker_token: c.credentials().worker_token.clone(),
        }
    }

    fn spawn(&self, log: &str, args: &[&str]) -> Child {
        let log = std::fs::File::options()
            .create(true)
            .append(true)
            .open(self.dir.join("logs").join(log))
            .unwrap();
        Command::new(env!("CARGO_BIN_EXE_cmesh"))
            .args(args)
            .env("CMESH_LOG", "info")
            .env("CMESH_COORDINATOR", &self.addr)
            .env("CMESH_FINGERPRINT", &self.fp)
            .env("CMESH_WORKER_TOKEN", &self.worker_token)
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    fn coordinator(&self) -> Child {
        let state = self.dir.join("coord");
        self.spawn(
            "coordinator",
            &[
                "coordinator",
                "--listen",
                &self.addr,
                "--state-dir",
                state.to_str().unwrap(),
                "--heartbeat-timeout",
                "5",
                "--max-finished-jobs",
                "1000000",
            ],
        )
    }

    fn worker(&self, i: usize) -> Child {
        let name = format!("w{i}");
        let state = self.dir.join(&name);
        self.spawn(
            &name,
            &[
                "worker",
                "--name",
                &name,
                "--slots",
                &WORKERS[i].to_string(),
                "--gpus",
                "none",
                "--state-dir",
                state.to_str().unwrap(),
            ],
        )
    }

    /// Repeats `f` on new connections until the coordinator answers it.
    async fn retry<T, F, Fut>(&self, what: &str, f: F) -> Result<T, ServerError>
    where
        F: Fn(Client) -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        let start = Instant::now();
        loop {
            let once = async { f(Client::connect(&self.addr, &self.fp, &self.admin).await?).await };
            let e = match tokio::time::timeout(Duration::from_secs(20), once).await {
                Ok(Ok(v)) => return Ok(v),
                Ok(Err(e)) => e,
                Err(e) => e.into(),
            };
            let e = match e.downcast::<ServerError>() {
                Ok(e) => return Err(e),
                Err(e) => e,
            };
            assert!(start.elapsed() < STUCK, "{what}: {e:#}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn signal(c: &Child, sig: i32) {
    if let Some(pid) = c.id() {
        // SAFETY: a child that was not waited for, so the pid is still its own.
        unsafe { libc::kill(pid as i32, sig) };
    }
}

/// Only this test ends programs.
fn assert_runs(c: &mut Child, who: &str) {
    if let Some(s) = c.try_wait().unwrap() {
        panic!("{who} ended by itself: {s}");
    }
}

/// SIGKILL. The program must still have been running.
async fn kill(c: &mut Child, who: &str) {
    assert_runs(c, who);
    c.start_kill().unwrap();
    let _ = c.wait().await;
}

/// Holds SQLite's write lock on the coordinator's database until dropped.
/// Shorter than the coordinator's busy timeout, so no request fails.
fn hold_write_lock(dir: &Path) -> rusqlite::Connection {
    let c = rusqlite::Connection::open(dir.join("coord/state.db")).unwrap();
    c.busy_timeout(Duration::from_secs(10)).unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    c
}

struct Shared {
    mesh: Mesh,
    seed: u64,
    told: Mutex<Vec<Told>>,
    /// Submits that were refused because a dependency had failed already.
    refused: AtomicUsize,
    submitted: AtomicBool,
    settled: AtomicBool,
    /// A request was just sent or answered: a good moment for a kill.
    moment: Notify,
    /// Nothing can be saved from now on: a good moment for a cancel.
    slow_disk: Notify,
}

impl Shared {
    fn unfinished(&self) -> usize {
        let told = self.told.lock().unwrap();
        told.iter().filter(|t| t.durable.is_none()).count()
    }

    /// A random job that `f` accepts.
    fn pick<T>(&self, rng: &mut Rng, f: impl Fn(&Told) -> Option<T>) -> Option<T> {
        let told = self.told.lock().unwrap();
        let recent = &told[told.len().saturating_sub(200)..];
        let mut fits: Vec<T> = recent.iter().filter_map(f).collect();
        if fits.is_empty() {
            return None;
        }
        let i = rng.below(fits.len() as u64) as usize;
        Some(fits.swap_remove(i))
    }
}

/// Submits job number `n` and, for some, cancels it.
async fn one_job(s: &Shared, n: usize) {
    let mut rng = Rng::new(s.seed, n as u64);
    let key = format!("job-{n}");
    let runs = s.mesh.dir.join("runs").join(&key);
    let mut tasks = 1 + rng.below(4) as i64;
    let mut end = End::Success;
    let mut inputs_from = Vec::new();
    let mut after = Vec::new();
    let mut input = None;
    let nap = format!("sleep 0.{:02}", rng.below(30));
    let line = |i: i64| format!("{key} task {i}\n").into_bytes();
    // What the command writes to out.txt before its own line.
    let mut before = Vec::new();
    let mut max_attempts = 3;
    let mut command = match rng.below(100) {
        // Outputs only.
        0..=34 => nap,
        // The input comes back unchanged.
        35..=54 => {
            let len = match rng.below(20) {
                0 => 0,
                1 => 3_000_000,
                _ => 1 + rng.below(100_000),
            };
            before = (0..len).map(|_| rng.below(256) as u8).collect();
            input = Some(before.clone());
            format!("{nap}; cat in.bin > out.txt")
        }
        // Reads the outputs of an earlier job.
        55..=71 => {
            tasks = 1;
            let dep = s.pick(&mut rng, |t| {
                let bytes = t.outputs.values().map(Vec::len).sum::<usize>();
                (t.end == End::Success && bytes < 500_000)
                    .then(|| (t.id, t.outputs.values().flatten().copied().collect()))
            });
            match dep {
                Some((id, bytes)) => {
                    inputs_from.push(id);
                    before = bytes;
                    format!("{nap}; cat deps/{id}/*/out.txt > out.txt")
                }
                None => nap,
            }
        }
        // One task fails every time.
        72..=79 => {
            tasks = 3;
            end = End::TaskFails;
            max_attempts = 2;
            format!("{nap}; [ {{i}} -ne 2 ] || exit 3")
        }
        // Fails at first.
        80..=87 => format!("{nap}; [ $CMESH_ATTEMPT -gt 1 ] || exit 4"),
        // Runs until it is cancelled, or until its worker is gone.
        88..=94 => {
            end = End::Cancelled;
            "while kill -0 $PPID; do sleep 0.2; done; exit 5".into()
        }
        // Waits for a job that fails.
        _ => match s.pick(&mut rng, |t| (t.end == End::TaskFails).then_some(t.id)) {
            Some(id) => {
                after.push(id);
                end = End::DependencyFails;
                nap
            }
            None => nap,
        },
    };
    command = format!(
        "echo r >> {}.{{i}}; {command}; echo {key} task {{i}} >> out.txt",
        runs.display()
    );
    let mut spec: JobSpec = serde_json::from_value(serde_json::json!({
        "name": key, "command": command, "start": 1, "end": tasks,
        "max_attempts": max_attempts, "collect": ["out.txt"],
        "after": after, "inputs_from": inputs_from,
    }))
    .unwrap();
    let prepared = input.map(|bytes| {
        let file = s.mesh.dir.join("inputs").join(&key);
        std::fs::write(&file, bytes).unwrap();
        let arg = transfer::parse_input_arg(&format!("{}:in.bin", file.display())).unwrap();
        let p = transfer::prepare_inputs(&[arg]).unwrap();
        Arc::new(p)
    });
    if let Some(p) = &prepared {
        spec.inputs = Some(computemesh::artifacts::Digest::of_bytes(
            &p.manifest.to_canonical_json(),
        ));
    }

    // As a user's script does it: the same request id until it is confirmed.
    let submit = s.mesh.retry(&key, |mut c| {
        let (spec, key, prepared) = (spec.clone(), key.clone(), prepared.clone());
        async move {
            if let Some(p) = prepared {
                let mut conn = c.data_connector().connect().await?;
                transfer::upload_inputs(&mut conn, &p, &mut |_, _| {}).await?;
            }
            s.moment.notify_waiters();
            let r = c.submit_with_id(spec, Some(key)).await;
            s.moment.notify_waiters();
            r
        }
    });
    let id = match submit.await {
        Ok((id, n)) => {
            assert_eq!(n, tasks as usize, "{key}");
            id
        }
        Err(e) if end == End::DependencyFails && e.0.contains("without succeeding") => {
            s.refused.fetch_add(1, Ordering::Relaxed);
            return;
        }
        Err(e) => panic!("{key} was refused: {e}"),
    };
    let outputs = (1..=tasks)
        .filter(|i| end == End::Success || (end == End::TaskFails && *i != 2))
        .map(|i| (i, [before.clone(), line(i)].concat()))
        .collect();
    s.told.lock().unwrap().push(Told {
        key: key.clone(),
        id,
        tasks: tasks as usize,
        end,
        outputs,
        cancel_confirmed: false,
        durable: None,
    });
    if end == End::Cancelled {
        let slow_disk = s.slow_disk.notified();
        let _ = tokio::time::timeout(rng.ms(0, 6000), slow_disk).await;
        let cancel = s.mesh.retry(&key, |mut c| async move {
            let r = c.cancel(id).await;
            s.moment.notify_waiters();
            r
        });
        if let Err(e) = cancel.await {
            panic!("cancel of {key}: {e}");
        }
        let mut told = s.told.lock().unwrap();
        told.iter_mut()
            .find(|t| t.id == id)
            .unwrap()
            .cancel_confirmed = true;
    }
}

async fn outcome(c: &mut Client, id: JobId) -> anyhow::Result<(JobView, Outcome)> {
    let (v, tasks, truncated) = c.job_tasks(id, false, false, None).await?;
    assert!(!truncated);
    let tasks = tasks
        .into_iter()
        .map(|t| {
            let out = t.last.and_then(|r| r.outputs);
            (t.status, t.attempts, format!("{out:?}"))
        })
        .collect();
    let counts = [v.succeeded, v.failed, v.cancelled];
    let o = (counts, v.cancel_reason.clone(), tasks);
    Ok((v, o))
}

/// Compares every confirmed job with what a client was told before. Fails
/// when the connection does.
async fn check_told(s: &Shared, c: &mut Client) -> anyhow::Result<()> {
    let jobs: Vec<_> = {
        let told = s.told.lock().unwrap();
        let jobs = told
            .iter()
            .map(|t| (t.id, t.cancel_confirmed, t.durable.clone()));
        jobs.collect()
    };
    for (id, cancelled, before) in jobs {
        let (v, now) = match outcome(c, id).await {
            Err(e) if e.is::<ServerError>() => panic!("confirmed job {id} is gone: {e:#}"),
            r => r?,
        };
        assert!(!v.durable || v.finished, "{v:?}");
        assert!(!cancelled || v.finished, "cancel was lost: {v:?}");
        match before {
            Some(before) => {
                assert!(v.durable, "no longer durable: {v:?}");
                assert_eq!(now, before, "{} changed after it was durable", v.name);
            }
            None if v.durable => {
                let mut told = s.told.lock().unwrap();
                told.iter_mut().find(|t| t.id == id).unwrap().durable = Some(now);
                s.moment.notify_waiters();
            }
            None => {}
        }
    }
    Ok(())
}

/// Checks all jobs over and over until everything has settled.
async fn watch(s: Arc<Shared>) {
    let (mut left, mut since) = (usize::MAX, Instant::now());
    loop {
        let last = s.submitted.load(Ordering::Relaxed);
        let r = s.mesh.retry("watch", |mut c| {
            let s = s.clone();
            async move { check_told(&s, &mut c).await }
        });
        r.await.unwrap();
        let told = s.told.lock().unwrap().len();
        let now = s.unfinished();
        if last && now == 0 {
            s.settled.store(true, Ordering::Relaxed);
            return;
        }
        if now + 1_000_000 - told != left {
            (left, since) = (now + 1_000_000 - told, Instant::now());
        }
        assert!(since.elapsed() < STUCK, "{now} jobs make no progress");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[derive(Default, Debug)]
struct Faults {
    coordinator_kills: usize,
    /// Of these.
    while_disk_is_slow: usize,
    worker_kills: usize,
    both_killed: usize,
    evictions: usize,
    short_freezes: usize,
    coordinator_freezes: usize,
}

/// Kills and freezes programs until everything was submitted and nearly all
/// of it is done. All of them run again when it returns.
async fn chaos(s: Arc<Shared>, mut coord: Child, mut workers: Vec<Child>) -> (Child, Vec<Child>) {
    let mut rng = Rng::new(s.seed, 1 << 19);
    let mut n = Faults::default();
    // Workers that are frozen or not started again yet, and until when.
    let mut away: [Option<Instant>; WORKERS.len()] = [None; WORKERS.len()];
    let mut dead = [false; WORKERS.len()];
    let mut next = Instant::now() + Duration::from_millis(500);
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let stop = s.submitted.load(Ordering::Relaxed) && s.unfinished() <= 5;
        for i in 0..workers.len() {
            if away[i].is_some_and(|t| stop || Instant::now() >= t) {
                away[i] = None;
                if std::mem::take(&mut dead[i]) {
                    workers[i] = s.mesh.worker(i);
                } else {
                    signal(&workers[i], libc::SIGCONT);
                }
            }
        }
        if stop {
            eprintln!("{n:?}");
            return (coord, workers);
        }
        if Instant::now() < next {
            continue;
        }
        let i = rng.below(WORKERS.len() as u64) as usize;
        let what = rng.below(20);
        let pause = rng.ms(300, 2500);
        let long = rng.ms(0, 1500);
        let name = format!("worker {i}");
        match what {
            0..=5 => {
                n.coordinator_kills += 1;
                // Sometimes nothing can be saved for a while before it: what
                // was confirmed without being saved is then lost.
                let mut slow_disk = None;
                match rng.below(3) {
                    0 => {}
                    1 => {
                        // Within a few milliseconds of a request or an answer.
                        let moment = s.moment.notified();
                        let _ = tokio::time::timeout(Duration::from_secs(1), moment).await;
                        std::thread::sleep(Duration::from_micros(rng.below(4000)));
                    }
                    _ => {
                        n.while_disk_is_slow += 1;
                        slow_disk = Some(hold_write_lock(&s.mesh.dir));
                        s.slow_disk.notify_waiters();
                        tokio::time::sleep(rng.ms(600, 1500)).await;
                    }
                }
                kill(&mut coord, "coordinator").await;
                drop(slow_disk);
                tokio::time::sleep(long / 2).await;
                coord = s.mesh.coordinator();
            }
            6..=8 => {
                n.coordinator_freezes += 1;
                signal(&coord, libc::SIGSTOP);
                tokio::time::sleep(long * 2).await;
                signal(&coord, libc::SIGCONT);
            }
            _ if away[i].is_some() => {}
            9..=13 => {
                n.worker_kills += 1;
                kill(&mut workers[i], &name).await;
                (away[i], dead[i]) = (Some(Instant::now() + long), true);
            }
            14..=15 => {
                n.both_killed += 1;
                kill(&mut workers[i], &name).await;
                kill(&mut coord, "coordinator").await;
                (away[i], dead[i]) = (Some(Instant::now() + long), true);
                coord = s.mesh.coordinator();
            }
            // Longer than the heartbeat timeout: its tasks run elsewhere,
            // and it still has their first run when it wakes up.
            16..=17 => {
                n.evictions += 1;
                signal(&workers[i], libc::SIGSTOP);
                away[i] = Some(Instant::now() + Duration::from_millis(7000) + long);
            }
            _ => {
                n.short_freezes += 1;
                signal(&workers[i], libc::SIGSTOP);
                away[i] = Some(Instant::now() + long);
            }
        }
        next = Instant::now() + pause;
    }
}

/// Every job ended the way its kind says, with the right outputs.
async fn check_results(s: &Arc<Shared>) -> (usize, u64) {
    let told = std::mem::take(&mut *s.told.lock().unwrap());
    let told: Arc<Vec<Told>> = Arc::new(told);
    let parts = (0..SUBMITTERS).map(|p| {
        let (s, told) = (s.clone(), told.clone());
        tokio::spawn(async move {
            let (mut files, mut bytes) = (0, 0);
            let mut c = Client::connect(&s.mesh.addr, &s.mesh.fp, &s.mesh.admin)
                .await
                .unwrap();
            for t in told.iter().skip(p).step_by(SUBMITTERS) {
                let (v, now) = outcome(&mut c, t.id).await.unwrap();
                assert_eq!(v.name, t.key);
                assert_eq!(Some(&now), t.durable.as_ref(), "{} changed", t.key);
                let want = match t.end {
                    End::Success => [t.tasks, 0, 0],
                    End::TaskFails => [t.tasks - 1, 1, 0],
                    End::Cancelled | End::DependencyFails => [0, 0, t.tasks],
                };
                assert_eq!(now.0, want, "{:?} {now:?}", t.key);
                assert_eq!(
                    v.cancel_reason.is_some(),
                    t.end == End::DependencyFails,
                    "{v:?}"
                );
                let dir = s.mesh.dir.join("fetched").join(&t.key);
                let r = transfer::fetch_job(&mut c, t.id, &dir, None, false)
                    .await
                    .unwrap();
                assert_eq!(r.files, t.outputs.len(), "{}", t.key);
                for (i, want) in &t.outputs {
                    let got = std::fs::read(dir.join(i.to_string()).join("out.txt")).unwrap();
                    assert!(got == *want, "{} task {i}: wrong output", t.key);
                }
                files += r.files;
                bytes += r.bytes;
            }
            (files, bytes)
        })
    });
    let (mut files, mut bytes) = (0, 0);
    for p in parts.collect::<Vec<_>>() {
        let (f, b) = p.await.unwrap();
        files += f;
        bytes += b;
    }
    // Neither a job nobody was told about, nor a refused one that ran.
    let db = rusqlite::Connection::open(s.mesh.dir.join("coord/state.db")).unwrap();
    let one = |q: &str| db.query_row(q, [], |r| r.get::<_, String>(0)).unwrap();
    assert_eq!(one("PRAGMA integrity_check"), "ok");
    assert_eq!(
        one("SELECT CAST(count(*) AS TEXT) FROM jobs"),
        told.len().to_string()
    );
    // How often tasks ran, against how often they had to.
    let (mut ran, mut needed) = (0, 0);
    let known: BTreeMap<&str, &Told> = told.iter().map(|t| (t.key.as_str(), t)).collect();
    for f in std::fs::read_dir(s.mesh.dir.join("runs")).unwrap() {
        let f = f.unwrap();
        let name = f.file_name().into_string().unwrap();
        let key = name.rsplit_once('.').unwrap().0;
        let t = known.get(key).unwrap_or_else(|| panic!("{key} ran"));
        assert_ne!(t.end, End::DependencyFails, "{key} ran");
        ran += std::fs::read_to_string(f.path()).unwrap().lines().count();
    }
    for t in told.iter() {
        for (status, attempts, _) in &t.durable.as_ref().unwrap().2 {
            // `attempts` counts the failed ones.
            needed += *attempts as usize + usize::from(*status == TaskStatus::Succeeded);
        }
    }
    eprintln!("{ran} task runs, {needed} of them recorded as a result");
    (files, bytes)
}

/// No slot stays taken and no workspace stays behind.
async fn check_idle(s: &Shared, coord: &mut Child, all: &mut [Child]) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        assert_runs(coord, "coordinator");
        for (i, w) in all.iter_mut().enumerate() {
            assert_runs(w, &format!("worker {i}"));
        }
        let r = s
            .mesh
            .retry("idle", |mut c| async move { c.status().await });
        let (workers, ..) = r.await.unwrap();
        let busy: Vec<_> = workers
            .iter()
            .filter(|w| w.busy_slots != 0 || w.running != 0 || w.reserved_mem_mb != 0)
            .collect();
        let left: Vec<_> = (0..WORKERS.len())
            .filter_map(|i| {
                let d = s.mesh.dir.join(format!("w{i}/workspaces"));
                std::fs::read_dir(d).ok()
            })
            .flatten()
            .map(|e| e.unwrap().path())
            .collect();
        if workers.len() == WORKERS.len() && busy.is_empty() && left.is_empty() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{} workers; busy: {busy:?}; left behind: {left:?}",
            workers.len()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn setting(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_keep_every_promise_while_programs_are_killed_and_frozen() {
    let jobs: usize = setting("CMESH_SOAK_JOBS").map_or(60, |n| n.parse().unwrap());
    let seed: u64 = setting("CMESH_SOAK_SEED").map_or(1, |n| n.parse().unwrap());
    let tmp = tempfile::tempdir().unwrap();
    let dir = setting("CMESH_SOAK_DIR").map_or(tmp.path().to_path_buf(), PathBuf::from);
    for d in ["logs", "runs", "inputs"] {
        std::fs::create_dir_all(dir.join(d)).unwrap();
    }
    let start = Instant::now();
    let mesh = Mesh::new(&dir).await;
    let coord = mesh.coordinator();
    let workers = (0..WORKERS.len()).map(|i| mesh.worker(i)).collect();
    let s = Arc::new(Shared {
        mesh,
        seed,
        told: Mutex::default(),
        refused: AtomicUsize::new(0),
        submitted: AtomicBool::new(false),
        settled: AtomicBool::new(false),
        moment: Notify::new(),
        slow_disk: Notify::new(),
    });

    let next = Arc::new(AtomicUsize::new(0));
    let submitters: Vec<_> = (0..SUBMITTERS)
        .map(|_| {
            let (s, next) = (s.clone(), next.clone());
            async move {
                loop {
                    let n = next.fetch_add(1, Ordering::Relaxed);
                    if n >= jobs {
                        return;
                    }
                    while s.unfinished() >= BACKLOG {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    one_job(&s, n).await;
                }
            }
        })
        .collect();
    let submit_all = async {
        let mut set = tokio::task::JoinSet::new();
        for f in submitters {
            set.spawn(f);
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
        s.submitted.store(true, Ordering::Relaxed);
    };
    // Any of them panicking ends the test at once.
    let faults = tokio::spawn(chaos(s.clone(), coord, workers));
    let watching = tokio::spawn(watch(s.clone()));
    let ((), (mut coord, mut workers), ()) = tokio::try_join!(
        async {
            submit_all.await;
            Ok(())
        },
        faults,
        watching
    )
    .unwrap();
    assert!(s.settled.load(Ordering::Relaxed));
    let took = start.elapsed();
    check_idle(&s, &mut coord, &mut workers).await;

    // Everything is as reported after one more kill, too.
    kill(&mut coord, "coordinator").await;
    let mut coord = s.mesh.coordinator();
    let r = s.mesh.retry("restart", |mut c| {
        let s = s.clone();
        async move { check_told(&s, &mut c).await }
    });
    r.await.unwrap();
    let told = s.told.lock().unwrap().len();
    let refused = s.refused.load(Ordering::Relaxed);
    assert_eq!(told + refused, jobs);
    let (files, bytes) = check_results(&s).await;
    check_idle(&s, &mut coord, &mut workers).await;
    kill(&mut coord, "coordinator").await;
    for (i, w) in workers.iter_mut().enumerate() {
        kill(w, &format!("worker {i}")).await;
    }
    for l in std::fs::read_dir(dir.join("logs")).unwrap() {
        let l = l.unwrap().path();
        let text = std::fs::read_to_string(&l).unwrap();
        assert!(!text.contains("panicked at"), "see {}", l.display());
    }
    eprintln!(
        "seed {seed}: {told} jobs in {:.0} s, {refused} refused, {files} outputs with {bytes} bytes",
        took.as_secs_f64()
    );
}
