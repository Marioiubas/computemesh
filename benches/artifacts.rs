//! Benchmarks of the 1.1 artifact pipeline: content-addressed store, hub on
//! the coordinator, data connections over TLS, worker staging and output
//! collection.
//!
//! Everything runs on **localhost in one process** (coordinator, workers and
//! client share the CPUs and the disk). The numbers measure protocol and
//! storage overhead, **not network speed**, and say nothing about a speed-up
//! across machines.
//!
//! ```text
//! cargo bench --bench artifacts                     # every section, 3 runs each
//! cargo bench --bench artifacts -- store hub        # only some sections
//! CMESH_BENCH_RUNS=5 cargo bench --bench artifacts
//! ```
//!
//! Sections: `store` (ingest/hash/verify), `hub` (TLS upload/download and
//! peak RSS), `dedup` (bytes re-sent on resubmit), `e2e` (cold vs warm worker
//! cache, fetch), `resume` (interrupted upload). Test data is generated on
//! the fly in a temporary directory (`$TMPDIR`) and deleted afterwards; the
//! largest section needs about 3 GiB of free disk.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use computemesh::artifacts::{hash_reader, BlobStore, Digest, StoreConfig};
use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::hub::Hub;
use computemesh::protocol::{JobId, JobSpec, JobView, NodeInfo};
use computemesh::transfer::{self, InputArg};
use computemesh::worker::{self, WorkerConfig};
use tokio::task::JoinHandle;

const MIB: u64 = 1024 * 1024;

// ------------------------------------------------------------------ helpers

fn runs() -> usize {
    std::env::var("CMESH_BENCH_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3)
        .max(1)
}

/// (median, min, max).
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

fn fmt_stats(xs: Vec<f64>, decimals: usize) -> String {
    let (m, lo, hi) = stats(xs);
    format!("{m:.decimals$} | {lo:.decimals$} .. {hi:.decimals$}")
}

/// MB/s with MB = 10^6 bytes.
fn mbps(bytes: u64, d: Duration) -> f64 {
    bytes as f64 / 1e6 / d.as_secs_f64()
}

fn size_label(n: u64) -> String {
    if n >= 1024 * MIB {
        format!("{} GiB", n / (1024 * MIB))
    } else {
        format!("{} MiB", n / MIB)
    }
}

/// Peak resident set size of this process so far, from `getrusage`
/// (`ru_maxrss` is bytes on macOS, KiB on Linux and the BSDs).
#[cfg(unix)]
fn max_rss_bytes() -> Option<u64> {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `ru` is a valid, writable rusage struct.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) } != 0 {
        return None;
    }
    let v = ru.ru_maxrss as u64;
    Some(if cfg!(target_os = "macos") {
        v
    } else {
        v * 1024
    })
}

#[cfg(not(unix))]
fn max_rss_bytes() -> Option<u64> {
    None
}

/// Writes `size` deterministic pseudo-random bytes (xorshift64, different
/// for every `seed`) without holding more than 1 MiB in memory.
fn write_random(path: &Path, size: u64, seed: u64) -> io::Result<()> {
    let mut f = io::BufWriter::with_capacity(MIB as usize, File::create(path)?);
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut buf = vec![0u8; MIB as usize];
    let mut left = size;
    while left > 0 {
        for w in buf.as_chunks_mut::<8>().0 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            *w = x.to_le_bytes();
        }
        let n = left.min(buf.len() as u64) as usize;
        f.write_all(&buf[..n])?;
        left -= n as u64;
    }
    f.flush()
}

fn bench_store_config() -> StoreConfig {
    // Production defaults (durable: fsync before publish), with room for
    // the largest blob of these benchmarks.
    StoreConfig::default()
}

// --------------------------------------------------------------------- mesh

struct Mesh {
    hub: std::sync::Arc<Hub>,
    client: Client,
    handles: Vec<JoinHandle<anyhow::Result<()>>>,
    _worker_dirs: Vec<tempfile::TempDir>,
    _dir: tempfile::TempDir,
}

impl Drop for Mesh {
    fn drop(&mut self) {
        for h in &self.handles {
            h.abort();
        }
    }
}

/// A coordinator with production defaults (durable store, SQLite state) in
/// a fresh temporary directory, plus `workers` 1.1 workers with `slots`
/// slots and a fresh, empty artifact cache each.
async fn mesh(workers: usize, slots: u32) -> Mesh {
    let dir = tempfile::tempdir().expect("temp dir");
    let coord = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(dir.path()))
        .await
        .expect("coordinator binds");
    let addr = coord.local_addr().to_string();
    let fp = coord.fingerprint().to_string();
    let creds = coord.credentials().clone();
    let hub = coord.hub();
    let mut handles = vec![tokio::spawn(coord.run())];
    let mut worker_dirs = Vec::new();
    for i in 0..workers {
        let wdir = tempfile::tempdir().expect("worker dir");
        let info = NodeInfo {
            name: format!("bench-{i}"),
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
            tiers: None,
        };
        let mut cfg = WorkerConfig::new(&addr, &fp, &creds.worker_token, info);
        cfg.state_dir = Some(wdir.path().to_path_buf());
        handles.push(tokio::spawn(worker::run(cfg)));
        worker_dirs.push(wdir);
    }
    let mut client = Client::connect(&addr, &fp, &creds.admin_token)
        .await
        .expect("client connects");
    let deadline = Instant::now() + Duration::from_secs(10);
    while client.status().await.expect("status").0.len() < workers {
        assert!(Instant::now() < deadline, "workers did not connect");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Mesh {
        hub,
        client,
        handles,
        _worker_dirs: worker_dirs,
        _dir: dir,
    }
}

fn job(command: &str, tasks: i64, inputs: Option<Digest>, collect: &[&str]) -> JobSpec {
    JobSpec {
        name: "bench".into(),
        command: command.into(),
        start: 1,
        end: tasks,
        step: 1,
        cpus: 1,
        min_mem_mb: 0,
        mem_mb: 0,
        require_tags: vec![],
        max_attempts: 1,
        timeout_secs: Some(600),
        cwd: None,
        env: vec![],
        inputs,
        collect: collect.iter().map(|s| s.to_string()).collect(),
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

async fn wait_durable(c: &mut Client, id: JobId) -> JobView {
    let deadline = Instant::now() + Duration::from_secs(600);
    loop {
        let v = c.job(id).await.expect("job query");
        if v.finished && v.durable {
            return v;
        }
        assert!(Instant::now() < deadline, "job never finished: {v:?}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// `cmesh submit --input` minus the CLI: hash, then upload what the hub
/// lacks. Returns (report, hash time, upload time).
async fn hash_and_upload(
    c: &Client,
    inputs: &[InputArg],
) -> (transfer::UploadReport, Duration, Duration) {
    let inputs = inputs.to_vec();
    let t = Instant::now();
    let prepared = tokio::task::spawn_blocking(move || transfer::prepare_inputs(&inputs))
        .await
        .unwrap()
        .expect("prepare inputs");
    let hashed = t.elapsed();
    let t = Instant::now();
    let mut conn = c.data_connector().connect().await.expect("data connection");
    let r = transfer::upload_inputs(&mut conn, &prepared, &mut |_, _| {})
        .await
        .expect("upload");
    (r, hashed, t.elapsed())
}

fn input(path: &Path, dest: &str) -> InputArg {
    transfer::parse_input_arg(&format!("{}:{dest}", path.display())).expect("input arg")
}

fn hub_uploaded(h: &Hub) -> u64 {
    h.stats().expect("hub stats").uploaded_bytes
}

fn hub_downloaded(h: &Hub) -> u64 {
    h.stats().expect("hub stats").downloaded_bytes
}

// -------------------------------------------------------------- 1. store

fn bench_store(data: &Path) {
    println!("## 1. Store: hash, ingest, verify (BlobStore, local disk)\n");
    println!(
        "`hash` = `hash_reader` over the file (read + SHA-256). `ingest` = `put_file` into an \
         empty store (read, hash, write temp, fsync, rename, index). `verify` = `verify` \
         (re-read + re-hash the stored blob). Source files were just written, so they are \
         likely in the page cache. MB/s = 10^6 bytes/s; median | min .. max of {} runs.\n",
        runs()
    );
    println!("| size | hash MB/s | range | ingest MB/s | range | verify MB/s | range |");
    println!("|---:|---:|---:|---:|---:|---:|---:|");
    for size in [MIB, 100 * MIB, 1024 * MIB] {
        let src = data.join(format!("store-{size}.bin"));
        write_random(&src, size, size).expect("write test data");
        let (mut h, mut ing, mut ver) = (Vec::new(), Vec::new(), Vec::new());
        for _ in 0..runs() {
            let t = Instant::now();
            let (d0, n) = hash_reader(File::open(&src).unwrap()).unwrap();
            h.push(mbps(n, t.elapsed()));

            let root = tempfile::tempdir_in(data).unwrap();
            let store = BlobStore::open_dir(root.path().join("artifacts"), bench_store_config())
                .expect("open store");
            let t = Instant::now();
            let (d, n) = store.put_file(&src).expect("ingest");
            ing.push(mbps(n, t.elapsed()));
            assert_eq!((d, n), (d0, size));

            let t = Instant::now();
            assert!(store.verify(&d).expect("verify"), "blob verifies");
            ver.push(mbps(size, t.elapsed()));
        }
        fs::remove_file(&src).unwrap();
        println!(
            "| {} | {} | {} | {} |",
            size_label(size),
            fmt_stats(h, 0),
            fmt_stats(ing, 0),
            fmt_stats(ver, 0)
        );
    }
    println!();
}

// ---------------------------------------------------------------- 2. hub

async fn bench_hub(data: &Path) {
    println!("## 2. Hub over TLS: upload and download (cold), peak RSS\n");
    println!(
        "Fresh coordinator per run (production defaults: durable store, SQLite). Upload = \
         `transfer::upload_inputs` of one file the hub lacks (missing query + streamed \
         put + manifest), hashing excluded. The blob is then pinned by submitting a job \
         that uses it (no workers, so it never runs), and downloaded with \
         `transfer::download_into_store` into an empty local store (the worker path: \
         write, hash, fsync, publish). Client and coordinator are the same process. Peak \
         RSS is `getrusage` `ru_maxrss` of the whole process after all runs of that size \
         (a high-water mark: it never goes down; sizes run smallest first). \
         MB/s = 10^6 bytes/s; median | min .. max of {} runs.\n",
        runs()
    );
    println!("| size | upload MB/s | range | download MB/s | range | peak RSS after |");
    println!("|---:|---:|---:|---:|---:|---:|");
    if let Some(r) = max_rss_bytes() {
        println!("| (before) | | | | | {:.1} MiB |", r as f64 / MIB as f64);
    }
    for size in [10 * MIB, 100 * MIB, 1024 * MIB] {
        let src = data.join(format!("hub-{size}.bin"));
        write_random(&src, size, size + 1).expect("write test data");
        let (mut up, mut down) = (Vec::new(), Vec::new());
        for _ in 0..runs() {
            let mut m = mesh(0, 1).await;
            let before = hub_uploaded(&m.hub);
            let (r, _hashed, t_up) = hash_and_upload(&m.client, &[input(&src, "blob.bin")]).await;
            assert_eq!(r.uploaded_bytes, size);
            assert!(hub_uploaded(&m.hub) - before >= size);
            up.push(mbps(size, t_up));

            m.client
                .submit(job("true", 1, Some(r.manifest), &[]))
                .await
                .expect("submit pins the inputs");
            let digest = {
                let f = File::open(&src).unwrap();
                hash_reader(f).unwrap().0
            };
            let local = tempfile::tempdir_in(data).unwrap();
            let store = BlobStore::open_dir(local.path().join("artifacts"), bench_store_config())
                .expect("open store");
            let connector = m.client.data_connector();
            let t = Instant::now();
            let mut conn = connector.connect().await.expect("data connection");
            let n = transfer::download_into_store(
                &mut conn, &connector, &store, digest, false, "bench",
            )
            .await
            .expect("download");
            down.push(mbps(size, t.elapsed()));
            assert_eq!(n, size);
            drop(conn);
            drop(m);
        }
        fs::remove_file(&src).unwrap();
        let rss = max_rss_bytes()
            .map(|r| format!("{:.1} MiB", r as f64 / MIB as f64))
            .unwrap_or_else(|| "n/a".into());
        println!(
            "| {} | {} | {} | {rss} |",
            size_label(size),
            fmt_stats(up, 0),
            fmt_stats(down, 0)
        );
    }
    println!();
}

// -------------------------------------------------------------- 3. dedup

/// Per step: client bytes sent, hub bytes received, hash ms, upload ms.
type DedupRow = (Vec<u64>, Vec<u64>, Vec<f64>, Vec<f64>);

async fn bench_dedup(data: &Path) {
    println!("## 3. Deduplication: bytes uploaded on resubmit\n");
    println!(
        "Fresh coordinator per run; each step hashes the inputs and uploads what the hub \
         lacks (`prepare_inputs` + `upload_inputs`, as `cmesh submit --input`), then submits \
         a job using them. `client` = blob bytes the client sent (manifest excluded); \
         `hub` = bytes the hub received (manifest included). Times are median of {} runs.\n",
        runs()
    );
    let tree = data.join("dedup-tree");
    let big = data.join("dedup-big.bin");
    let steps = [
        "50 files x 2 MiB, first submit",
        "same 50 files, resubmit unchanged",
        "1 of the 50 files rewritten",
        "one 100 MiB file, first submit",
        "same 100 MiB file with 1 byte changed",
    ];
    let mut rows: Vec<DedupRow> = vec![(vec![], vec![], vec![], vec![]); steps.len()];
    for _ in 0..runs() {
        let _ = fs::remove_dir_all(&tree);
        fs::create_dir_all(&tree).unwrap();
        for i in 0..50u64 {
            write_random(&tree.join(format!("f{i:02}.bin")), 2 * MIB, 1000 + i).unwrap();
        }
        write_random(&big, 100 * MIB, 77).unwrap();
        let mut m = mesh(0, 1).await;
        for (k, row) in rows.iter_mut().enumerate() {
            match k {
                2 => write_random(&tree.join("f17.bin"), 2 * MIB, 99_999).unwrap(),
                4 => {
                    let mut bytes = fs::read(&big).unwrap();
                    bytes[50 * MIB as usize] ^= 0xFF;
                    fs::write(&big, bytes).unwrap();
                }
                _ => {}
            }
            let inputs = if k < 3 {
                vec![input(&tree, "tree")]
            } else {
                vec![input(&big, "big.bin")]
            };
            let before = hub_uploaded(&m.hub);
            let (r, hashed, uploaded) = hash_and_upload(&m.client, &inputs).await;
            row.0.push(r.uploaded_bytes);
            row.1.push(hub_uploaded(&m.hub) - before);
            row.2.push(hashed.as_secs_f64() * 1e3);
            row.3.push(uploaded.as_secs_f64() * 1e3);
            m.client
                .submit(job("true", 1, Some(r.manifest), &[]))
                .await
                .expect("submit");
        }
    }
    let _ = fs::remove_dir_all(&tree);
    let _ = fs::remove_file(&big);
    println!("| step | client bytes sent | hub bytes received | hash ms | upload ms |");
    println!("|---|---:|---:|---:|---:|");
    for (name, (client, hub, h, u)) in steps.iter().zip(rows) {
        let same = |v: &[u64]| {
            if v.iter().all(|x| *x == v[0]) {
                format!("{}", v[0])
            } else {
                format!("{v:?}")
            }
        };
        println!(
            "| {name} | {} | {} | {:.0} | {:.0} |",
            same(&client),
            same(&hub),
            stats(h).0,
            stats(u).0
        );
    }
    println!();
}

// ---------------------------------------------------------------- 4. e2e

const E2E_TASKS: i64 = 16;
const E2E_WORKERS: usize = 2;
const E2E_SLOTS: u32 = 4;
const E2E_INPUT: u64 = 20 * MIB;
/// Reads the whole 20 MiB input (cksum), then writes a 1 MiB output that is
/// different for every task (8-byte index header + 1 MiB - 8 of input).
const E2E_CMD: &str = "cksum data.bin > /dev/null && mkdir -p out && \
                       { printf '%08d' {i}; head -c 1048568 data.bin; } > out/frame_{i}.bin";

async fn bench_e2e(data: &Path) {
    println!("## 4. End to end: cold vs warm worker cache, fetch\n");
    println!(
        "{E2E_TASKS} tasks on {E2E_WORKERS} in-process workers x {E2E_SLOTS} slots, fresh \
         coordinator and empty worker caches per run. Every task gets the same 20 MiB input \
         (`data.bin`) staged into its own workspace, reads all of it (`cksum`) and writes a \
         1 MiB output collected with `out/*.bin`. Cold = first job (each worker downloads \
         the input). Warm = second job, same inputs, same workers (cache hit). Job time = \
         submit until finished and durable, with inputs already uploaded. Fetch = \
         `transfer::fetch_job` of the cold job's {E2E_TASKS} outputs into an empty directory. \
         Median | min .. max of {} runs.\n",
        runs()
    );
    let src = data.join("e2e-data.bin");
    write_random(&src, E2E_INPUT, 2024).unwrap();
    let (mut up, mut cold, mut warm, mut fetch) = (vec![], vec![], vec![], vec![]);
    let (mut cold_dl, mut warm_dl, mut reup, mut fetched) = (vec![], vec![], vec![], vec![]);
    for _ in 0..runs() {
        let mut m = mesh(E2E_WORKERS, E2E_SLOTS).await;
        let (r, _, t_up) = hash_and_upload(&m.client, &[input(&src, "data.bin")]).await;
        up.push(t_up.as_secs_f64() * 1e3);

        let d0 = hub_downloaded(&m.hub);
        let t = Instant::now();
        let (id1, _) = m
            .client
            .submit(job(E2E_CMD, E2E_TASKS, Some(r.manifest), &["out/*.bin"]))
            .await
            .expect("submit cold");
        let v = wait_durable(&mut m.client, id1).await;
        cold.push(t.elapsed().as_secs_f64() * 1e3);
        assert_eq!(v.succeeded as i64, E2E_TASKS, "cold job: {v:?}");
        let d1 = hub_downloaded(&m.hub);
        cold_dl.push(d1 - d0);

        let (r2, _, _) = hash_and_upload(&m.client, &[input(&src, "data.bin")]).await;
        reup.push(r2.uploaded_bytes);
        let t = Instant::now();
        let (id2, _) = m
            .client
            .submit(job(E2E_CMD, E2E_TASKS, Some(r2.manifest), &["out/*.bin"]))
            .await
            .expect("submit warm");
        let v = wait_durable(&mut m.client, id2).await;
        warm.push(t.elapsed().as_secs_f64() * 1e3);
        assert_eq!(v.succeeded as i64, E2E_TASKS, "warm job: {v:?}");
        warm_dl.push(hub_downloaded(&m.hub) - d1);

        let out = tempfile::tempdir_in(data).unwrap();
        let t = Instant::now();
        let f = transfer::fetch_job(&mut m.client, id1, &out.path().join("o"), None, false)
            .await
            .expect("fetch");
        fetch.push(t.elapsed().as_secs_f64() * 1e3);
        assert_eq!(f.files as i64, E2E_TASKS);
        fetched.push(f.bytes);
    }
    fs::remove_file(&src).unwrap();
    let fmt_u = |v: &[u64]| {
        if v.iter().all(|x| *x == v[0]) {
            format!("{}", v[0])
        } else {
            format!("{v:?}")
        }
    };
    println!("| measurement | median ms | range ms |");
    println!("|---|---:|---:|");
    println!("| upload 20 MiB input (hub cold) | {} |", fmt_stats(up, 1));
    println!("| job, cold worker caches | {} |", fmt_stats(cold, 1));
    println!("| job, warm worker caches | {} |", fmt_stats(warm, 1));
    println!("| fetch 16 x 1 MiB outputs | {} |", fmt_stats(fetch, 1));
    println!();
    println!(
        "Bytes the hub sent to workers: cold job {}, warm job {}. Bytes re-uploaded for the \
         warm job: {}. Bytes fetched: {}.\n",
        fmt_u(&cold_dl),
        fmt_u(&warm_dl),
        fmt_u(&reup),
        fmt_u(&fetched)
    );
}

// ------------------------------------------------------------- 5. resume

/// A reader that ends after `limit` bytes, as if the network dropped there.
struct Cut<R> {
    inner: R,
    left: u64,
}

impl<R: Read> Read for Cut<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.left == 0 {
            return Ok(0);
        }
        let n = (buf.len() as u64).min(self.left) as usize;
        let k = self.inner.read(&mut buf[..n])?;
        self.left -= k as u64;
        Ok(k)
    }
}

async fn bench_resume(data: &Path) {
    const SIZE: u64 = 100 * MIB;
    println!("## 5. Interrupted upload, then resume\n");
    println!(
        "One {} blob uploaded with `DataConn::put`; the first attempt's source stops after \
         half the bytes and the connection is dropped (the hub keeps the partial upload). A \
         new connection re-sends `put_blob`; the hub answers with the offset it already has \
         and only the rest is sent. `immediate` resumes at once; `after 1 s` waits a second \
         first, so the hub has certainly processed everything the first connection \
         delivered. Fresh coordinator per run; {} runs per mode.\n",
        size_label(SIZE),
        runs()
    );
    let src = data.join("resume.bin");
    write_random(&src, SIZE, 4242).unwrap();
    let digest = hash_reader(File::open(&src).unwrap()).unwrap().0;
    println!(
        "| mode | run | sent before abort | hub resume offset | sent on resume | bytes sent twice | \
         hub received in total | resume ms |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---:|");
    for (mode, pause) in [("immediate", 0u64), ("after 1 s", 1000)] {
        for run in 1..=runs() {
            let m = mesh(0, 1).await;
            let connector = m.client.data_connector();
            let half = SIZE / 2;
            let mut conn = connector.connect().await.unwrap();
            let mut first = 0u64;
            let p = src.clone();
            let open = move |offset: u64| -> io::Result<Box<dyn Read + Send>> {
                use std::io::{Seek, SeekFrom};
                let mut f = File::open(&p)?;
                f.seek(SeekFrom::Start(offset))?;
                Ok(Box::new(Cut {
                    inner: f,
                    left: half.saturating_sub(offset),
                }))
            };
            let e = conn
                .put(digest, SIZE, false, open, &mut |n| first += n)
                .await
                .expect_err("first attempt is cut off");
            assert!(format!("{e:#}").contains("ended"), "{e:#}");
            drop(conn);
            tokio::time::sleep(Duration::from_millis(pause)).await;

            let p = src.clone();
            let open = move |offset: u64| -> io::Result<Box<dyn Read + Send>> {
                use std::io::{Seek, SeekFrom};
                let mut f = File::open(&p)?;
                f.seek(SeekFrom::Start(offset))?;
                Ok(Box::new(f))
            };
            let t = Instant::now();
            let mut conn = connector.connect().await.unwrap();
            let out = conn
                .put(digest, SIZE, false, open, &mut |_| {})
                .await
                .expect("resumed upload");
            let ms = t.elapsed().as_secs_f64() * 1e3;
            assert!(m.hub.store.has(&digest).unwrap(), "blob published");
            let offset = SIZE - out.sent;
            let twice = (first + out.sent).saturating_sub(SIZE);
            println!(
                "| {mode} | {run} | {first} | {offset} | {} | {twice} | {} | {ms:.0} |",
                out.sent,
                hub_uploaded(&m.hub)
            );
        }
    }
    fs::remove_file(&src).unwrap();
    println!();
}

// --------------------------------------------------------------------- main

fn env_line(cmd: &str, args: &[&str]) -> Option<String> {
    let o = std::process::Command::new(cmd).args(args).output().ok()?;
    o.status
        .success()
        .then(|| String::from_utf8_lossy(&o.stdout).trim().to_string())
}

async fn bench(filters: Vec<String>) {
    println!(
        "# ComputeMesh 1.1 artifact pipeline benchmark ({} build)\n",
        if cfg!(debug_assertions) {
            "DEBUG, numbers are meaningless"
        } else {
            "optimized"
        }
    );
    println!(
        "Localhost only, one process: this measures protocol and storage overhead, not \
         network speed, and shows no multi-machine speed-up.\n"
    );
    if let Some(l) = env_line("uptime", &[]) {
        println!("Machine load at start: `{l}`\n");
    }
    let data = tempfile::tempdir().expect("temp dir");
    let base: PathBuf = data.path().to_path_buf();
    let on = |s: &str| filters.is_empty() || filters.iter().any(|f| s.contains(f.as_str()));
    if on("store") {
        bench_store(&base);
    }
    if on("hub") {
        bench_hub(&base).await;
    }
    if on("dedup") {
        bench_dedup(&base).await;
    }
    if on("e2e") {
        bench_e2e(&base).await;
    }
    if on("resume") {
        bench_resume(&base).await;
    }
}

fn main() {
    if cfg!(windows) {
        eprintln!("artifacts bench skipped: tasks run through `sh -c` (Unix only)");
        return;
    }
    let filters: Vec<String> = std::env::args()
        .skip(1)
        .filter(|a| !a.starts_with('-'))
        .collect();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(bench(filters));
}
