//! CM13-04: service restart accounting across real coordinator crashes.
//!
//! The coordinator is the real `cmesh` binary, killed with SIGKILL, so
//! nothing queued for storage survives (an in-process abort would let the
//! storage thread drain its queue). Workers run in-process and reconnect.
//! See docs/design/cm13-04-service-start-durability.md.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{JobId, JobSpec, NodeInfo, ServiceSpec};
use computemesh::worker::{self, WorkerConfig};
use tokio::process::{Child, Command};

fn node(name: &str, slots: u32) -> NodeInfo {
    NodeInfo {
        name: name.into(),
        os: "test".into(),
        arch: "test".into(),
        cpus: slots,
        slots,
        mem_mb: 4096,
        tags: vec![],
        features: vec![],
        gpus: vec![],
        cpu_model: None,
        broker: None,
        tiers: None,
    }
}

struct Mesh {
    dir: PathBuf,
    addr: String,
    fp: String,
    admin: String,
    worker_token: String,
}

impl Mesh {
    /// Creates the state (identity, credentials) in-process, then frees the
    /// address for the binary.
    async fn new(dir: &Path) -> Self {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr = format!("127.0.0.1:{port}");
        let c = Coordinator::bind(&addr, CoordinatorConfig::new(dir))
            .await
            .unwrap();
        let m = Mesh {
            dir: dir.to_path_buf(),
            addr,
            fp: c.fingerprint().to_string(),
            admin: c.credentials().admin_token.clone(),
            worker_token: c.credentials().worker_token.clone(),
        };
        drop(c);
        m
    }

    async fn coordinator(&self) -> Child {
        let child = Command::new(env!("CARGO_BIN_EXE_cmesh"))
            .args(["coordinator", "--listen", &self.addr, "--state-dir"])
            .arg(&self.dir)
            .args(["--durable-fsync", "--heartbeat-timeout", "5"])
            .env("CMESH_LOG", "off")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while tokio::net::TcpStream::connect(&self.addr).await.is_err() {
            assert!(Instant::now() < deadline, "coordinator never listened");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        child
    }

    async fn client(&self) -> Client {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match Client::connect(&self.addr, &self.fp, &self.admin).await {
                Ok(c) => return c,
                Err(e) => assert!(Instant::now() < deadline, "{e:#}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn worker(&self, info: NodeInfo) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        let mut cfg = WorkerConfig::new(self.addr.clone(), &self.fp, &self.worker_token, info);
        cfg.heartbeat = Duration::from_millis(100);
        tokio::spawn(worker::run(cfg))
    }
}

async fn crash(mut c: Child) {
    c.start_kill().unwrap(); // SIGKILL
    let _ = c.wait().await;
}

fn starts(file: &Path) -> usize {
    std::fs::read_to_string(file).map_or(0, |s| s.lines().count())
}

/// Waits until the replica has started `n` times and is running, then
/// returns the reported `restarts`.
async fn restarts_after(c: &mut Client, id: JobId, marker: &Path, n: usize) -> u32 {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if starts(marker) >= n {
            if let Ok(v) = c.job(id).await {
                if v.running == 1 {
                    // Give a duplicate start the chance to show.
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                    assert_eq!(starts(marker), n, "more starts than dispatches");
                    return c.job(id).await.unwrap().restarts;
                }
            }
        }
        assert!(Instant::now() < deadline, "{n} starts never happened");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Holds SQLite's write lock on the coordinator's database until dropped.
fn hold_write_lock(dir: &Path) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
    let db = dir.join("state.db");
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let t = std::thread::spawn(move || {
        let c = rusqlite::Connection::open(db).unwrap();
        c.busy_timeout(Duration::from_secs(10)).unwrap();
        c.execute_batch("BEGIN EXCLUSIVE").unwrap();
        locked_tx.send(()).unwrap();
        let _ = release_rx.recv();
        c.execute_batch("ROLLBACK").unwrap();
    });
    locked_rx.recv().unwrap();
    (release_tx, t)
}

/// The reviewer's CM13-04 sequence, then crashes after the start record
/// committed, twice: `restarts` is exactly `starts - 1` each time.
#[tokio::test(flavor = "multi_thread")]
async fn service_restarts_stay_consistent_across_coordinator_crashes() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("state");
    let marker = tmp.path().join("starts");
    let m = Mesh::new(&dir).await;
    let coord = m.coordinator().await;
    let _small = m.worker(node("small", 1));
    let mut c = m.client().await;
    let spec = JobSpec {
        name: "svc".into(),
        command: format!("echo $$ >> {}; exec sleep 1000", marker.display()),
        start: 0,
        end: 0,
        step: 1,
        cpus: 2,
        max_attempts: 1,
        service: Some(ServiceSpec {
            port: false,
            health: None,
            max_backoff_secs: 1,
        }),
        min_mem_mb: 0,
        mem_mb: 0,
        require_tags: vec![],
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
        isolation: Default::default(),
        broker: None,
        workspace_copy: None,
    };
    // Pending: the only worker has 1 slot.
    let (id, _) = c.submit(spec).await.unwrap();

    // 1. Crash before the start record commits: nothing started, nothing
    //    counted, and after recovery the replica starts once.
    let (release, lock) = hold_write_lock(&dir);
    let _big = m.worker(node("big", 2));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(starts(&marker), 0, "started before its record committed");
    crash(coord).await;
    drop(release);
    lock.join().unwrap();
    let coord = m.coordinator().await;
    let mut c = m.client().await;
    assert_eq!(restarts_after(&mut c, id, &marker, 1).await, 0);

    // 2. Crash after it committed, while the replica runs: one restart.
    crash(coord).await;
    let coord = m.coordinator().await;
    let mut c = m.client().await;
    assert_eq!(restarts_after(&mut c, id, &marker, 2).await, 1);

    // 3. Repeated recovery.
    crash(coord).await;
    let mut coord = m.coordinator().await;
    let mut c = m.client().await;
    assert_eq!(restarts_after(&mut c, id, &marker, 3).await, 2);

    c.cancel(id).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !c.job(id).await.unwrap().finished {
        assert!(Instant::now() < deadline, "service never stopped");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = coord.start_kill();
    let _ = coord.wait().await;
}
