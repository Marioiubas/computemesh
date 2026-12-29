//! Backup and restore of a real coordinator with the very scripts in
//! docs/backup.md: identity, tokens, finished jobs with their outputs and
//! unfinished jobs must survive.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig, LOCK_FILE};
use computemesh::protocol::{JobId, JobSpec, JobView, NodeInfo};
use computemesh::transfer;
use computemesh::worker::{self, WorkerConfig};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;

/// The script that follows `<!-- tested: NAME -->` in docs/backup.md.
fn script(name: &str) -> String {
    let doc = include_str!("../docs/backup.md");
    let marker = format!("<!-- tested: {name} -->");
    let mut lines = doc.lines().skip_while(|l| l.trim() != marker).skip(1);
    assert_eq!(lines.next().map(str::trim), Some("```sh"), "{name}");
    let body: Vec<_> = lines.take_while(|l| l.trim() != "```").collect();
    assert!(!body.is_empty());
    body.join("\n")
}

/// Runs a documented script the way a user would.
async fn run(name: &str, state: &Path, backup: &Path) -> Output {
    Command::new("sh")
        .args(["-c", &script(name)])
        .env("CMESH_STATE_DIR", state)
        .env("BACKUP", backup)
        .output()
        .await
        .unwrap()
}

async fn run_ok(name: &str, state: &Path, backup: &Path) {
    let o = run(name, state, backup).await;
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.success(), "{name}: {err}");
}

/// The scripts need the `sqlite3` command. CI must have it.
fn has_sqlite3() -> bool {
    let found = std::process::Command::new("sqlite3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    assert!(found || std::env::var_os("CI").is_none(), "no sqlite3");
    if !found {
        eprintln!("skipped: there is no sqlite3 command");
    }
    found
}

/// A free port below the range systems take ports from on their own.
fn free_port() -> u16 {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    loop {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = 10_000 + (std::process::id().wrapping_mul(97).wrapping_add(n) % 20_000) as u16;
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
            return port;
        }
    }
}

/// What workers and clients were given when the mesh was set up. None of it
/// may have to change after a restore.
#[derive(Clone)]
struct Identity {
    fp: String,
    admin: String,
    worker_token: String,
}

impl Identity {
    async fn create(state: &Path) -> Self {
        let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(state))
            .await
            .unwrap();
        let id = Identity {
            fp: c.fingerprint().to_string(),
            admin: c.credentials().admin_token.clone(),
            worker_token: c.credentials().worker_token.clone(),
        };
        drop(c);
        // A thread of its own closes the database, and SQLite then removes
        // `state.db-wal`. The lock is released after that. A coordinator
        // that is a program has ended by the time it counts as stopped.
        let lock = std::fs::File::open(state.join(LOCK_FILE)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while lock.try_lock().is_err() {
            assert!(Instant::now() < deadline, "the database is still open");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        id
    }
}

/// A running `cmesh coordinator`.
struct Mesh {
    id: Identity,
    addr: String,
    child: Child,
}

impl Mesh {
    async fn start(id: &Identity, state: &Path) -> Self {
        let addr = format!("127.0.0.1:{}", free_port());
        let child = Command::new(env!("CARGO_BIN_EXE_cmesh"))
            .args(["coordinator", "--listen", &addr, "--state-dir"])
            .arg(state)
            .env("CMESH_LOG", "off")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let id = id.clone();
        Mesh { id, addr, child }
    }

    /// Connects with the original fingerprint and admin token.
    async fn client(&self) -> Client {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match Client::connect(&self.addr, &self.id.fp, &self.id.admin).await {
                Ok(c) => return c,
                Err(e) => assert!(Instant::now() < deadline, "{e:#}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn worker(&self, token: &str, state: &Path) -> JoinHandle<anyhow::Result<()>> {
        let info = NodeInfo {
            name: "w".into(),
            os: "test".into(),
            arch: "test".into(),
            cpus: 4,
            slots: 4,
            mem_mb: 4096,
            tags: vec![],
            features: vec![],
            gpus: vec![],
            cpu_model: None,
            broker: None,
        };
        let mut cfg = WorkerConfig::new(&self.addr, &self.id.fp, token, info);
        cfg.heartbeat = Duration::from_millis(100);
        cfg.state_dir = Some(state.to_path_buf());
        tokio::spawn(worker::run(cfg))
    }

    /// Submits a job with an input file through the command line.
    async fn submit_with_input(&self, name: &str, input: &Path) -> JobId {
        let o = Command::new(env!("CARGO_BIN_EXE_cmesh"))
            .args(["submit", "-c", &self.addr, "-f", &self.id.fp])
            .env("CMESH_ADMIN_TOKEN", &self.id.admin)
            .args(["-r", "1:2", "--collect", "out.txt", "--name", name])
            .arg("--input")
            .arg(format!("{}:in.txt", input.display()))
            .args(["--", "cat in.txt > out.txt; echo {i} >> out.txt"])
            .output()
            .await
            .unwrap();
        let out = String::from_utf8_lossy(&o.stdout);
        let id = out
            .split_once("submitted job ")
            .and_then(|(_, s)| s.split_whitespace().next())
            .and_then(|s| s.parse().ok());
        id.unwrap_or_else(|| panic!("{out}{}", String::from_utf8_lossy(&o.stderr)))
    }

    async fn signal(mut self, signal: i32) {
        let pid = self.child.id().unwrap() as i32;
        // SAFETY: signals the child that this struct owns and has not reaped.
        assert_eq!(unsafe { libc::kill(pid, signal) }, 0);
        self.child.wait().await.unwrap();
    }
}

fn job(name: &str, command: &str, n: i64) -> JobSpec {
    serde_json::from_value(serde_json::json!({
        "name": name, "command": command, "start": 1, "end": n, "max_attempts": 1,
        "collect": ["out.txt"]
    }))
    .unwrap()
}

/// Its tasks end once `gate` exists.
fn gated(name: &str, gate: &Path) -> JobSpec {
    let wait = format!("while [ ! -f {} ]; do sleep 0.05; done", gate.display());
    job(name, &format!("{wait}; echo {name} > out.txt"), 1)
}

/// Waits for the job to exist, too.
async fn until(c: &mut Client, id: JobId, f: impl Fn(&JobView) -> bool) -> JobView {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let v = c.job(id).await;
        if v.as_ref().is_ok_and(&f) {
            return v.unwrap();
        }
        assert!(Instant::now() < deadline, "condition never held: {v:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every task of `id` succeeded and its outputs are the right ones.
async fn check_outputs(c: &mut Client, id: JobId, name: &str, out: &Path) {
    let v = c.job(id).await.unwrap();
    assert_eq!((v.succeeded, v.failed), (v.total, 0), "{v:?}");
    let r = transfer::fetch_job(c, id, out, None, false).await.unwrap();
    assert_eq!(r.files, v.total, "outputs of job {id} ({name})");
    for i in 1..=v.total {
        let got = std::fs::read_to_string(out.join(i.to_string()).join("out.txt")).unwrap();
        let want = match name.starts_with("gated") {
            true => format!("{name}\n"),
            false => format!("{name}\n{i}\n"),
        };
        assert_eq!(got, want, "job {id} task {i}");
    }
}

fn meta(state: &Path, key: &str) -> u64 {
    let c = rusqlite::Connection::open(state.join("state.db")).unwrap();
    let q = "SELECT value FROM meta WHERE key = ?1";
    let v: String = c.query_row(q, [key], |r| r.get(0)).unwrap();
    v.parse().unwrap()
}

/// Backups are taken while jobs are submitted, run and finish. After the
/// coordinator is lost, each of them restores a mesh that has every job
/// confirmed before that backup, and finishes them all.
#[tokio::test(flavor = "multi_thread")]
async fn backups_of_a_busy_coordinator_restore_completely() {
    if !has_sqlite3() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let t = tmp.path();
    let (state, gate) = (t.join("state"), t.join("gate"));
    let identity = Identity::create(&state).await;
    let m = Mesh::start(&identity, &state).await;
    let (mut c, mut watch) = (m.client().await, m.client().await);
    let w = m.worker(&identity.worker_token, &t.join("worker"));
    let (blocked, _) = c.submit(gated("gated", &gate)).await.unwrap();

    let jobs = Arc::new(Mutex::new(BTreeMap::from([(blocked, "gated".to_string())])));
    let stop = Arc::new(AtomicBool::new(false));
    let (js, st, dir) = (jobs.clone(), stop.clone(), t.to_path_buf());
    let load = tokio::spawn(async move {
        for n in 0.. {
            if st.load(Ordering::Relaxed) {
                return (m, c);
            }
            let name = format!("job-{n}");
            let id = if n % 4 == 0 {
                let input = dir.join(&name);
                std::fs::write(&input, format!("{name}\n")).unwrap();
                m.submit_with_input(&name, &input).await
            } else {
                let cmd = format!("echo {name} > out.txt; sleep 0.05; echo {{i}} >> out.txt");
                c.submit(job(&name, &cmd, 3)).await.unwrap().0
            };
            js.lock().unwrap().insert(id, name);
            // About eight jobs are open at any time.
            let earlier = id.saturating_sub(8).max(blocked + 1);
            until(&mut c, earlier, |v| v.finished).await;
        }
        unreachable!()
    });

    let mut backups: Vec<(PathBuf, BTreeMap<JobId, String>)> = Vec::new();
    for i in 1..=3 {
        until(&mut watch, blocked + 8 * i, |v| v.durable).await;
        let confirmed = jobs.lock().unwrap().clone();
        let to = t.join(format!("backup-{i}"));
        run_ok("backup", &state, &to).await;
        backups.push((to, confirmed));
    }
    until(&mut watch, blocked + 32, |v| v.durable).await;
    stop.store(true, Ordering::Relaxed);
    let (m, c) = load.await.unwrap();
    drop((c, watch));
    m.signal(libc::SIGKILL).await;
    w.abort();
    std::fs::rename(&state, t.join("lost")).unwrap();
    let last = *jobs.lock().unwrap().keys().last().unwrap();
    std::fs::write(&gate, "").unwrap();

    for (i, (backup, confirmed)) in backups.iter().enumerate() {
        run_ok("restore", &state, backup).await;
        run_ok("skip-numbers", &state, backup).await;
        let m = Mesh::start(&identity, &state).await;
        let mut c = m.client().await;
        let (_, views, _) = c.status().await.unwrap();
        for (id, name) in confirmed {
            let v = views.iter().find(|v| v.id == *id);
            assert_eq!(v.map(|v| &v.name), Some(name), "job {id}, backup {i}");
        }
        // No worker yet, so these outputs come from the backup.
        let (done, open): (Vec<_>, Vec<_>) = views.iter().partition(|v| v.finished);
        assert!(done.len() > 8 * i, "{} finished in {i}", done.len());
        assert!(open.iter().any(|v| v.id == blocked) && open.len() > 1);
        for v in done {
            let out = t.join(format!("before-{i}-{}", v.id));
            check_outputs(&mut c, v.id, &v.name, &out).await;
        }
        let w = m.worker(&identity.worker_token, &t.join(format!("worker-{i}")));
        for v in open {
            until(&mut c, v.id, |v| v.durable).await;
            let out = t.join(format!("after-{i}-{}", v.id));
            check_outputs(&mut c, v.id, &v.name, &out).await;
        }
        let (new, _) = c.submit(job("new", "true", 1)).await.unwrap();
        assert!(new > last, "number {new} was used before (up to {last})");
        drop(c);
        m.signal(libc::SIGKILL).await;
        w.abort();
        std::fs::rename(&state, t.join(format!("used-{i}"))).unwrap();
    }
}

/// The way without `sqlite3`: stop, copy, and go on elsewhere as if nothing
/// had happened, whether the coordinator was stopped or killed.
#[tokio::test(flavor = "multi_thread")]
async fn copy_of_a_stopped_coordinator_goes_on() {
    for signal in [libc::SIGTERM, libc::SIGKILL] {
        let tmp = tempfile::tempdir().unwrap();
        let t = tmp.path();
        let (state, moved, backup) = (t.join("state"), t.join("moved"), t.join("backup"));
        let identity = Identity::create(&state).await;
        let m = Mesh::start(&identity, &state).await;
        let mut c = m.client().await;
        let w = m.worker(&identity.worker_token, &t.join("worker"));
        std::fs::write(t.join("input"), "one\n").unwrap();
        let one = m.submit_with_input("one", &t.join("input")).await;
        until(&mut c, one, |v| v.durable).await;
        let gate = t.join("gate");
        let (two, _) = c.submit(gated("gated", &gate)).await.unwrap();
        until(&mut c, two, |v| v.running == 1).await;
        drop(c);
        m.signal(signal).await;
        w.abort();

        run_ok("backup-stopped", &state, &backup).await;
        std::fs::remove_dir_all(&state).unwrap();
        let epoch = meta(&backup, "epoch");
        run_ok("restore", &moved, &backup).await;
        let m = Mesh::start(&identity, &moved).await;
        let mut c = m.client().await;
        check_outputs(&mut c, one, "one", &t.join("out-one")).await;
        assert!(!c.job(two).await.unwrap().finished);
        std::fs::write(&gate, "").unwrap();
        let w = m.worker(&identity.worker_token, &t.join("worker-2"));
        until(&mut c, two, |v| v.durable).await;
        check_outputs(&mut c, two, "gated", &t.join("out-two")).await;
        let (three, _) = c.submit(job("three", "true", 1)).await.unwrap();
        assert_eq!((three, meta(&moved, "epoch")), (two + 1, epoch + 1));
        w.abort();
    }
}

/// What docs/backup.md says an older backup brings back, and how to undo it.
#[tokio::test(flavor = "multi_thread")]
async fn older_backup_brings_back_revoked_tokens_and_cancelled_jobs() {
    if !has_sqlite3() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let t = tmp.path();
    let (state, backup, gate) = (t.join("state"), t.join("backup"), t.join("gate"));
    let identity = Identity::create(&state).await;
    let m = Mesh::start(&identity, &state).await;
    let mut c = m.client().await;
    let (token, _) = c.token_create(Some("lap".into()), None).await.unwrap();
    let (id, _) = c.submit(gated("gated", &gate)).await.unwrap();
    run_ok("backup", &state, &backup).await;
    let (new_token, _) = c.token_create(Some("new".into()), None).await.unwrap();
    c.token_revoke("lap").await.unwrap();
    c.cancel(id).await.unwrap();
    let (lost, _) = c.submit(job("lost", "true", 1)).await.unwrap();
    drop(c);
    m.signal(libc::SIGKILL).await;
    std::fs::rename(&state, t.join("lost")).unwrap();

    run_ok("restore", &state, &backup).await;
    let epoch = meta(&state, "epoch");
    run_ok("skip-numbers", &state, &backup).await;
    assert_eq!(meta(&state, "epoch"), epoch + 1000);
    let m = Mesh::start(&identity, &state).await;
    let mut c = m.client().await;
    assert!(c.job(lost).await.is_err(), "submitted after the backup");
    let refused = m.worker(&new_token, &t.join("refused")).await.unwrap();
    assert!(refused.is_err(), "created after the backup");
    let w = m.worker(&token, &t.join("worker"));
    until(&mut c, id, |v| v.running == 1).await;

    c.cancel(id).await.unwrap();
    until(&mut c, id, |v| v.finished && v.cancelled == 1).await;
    let (_, disconnected) = c.token_revoke("lap").await.unwrap();
    assert_eq!(disconnected, 1);
    let ended = tokio::time::timeout(Duration::from_secs(20), w).await;
    assert!(ended.unwrap().unwrap().is_err(), "revoked again");
}

/// A backup copied over an old state directory would be damaged by the old
/// `state.db-wal`, so the scripts never write into an existing directory.
#[tokio::test(flavor = "multi_thread")]
async fn scripts_refuse_existing_directories() {
    let tmp = tempfile::tempdir().unwrap();
    let (state, backup) = (tmp.path().join("state"), tmp.path().join("backup"));
    Identity::create(&state).await;
    run_ok("backup-stopped", &state, &backup).await;
    let old = tmp.path().join("old");
    std::fs::create_dir(&old).unwrap();
    std::fs::write(old.join("state.db-wal"), "old").unwrap();

    for (name, state, backup) in [
        ("restore", &old, &backup),
        ("backup-stopped", &state, &old),
        ("backup", &state, &old),
    ] {
        let o = run(name, state, backup).await;
        assert!(!o.status.success(), "{name}");
        let left: Vec<_> = std::fs::read_dir(&old).unwrap().collect();
        assert_eq!(left.len(), 1, "{name}: {left:?}");
    }
}
