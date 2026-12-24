//! What must hold when storage refuses writes for a while, or when a second
//! coordinator is started on the same state directory. Faults are injected
//! with SQL triggers or a held write lock on the real database files.
#![cfg(unix)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use computemesh::artifacts::Digest;
use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig, Credentials};
use computemesh::protocol::{JobId, JobSpec, JobView, NodeInfo};
use computemesh::transfer;
use computemesh::worker::{self, WorkerConfig};
use tokio::task::JoinHandle;

struct Mesh {
    addr: SocketAddr,
    fp: String,
    creds: Credentials,
    dir: PathBuf,
    hub: std::sync::Arc<computemesh::hub::Hub>,
    handle: JoinHandle<anyhow::Result<()>>,
}

async fn start(dir: &Path, addr: &str, f: impl FnOnce(&mut CoordinatorConfig)) -> Mesh {
    let mut cfg = CoordinatorConfig::new(dir);
    cfg.heartbeat_timeout = Duration::from_secs(5);
    f(&mut cfg);
    let c = Coordinator::bind(addr, cfg).await.unwrap();
    Mesh {
        addr: c.local_addr(),
        fp: c.fingerprint().to_string(),
        creds: c.credentials().clone(),
        dir: dir.to_path_buf(),
        hub: c.hub(),
        handle: tokio::spawn(c.run()),
    }
}

fn spawn_worker(m: &Mesh, slots: u32, state: &Path) -> JoinHandle<anyhow::Result<()>> {
    let info = NodeInfo {
        name: "w".into(),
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
    };
    let mut cfg = WorkerConfig::new(m.addr.to_string(), &m.fp, &m.creds.worker_token, info);
    cfg.heartbeat = Duration::from_millis(100);
    cfg.state_dir = Some(state.to_path_buf());
    tokio::spawn(worker::run(cfg))
}

fn job(command: &str, n: i64) -> JobSpec {
    serde_json::from_value(serde_json::json!({
        "name": "t", "command": command, "start": 1, "end": n, "step": 1,
        "cpus": 1, "min_mem_mb": 0, "require_tags": [], "max_attempts": 1,
        "timeout_secs": 60, "cwd": null, "env": []
    }))
    .unwrap()
}

async fn client(m: &Mesh) -> Client {
    Client::connect(&m.addr.to_string(), &m.fp, &m.creds.admin_token)
        .await
        .unwrap()
}

async fn until(c: &mut Client, id: JobId, secs: u64, f: impl Fn(&JobView) -> bool) -> JobView {
    let end = Instant::now() + Duration::from_secs(secs);
    loop {
        let v = c.job(id).await.unwrap();
        if f(&v) {
            return v;
        }
        assert!(Instant::now() < end, "condition never held: {v:?}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn sql(db: &Path, s: &str) {
    let c = rusqlite::Connection::open(db).unwrap();
    c.busy_timeout(Duration::from_secs(10)).unwrap();
    c.execute_batch(s).unwrap();
}

fn rows(db: &Path, q: &str) -> i64 {
    let c = rusqlite::Connection::open(db).unwrap();
    c.query_row(q, [], |r| r.get(0)).unwrap()
}

fn tmp() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

fn runs(p: &Path) -> usize {
    std::fs::read_to_string(p).map_or(0, |s| s.lines().count())
}

/// Two tasks, each waiting for its own gate. Task 1 succeeds on its first
/// run only.
fn gated(d: &Path) -> JobSpec {
    let d = d.display();
    job(
        &format!(
            "while [ ! -f {d}/gate{{i}} ]; do sleep 0.05; done; echo r >> {d}/runs{{i}}; \
             [ {{i}} = 2 ] || [ $(wc -l < {d}/runs1) -eq 1 ]"
        ),
        2,
    )
}

/// Starts a [`gated`] job and lets nothing finish yet.
async fn gated_job(m: &Mesh, x: &Path) -> (Client, JobId) {
    let mut c = client(m).await;
    let (id, _) = c.submit(gated(x)).await.unwrap();
    until(&mut c, id, 10, |v| v.running == 2).await;
    (c, id)
}

/// Stops the coordinator as a crash would (nothing is flushed on purpose)
/// and starts another one on the same directory and address.
async fn restart(m: Mesh, c: Client) -> (Mesh, Client) {
    let (dir, addr) = (m.dir.clone(), m.addr.to_string());
    m.handle.abort();
    drop((c, m.hub));
    let m = start(&dir, &addr, |_| {}).await;
    let c = client(&m).await;
    (m, c)
}

/// Lets task 2 finish, waits until the job is durable, restarts, and checks
/// that the job is what it was and that task 1 did not run again.
async fn finish_restart_and_compare(m: Mesh, mut c: Client, id: JobId, x: &Path) {
    std::fs::write(x.join("gate2"), "").unwrap();
    let v = until(&mut c, id, 20, |v| v.finished && v.durable).await;
    assert_eq!((v.succeeded, v.failed), (2, 0));
    let db = m.dir.join("state.db");
    assert_eq!(rows(&db, "SELECT count(*) FROM tasks"), 2, "both results");
    let (_m, mut c) = restart(m, c).await;
    let v = c.job(id).await.unwrap();
    assert_eq!(
        (v.finished, v.durable, v.succeeded),
        (true, true, 2),
        "a job reported durable must be restored as reported: {v:?}"
    );
    assert_eq!(runs(&x.join("runs1")), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_job_is_restored_as_reported() {
    let (t, x, ws) = (tmp(), tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let _w = spawn_worker(&m, 2, ws.path());
    let (mut c, id) = gated_job(&m, x.path()).await;
    std::fs::write(x.path().join("gate1"), "").unwrap();
    until(&mut c, id, 10, |v| v.succeeded == 1).await;
    finish_restart_and_compare(m, c, id, x.path()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_job_keeps_a_result_that_first_failed_to_save() {
    let (t, x, ws) = (tmp(), tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let _w = spawn_worker(&m, 2, ws.path());
    let (mut c, id) = gated_job(&m, x.path()).await;
    let db = m.dir.join("state.db");
    sql(
        &db,
        "CREATE TRIGGER t BEFORE INSERT ON tasks BEGIN SELECT RAISE(ABORT,'injected'); END;",
    );
    std::fs::write(x.path().join("gate1"), "").unwrap();
    until(&mut c, id, 10, |v| v.succeeded == 1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    sql(&db, "DROP TRIGGER t;");
    finish_restart_and_compare(m, c, id, x.path()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_job_keeps_a_result_after_a_long_lock() {
    let (t, x, ws) = (tmp(), tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let _w = spawn_worker(&m, 2, ws.path());
    let (mut c, id) = gated_job(&m, x.path()).await;
    // Another program holds the write lock for longer than a commit waits:
    // 5 s, which 1.4.1 did twice before it dropped the result.
    let lock = rusqlite::Connection::open(m.dir.join("state.db")).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    std::fs::write(x.path().join("gate1"), "").unwrap();
    until(&mut c, id, 10, |v| v.succeeded == 1).await;
    tokio::time::sleep(Duration::from_secs(11)).await;
    lock.execute_batch("ROLLBACK").unwrap();
    drop(lock);
    finish_restart_and_compare(m, c, id, x.path()).await;
}

/// While a result of a job cannot be saved, neither is its finish; other
/// jobs are not held up.
#[tokio::test(flavor = "multi_thread")]
async fn one_job_that_cannot_be_saved_does_not_hold_up_others() {
    let (t, x, ws) = (tmp(), tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let _w = spawn_worker(&m, 2, ws.path());
    let (mut c, id) = gated_job(&m, x.path()).await;
    let db = m.dir.join("state.db");
    sql(
        &db,
        "CREATE TRIGGER t BEFORE INSERT ON tasks WHEN NEW.job_id = 1 AND NEW.slot = 0 \
         BEGIN SELECT RAISE(ABORT,'injected'); END;",
    );
    for g in ["gate1", "gate2"] {
        std::fs::write(x.path().join(g), "").unwrap();
    }
    until(&mut c, id, 10, |v| v.finished).await;
    for _ in 0..3 {
        let (other, _) = c.submit(job("true", 2)).await.unwrap();
        until(&mut c, other, 10, |v| v.durable).await;
    }
    assert!(!c.job(id).await.unwrap().durable, "a result is missing");
    let marks = "SELECT count(*) FROM jobs WHERE id = 1 AND finished_ms IS NOT NULL";
    assert_eq!(rows(&db, marks), 0);
    sql(&db, "DROP TRIGGER t;");
    // Saved on its own, without another event or a restart.
    until(&mut c, id, 5, |v| v.durable).await;
    assert_eq!(rows(&db, marks), 1);
}

/// 1.4.1 could save a finish mark without every result. Such a job is not
/// durable until the missing task has run again and that is saved.
#[tokio::test(flavor = "multi_thread")]
async fn finish_mark_without_every_result_is_not_believed() {
    let (t, ws) = (tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let w = spawn_worker(&m, 2, ws.path());
    let mut c = client(&m).await;
    let (id, _) = c.submit(job("true", 2)).await.unwrap();
    let (whole, _) = c.submit(job("true", 2)).await.unwrap();
    until(&mut c, id, 10, |v| v.durable).await;
    until(&mut c, whole, 10, |v| v.durable).await;
    w.abort();
    let db = m.dir.join("state.db");
    sql(&db, "DELETE FROM tasks WHERE job_id = 1 AND slot = 0");
    let (m, mut c) = restart(m, c).await;
    let v = c.job(id).await.unwrap();
    assert_eq!((v.finished, v.durable, v.pending), (false, false, 1));
    assert!(c.job(whole).await.unwrap().durable, "nothing was missing");
    // The new result must be saved too, whatever the old mark says.
    sql(
        &db,
        "CREATE TRIGGER t BEFORE INSERT ON tasks BEGIN SELECT RAISE(ABORT,'injected'); END;",
    );
    let _w = spawn_worker(&m, 2, ws.path());
    until(&mut c, id, 10, |v| v.finished).await;
    assert!(!c.job(id).await.unwrap().durable, "result is not saved yet");
    sql(&db, "DROP TRIGGER t;");
    until(&mut c, id, 10, |v| v.durable).await;
    let n = "SELECT count(*) FROM tasks WHERE job_id = 1";
    assert_eq!(rows(&db, n), 2, "durable again only with every result");
}

const NO_JOB_PINS: &str = "CREATE TRIGGER t BEFORE INSERT ON pins WHEN NEW.owner LIKE 'job:%' \
     BEGIN SELECT RAISE(ABORT,'injected'); END;";

/// Task 1 has outputs that cannot be published; task 2, the last to finish,
/// has none. The job must still wait for task 1's.
async fn job_with_unpublished_outputs(m: &Mesh) -> (Client, JobId) {
    let mut c = client(m).await;
    sql(&m.dir.join("artifacts/index.db"), NO_JOB_PINS);
    let mut j = job("[ {i} = 1 ] || { sleep 1; exit 1; }; echo hi > out.txt", 2);
    j.collect = vec!["out.txt".into()];
    let (id, _) = c.submit(j).await.unwrap();
    until(&mut c, id, 20, |v| v.finished).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let v = c.job(id).await.unwrap();
    assert!(!v.durable, "outputs cannot be fetched yet: {v:?}");
    (c, id)
}

#[tokio::test(flavor = "multi_thread")]
async fn job_is_not_durable_until_its_outputs_are_published() {
    let (t, ws, out) = (tmp(), tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let _w = spawn_worker(&m, 2, ws.path());
    let (mut c, id) = job_with_unpublished_outputs(&m).await;
    sql(&m.dir.join("artifacts/index.db"), "DROP TRIGGER t;");
    until(&mut c, id, 15, |v| v.durable).await;
    let r = transfer::fetch_job(&mut c, id, out.path(), None, false)
        .await
        .unwrap();
    assert_eq!(r.files, 1);
}

/// Outputs that are gone can never be published. `cmesh wait` must end, and
/// `cmesh fetch` say what is wrong.
#[tokio::test(flavor = "multi_thread")]
async fn lost_outputs_do_not_keep_a_job_from_becoming_durable() {
    let (t, ws, out) = (tmp(), tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let _w = spawn_worker(&m, 2, ws.path());
    let (mut c, id) = job_with_unpublished_outputs(&m).await;
    let store = m.dir.join("artifacts");
    std::fs::remove_dir_all(store.join("blobs")).unwrap();
    sql(&store.join("index.db"), "DROP TRIGGER t;");
    until(&mut c, id, 15, |v| v.durable).await;
    transfer::fetch_job(&mut c, id, out.path(), None, false)
        .await
        .unwrap_err();
}

#[tokio::test(flavor = "multi_thread")]
async fn request_id_is_free_again_after_a_delete_that_first_failed() {
    let (t, ws) = (tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |c| c.max_finished_jobs = 0).await;
    let _w = spawn_worker(&m, 2, ws.path());
    let mut c = client(&m).await;
    let db = m.dir.join("state.db");
    sql(
        &db,
        "CREATE TRIGGER t BEFORE DELETE ON jobs BEGIN SELECT RAISE(ABORT,'injected'); END;",
    );
    let key = || Some("k".to_string());
    let (id, _) = c.submit_with_id(job("true", 1), key()).await.unwrap();
    let end = Instant::now() + Duration::from_secs(40);
    while c.job(id).await.is_ok() {
        assert!(Instant::now() < end, "never collected");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    sql(&db, "DROP TRIGGER t;");
    let (new, _) = c.submit_with_id(job("true", 1), key()).await.unwrap();
    assert_ne!(new, id);
    let old = format!("SELECT count(*) FROM jobs WHERE id = {id}");
    assert_eq!(rows(&db, &old), 0, "the old job must not come back");
}

#[tokio::test(flavor = "multi_thread")]
async fn second_coordinator_on_the_same_directory_is_refused() {
    let t = tmp();
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let db = m.dir.join("state.db");
    let q = "SELECT CAST(value AS INTEGER) FROM meta WHERE key='epoch'";
    let epoch = rows(&db, q);
    let body = b"live upload".to_vec();
    let d = Digest::of_bytes(&body);
    let up = m
        .hub
        .store
        .claim_upload(d, body.len() as u64, "lease:1")
        .unwrap();
    for addr in [m.addr.to_string(), "127.0.0.1:0".into()] {
        let mut cfg = CoordinatorConfig::new(t.path());
        cfg.rotate_credentials = true;
        let e = Coordinator::bind(&addr, cfg).await.err().expect("refused");
        assert!(e.to_string().contains("another coordinator"), "{e:#}");
    }
    assert_eq!(rows(&db, q), epoch);
    m.hub.store.write_at(&up, 0, &body).unwrap();
    m.hub.store.finish_upload(&up, None).unwrap();
    let kept = Credentials::load(t.path()).unwrap().unwrap();
    assert_eq!(kept, m.creds, "credentials were rotated");
}

#[tokio::test(flavor = "multi_thread")]
async fn taken_address_changes_nothing_in_the_state_directory() {
    let (t, other) = (tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let cfg = CoordinatorConfig::new(other.path());
    assert!(Coordinator::bind(m.addr.to_string(), cfg).await.is_err());
    let left: Vec<_> = std::fs::read_dir(other.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(left, ["coordinator.lock"]);
}

/// The first cancel cannot be saved, and with it the cancel of a dependent
/// job is lost. Cancelling again must settle both.
#[tokio::test(flavor = "multi_thread")]
async fn second_cancel_also_saves_dependent_jobs() {
    let t = tmp();
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let mut c = client(&m).await;
    let (id, _) = c.submit(job("true", 1)).await.unwrap();
    let mut dep = job("true", 1);
    dep.after = vec![id];
    let (d, _) = c.submit(dep).await.unwrap();
    let mut dep = job("true", 1);
    dep.after = vec![d];
    let (e, _) = c.submit(dep).await.unwrap();
    let db = m.dir.join("state.db");
    sql(
        &db,
        "CREATE TRIGGER t BEFORE UPDATE OF cancelled ON jobs \
         BEGIN SELECT RAISE(ABORT,'injected'); END;",
    );
    c.cancel(id).await.unwrap_err();
    sql(&db, "DROP TRIGGER t;");
    c.cancel(id).await.unwrap();
    for j in [id, d, e] {
        until(&mut c, j, 5, |v| v.durable).await;
    }
    let (_m, mut c) = restart(m, c).await;
    for j in [id, d, e] {
        let v = c.job(j).await.unwrap();
        assert!(v.durable && v.cancelled == 1, "job {j}");
    }
}

/// The second cancel arrives while the first still waits for a locked
/// database, and then fails.
#[tokio::test(flavor = "multi_thread")]
async fn overlapping_cancels_leave_a_durable_job() {
    let t = tmp();
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let (mut c, mut c2) = (client(&m).await, client(&m).await);
    let (id, _) = c.submit(job("true", 1)).await.unwrap();
    let lock = rusqlite::Connection::open(m.dir.join("state.db")).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let first = tokio::spawn(async move { c.cancel(id).await.is_err() });
    tokio::time::sleep(Duration::from_secs(1)).await;
    let second = tokio::spawn(async move { (c2.cancel(id).await.is_ok(), c2) });
    assert!(first.await.unwrap(), "the first cancel fails");
    lock.execute_batch("ROLLBACK").unwrap();
    let (ok, mut c) = second.await.unwrap();
    assert!(ok, "the second cancel is saved");
    until(&mut c, id, 5, |v| v.durable).await;
}
