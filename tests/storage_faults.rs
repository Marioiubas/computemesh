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

/// A free port for a coordinator that is restarted on it. It is below the
/// range systems take ports from on their own, so no other connection can
/// get it while the coordinator is down.
fn restart_port() -> u16 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    loop {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = 10_000 + (std::process::id().wrapping_mul(97).wrapping_add(n) % 20_000) as u16;
        // Not by listening on it: a task started at that moment would hold a
        // copy of the listener until it runs its command.
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
            return port;
        }
    }
}

async fn start(dir: &Path, addr: &str, f: impl FnOnce(&mut CoordinatorConfig)) -> Mesh {
    let mut cfg = CoordinatorConfig::new(dir);
    cfg.heartbeat_timeout = Duration::from_secs(5);
    f(&mut cfg);
    let addr = match addr {
        "127.0.0.1:0" => format!("127.0.0.1:{}", restart_port()),
        a => a.to_string(),
    };
    // The workers here start their tasks from this very process, and until
    // such a child runs its command it holds a copy of the old listener.
    let deadline = Instant::now() + Duration::from_secs(5);
    let c = loop {
        match Coordinator::bind(&addr, cfg.clone()).await {
            Ok(c) => break c,
            Err(e) => {
                let kind = e.downcast_ref::<std::io::Error>().map(|e| e.kind());
                let retry = kind == Some(std::io::ErrorKind::AddrInUse);
                assert!(retry && Instant::now() < deadline, "{e:#}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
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

const NO_JOBS: &str = "CREATE TRIGGER t BEFORE INSERT ON jobs \
     BEGIN SELECT RAISE(ABORT,'injected'); END;";
const NO_CANCELS: &str = "CREATE TRIGGER t BEFORE UPDATE OF cancelled ON jobs \
     BEGIN SELECT RAISE(ABORT,'injected'); END;";

/// A submit that cannot be saved is refused and leaves nothing behind: no
/// job, no run, no taken request id, no pinned inputs.
#[tokio::test(flavor = "multi_thread")]
async fn failed_submit_leaves_nothing_behind() {
    let (t, x, ws) = (tmp(), tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let _w = spawn_worker(&m, 2, ws.path());
    let mut c = client(&m).await;
    let db = m.dir.join("state.db");
    let marker = x.path().join("runs");
    std::fs::write(x.path().join("in.txt"), "input").unwrap();
    let arg = transfer::parse_input_arg(x.path().join("in.txt").to_str().unwrap()).unwrap();
    let inputs = transfer::prepare_inputs(&[arg]).unwrap();
    let mut spec = job(&format!("cat in.txt && echo r >> {}", marker.display()), 1);
    let mut conn = c.data_connector().connect().await.unwrap();
    let up = transfer::upload_inputs(&mut conn, &inputs, &mut |_, _| {}).await;
    spec.inputs = Some(up.unwrap().manifest);
    let key = || Some("k".to_string());

    sql(&db, NO_JOBS);
    let mut c2 = client(&m).await;
    // Two at once with one request id: the second waits for the first.
    let (a, b) = tokio::join!(
        c.submit_with_id(spec.clone(), key()),
        c2.submit_with_id(spec.clone(), key())
    );
    for e in [a.unwrap_err(), b.unwrap_err()] {
        let e = format!("{e:#}");
        assert!(e.contains("job not saved, nothing was run"), "{e}");
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(c.status().await.unwrap().1.len(), 0, "no job exists");
    assert_eq!(runs(&marker), 0, "nothing ran");
    let pins = "SELECT count(*) FROM pins WHERE owner LIKE 'job:%'";
    assert_eq!(rows(&m.dir.join("artifacts/index.db"), pins), 0);

    sql(&db, "DROP TRIGGER t;");
    let (id, _) = c.submit_with_id(spec.clone(), key()).await.unwrap();
    assert_eq!(c.submit_with_id(spec.clone(), key()).await.unwrap().0, id);
    let v = until(&mut c, id, 10, |v| v.durable).await;
    assert_eq!(v.succeeded, 1);
    let (_m, mut c) = restart(m, c).await;
    assert_eq!(c.status().await.unwrap().1.len(), 1);
    assert_eq!(c.submit_with_id(spec, key()).await.unwrap().0, id);
    assert_eq!(runs(&marker), 1);
}

/// Job 1 fails, so the coordinator cancels job 2 and with it job 3, and
/// none of that can be saved. With `crash` the coordinator stops before
/// storage works again.
async fn unsaved_dependency_cancel(crash: bool) {
    let (t, x, ws) = (tmp(), tmp(), tmp());
    let m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let w = spawn_worker(&m, 2, ws.path());
    let mut c = client(&m).await;
    let gate = x.path().join("gate");
    let marker = x.path().join("runs");
    let wait = format!(
        "while [ ! -f {} ]; do sleep 0.05; done; exit 1",
        gate.display()
    );
    let (id, _) = c.submit(job(&wait, 1)).await.unwrap();
    let mut ids = vec![id];
    for _ in 0..2 {
        let mut dep = job(&format!("echo r >> {}", marker.display()), 1);
        dep.after = vec![*ids.last().unwrap()];
        ids.push(c.submit(dep).await.unwrap().0);
    }
    let db = m.dir.join("state.db");
    sql(&db, NO_CANCELS);
    std::fs::write(&gate, "").unwrap();
    for &j in &ids {
        until(&mut c, j, 10, |v| v.finished).await;
    }
    // Longer than the retry interval.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    for &j in &ids {
        assert!(!c.job(j).await.unwrap().durable, "job {j} is not saved");
    }
    let (_m, mut c) = if crash {
        w.abort();
        m.handle.abort();
        drop((c, m.hub));
        let addr = m.addr.to_string();
        // The database still refuses the cancels, also those decided again
        // at start, and the failed job has to run again.
        let m = start(t.path(), &addr, |_| {}).await;
        let _w = spawn_worker(&m, 2, ws.path());
        let mut c = client(&m).await;
        until(&mut c, id, 15, |v| v.finished).await;
        sql(&db, "DROP TRIGGER t;");
        for &j in &ids {
            until(&mut c, j, 10, |v| v.durable).await;
        }
        restart(m, c).await
    } else {
        sql(&db, "DROP TRIGGER t;");
        for &j in &ids {
            until(&mut c, j, 10, |v| v.durable).await;
        }
        restart(m, c).await
    };
    assert_eq!(c.job(id).await.unwrap().failed, 1);
    for (&j, why) in ids[1..].iter().zip(["job 1 failed", "job 2 was cancelled"]) {
        let v = c.job(j).await.unwrap();
        assert!(v.durable && v.cancelled == 1, "{v:?}");
        let reason = v.cancel_reason.unwrap_or_default();
        assert!(reason.contains(why), "{reason:?}");
    }
    assert_eq!(runs(&marker), 0, "a cancelled job ran");
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_dependency_cancel_is_saved_later() {
    unsaved_dependency_cancel(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_dependency_cancel_is_decided_again_after_a_crash() {
    unsaved_dependency_cancel(true).await;
}

/// Numbers from a seed (xorshift), so a failing run can be repeated.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
}

/// What a client was told about one job.
struct Told {
    id: JobId,
    tasks: usize,
    /// This task fails (0: none).
    fails: usize,
    /// A cancel was confirmed.
    cancelled: bool,
    /// Outcome and runs so far when it was first reported durable.
    outcome: Option<(Outcome, usize)>,
}

/// Succeeded, failed and cancelled tasks, and why it was cancelled.
type Outcome = ([usize; 3], Option<String>);

fn outcome(v: &JobView) -> Outcome {
    let counts = [v.succeeded, v.failed, v.cancelled];
    (counts, v.cancel_reason.clone())
}

/// Checks every confirmed job against what the client was told before.
async fn check_told(c: &mut Client, told: &mut [Told], x: &Path, at: &str) {
    for j in told {
        let v = c.job(j.id).await;
        let v = v.unwrap_or_else(|e| panic!("{at}: confirmed job {} is gone: {e:#}", j.id));
        assert!(!v.durable || v.finished, "{at}: {v:?}");
        assert!(!j.cancelled || v.finished, "{at}: cancel was lost: {v:?}");
        let ran = runs(&x.join(j.id.to_string()));
        match &j.outcome {
            Some((o, n)) => {
                assert!(v.durable, "{at}: no longer durable: {v:?}");
                let mut now = outcome(&v);
                if o.1.is_none() && v.cancelled > 0 {
                    // A job a user cancelled may show the failure of a
                    // dependency after a restart (docs/failure-semantics.md).
                    now.1 = None;
                }
                assert_eq!(&now, o, "{at}: job {} changed", j.id);
                // A task cancelled while it starts may still write its line.
                assert!(v.cancelled > 0 || ran == *n, "{at}: job {} ran again", j.id);
            }
            None if v.durable => j.outcome = Some((outcome(&v), ran)),
            None => {}
        }
    }
}

/// Random submits, cancels, storage faults and restarts. Whatever fails,
/// what a client was told stays true, and once storage works again every
/// job finishes and is saved.
async fn random_faults(seed: u64) {
    const FAULTS: [&str; 5] = [
        "INSERT ON jobs",
        "INSERT ON tasks",
        "UPDATE OF finished_ms ON jobs",
        "UPDATE OF cancelled ON jobs",
        "INSERT ON meta",
    ];
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let (t, x, ws) = (tmp(), tmp(), tmp());
    let mut m = start(t.path(), "127.0.0.1:0", |_| {}).await;
    let _w = spawn_worker(&m, 3, ws.path());
    let mut c = client(&m).await;
    let db = m.dir.join("state.db");
    let clear = || {
        for i in 0..FAULTS.len() {
            sql(&db, &format!("DROP TRIGGER IF EXISTS f{i};"));
        }
    };
    let mut told: Vec<Told> = Vec::new();
    let mut refused = 0;
    let mut next = 1;
    for step in 0..60 {
        let at = format!("seed {seed}, step {step}");
        match rng.below(12) {
            0..=4 => {
                let tasks = 1 + rng.below(3) as usize;
                let fails = rng.below(8) as usize;
                let mut j = job(
                    &format!(
                        "echo r >> {}/$CMESH_JOB; sleep 0.0{}; [ {{i}} -ne {fails} ]",
                        x.path().display(),
                        rng.below(10)
                    ),
                    tasks as i64,
                );
                for _ in 0..rng.below(3) {
                    if !told.is_empty() {
                        let i = rng.below(told.len() as u64) as usize;
                        j.after.push(told[i].id);
                    }
                }
                let key = format!("k{next}");
                next += 1;
                match c.submit_with_id(j, Some(key)).await {
                    Ok((id, _)) => told.push(Told {
                        id,
                        tasks,
                        fails: if fails <= tasks { fails } else { 0 },
                        cancelled: false,
                        outcome: None,
                    }),
                    Err(e) => {
                        let e = format!("{e:#}");
                        assert!(
                            e.contains("nothing was run") || e.contains("without succeeding"),
                            "{at}: {e}"
                        );
                        refused += 1;
                    }
                }
            }
            5 if !told.is_empty() => {
                let i = rng.below(told.len() as u64) as usize;
                if c.cancel(told[i].id).await.is_ok() {
                    told[i].cancelled = true;
                }
            }
            6 | 7 => {
                let i = rng.below(FAULTS.len() as u64);
                let on = FAULTS[i as usize];
                sql(
                    &db,
                    &format!(
                        "CREATE TRIGGER IF NOT EXISTS f{i} BEFORE {on} \
                         BEGIN SELECT RAISE(ABORT,'injected'); END;"
                    ),
                );
            }
            8 => clear(),
            9 => {
                // A start has to write to `meta`.
                sql(&db, "DROP TRIGGER IF EXISTS f4;");
                (m, c) = restart(m, c).await;
            }
            _ => tokio::time::sleep(Duration::from_millis(rng.below(300))).await,
        }
        check_told(&mut c, &mut told, x.path(), &at).await;
    }

    let at = format!("seed {seed}, end");
    clear();
    // Cancels that could not be saved are undone by a restart.
    (m, c) = restart(m, c).await;
    for j in &told {
        until(&mut c, j.id, 30, |v| v.durable).await;
    }
    check_told(&mut c, &mut told, x.path(), &at).await;
    let (_m, mut c) = restart(m, c).await;
    check_told(&mut c, &mut told, x.path(), &at).await;
    for j in &told {
        let v = c.job(j.id).await.unwrap();
        if v.cancelled == 0 {
            let failed = usize::from(j.fails > 0);
            let want = (j.tasks - failed, failed);
            assert_eq!((v.succeeded, v.failed), want, "{at}: {v:?}");
        } else {
            let why = j.cancelled || v.cancel_reason.is_some();
            assert!(why, "{at}: cancelled for no reason: {v:?}");
        }
    }
    let all = c.status().await.unwrap().1.len();
    assert_eq!(all, told.len(), "{at}: a refused job exists");
    let logs = std::fs::read_dir(x.path()).unwrap();
    for f in logs.map(|f| f.unwrap().file_name()) {
        let known = told.iter().any(|j| *f == *j.id.to_string());
        assert!(known, "{at}: refused job {f:?} ran");
    }
    eprintln!("seed {seed}: {} jobs, {refused} refused", told.len());
}

/// `CMESH_FAULT_SEED=<n>` runs one seed instead.
#[tokio::test(flavor = "multi_thread")]
async fn random_storage_faults_never_break_a_promise() {
    let seeds = match std::env::var("CMESH_FAULT_SEED") {
        Ok(s) => vec![s.parse().unwrap()],
        Err(_) => (1..=6).collect(),
    };
    let runs: Vec<_> = seeds
        .into_iter()
        .map(|s| tokio::spawn(random_faults(s)))
        .collect();
    for r in runs {
        r.await.unwrap();
    }
}
