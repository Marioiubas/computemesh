//! End-to-end tests of 1.1 portable workloads: inputs, workspaces, outputs,
//! lease-fenced publication and data-connection authorization. Real
//! coordinator, real workers, real TLS, real processes.
#![cfg(unix)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use computemesh::artifacts::{Digest, Entry, Manifest, RelPath, StoreConfig};
use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig, Credentials};
use computemesh::hub::{candidate_owner, job_owner, Hub};
use computemesh::protocol::{
    features, read_msg, write_msg, DataPurpose, JobId, JobSpec, JobView, Msg, NodeInfo, TaskResult,
    TaskSpec, TaskStatus, PROTOCOL_VERSION,
};
use computemesh::scheduler::NEEDS_ARTIFACTS;
use computemesh::transfer::{self, Connector, DataConn};
use computemesh::transport::{self, ClientStream};
use computemesh::worker::{self, WorkerConfig};
use tokio::io::{ReadHalf, WriteHalf};
use tokio::task::JoinHandle;

struct Mesh {
    addr: SocketAddr,
    fp: String,
    creds: Credentials,
    dir: PathBuf,
    hub: Arc<Hub>,
    _tmp: Option<tempfile::TempDir>,
    handle: JoinHandle<anyhow::Result<()>>,
}

fn coord_cfg(dir: &Path, heartbeat_timeout: Duration, quota: Option<u64>) -> CoordinatorConfig {
    let mut cfg = CoordinatorConfig::new(dir);
    cfg.heartbeat_timeout = heartbeat_timeout;
    cfg.artifacts = StoreConfig {
        durable: false,
        max_total_bytes: quota.unwrap_or(1 << 30),
        eviction_min_idle: Duration::from_secs(3600),
        ..StoreConfig::default()
    };
    cfg
}

async fn start(dir: PathBuf, addr: &str, heartbeat_timeout: Duration, quota: Option<u64>) -> Mesh {
    let c = Coordinator::bind(addr, coord_cfg(&dir, heartbeat_timeout, quota))
        .await
        .unwrap();
    Mesh {
        addr: c.local_addr(),
        fp: c.fingerprint().to_string(),
        creds: c.credentials().clone(),
        hub: c.hub(),
        dir,
        _tmp: None,
        handle: tokio::spawn(c.run()),
    }
}

async fn coordinator(heartbeat_timeout: Duration) -> Mesh {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = start(
        tmp.path().to_path_buf(),
        "127.0.0.1:0",
        heartbeat_timeout,
        None,
    )
    .await;
    m._tmp = Some(tmp);
    m
}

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
    }
}

/// A 1.1 worker with an artifact cache in its own temp directory.
fn artifact_worker(
    m: &Mesh,
    name: &str,
    slots: u32,
) -> (JoinHandle<anyhow::Result<()>>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = WorkerConfig::new(
        m.addr.to_string(),
        &m.fp,
        &m.creds.worker_token,
        node(name, slots),
    );
    cfg.heartbeat = Duration::from_millis(100);
    cfg.state_dir = Some(tmp.path().to_path_buf());
    (tokio::spawn(worker::run(cfg)), tmp)
}

/// A worker without an artifact store (as a 1.0 worker looks).
fn plain_worker(m: &Mesh, name: &str) -> JoinHandle<anyhow::Result<()>> {
    let mut cfg = WorkerConfig::new(
        m.addr.to_string(),
        &m.fp,
        &m.creds.worker_token,
        node(name, 2),
    );
    cfg.heartbeat = Duration::from_millis(100);
    tokio::spawn(worker::run(cfg))
}

fn job(command: &str, n: i64) -> JobSpec {
    JobSpec {
        name: "art".into(),
        command: command.into(),
        start: 1,
        end: n,
        step: 1,
        cpus: 1,
        min_mem_mb: 0,
        mem_mb: 0,
        require_tags: vec![],
        max_attempts: 3,
        timeout_secs: Some(30),
        cwd: None,
        env: vec![],
        inputs: None,
        collect: vec![],
        max_output_bytes: None,
    }
}

async fn client(m: &Mesh) -> Client {
    Client::connect(&m.addr.to_string(), &m.fp, &m.creds.admin_token)
        .await
        .unwrap()
}

async fn wait_until(
    c: &mut Client,
    id: JobId,
    limit: Duration,
    done: impl Fn(&JobView) -> bool,
) -> JobView {
    let deadline = Instant::now() + limit;
    loop {
        let v = c.job(id).await.unwrap();
        if done(&v) {
            return v;
        }
        assert!(Instant::now() < deadline, "condition never held: {v:?}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_durable(c: &mut Client, id: JobId) -> JobView {
    wait_until(c, id, Duration::from_secs(30), |v| v.finished && v.durable).await
}

/// Writes the demo project: scene.blend, textures/{a,b}.png, big.bin (3
/// MiB + 7 bytes, so it crosses several 1 MiB chunks).
fn project(dir: &Path) -> Vec<transfer::InputArg> {
    std::fs::write(dir.join("scene.blend"), b"SCENE-v1\n").unwrap();
    std::fs::create_dir_all(dir.join("textures")).unwrap();
    std::fs::write(dir.join("textures/a.png"), b"AAAA").unwrap();
    std::fs::write(dir.join("textures/b.png"), b"BBBB").unwrap();
    let big: Vec<u8> = (0..(3 * 1024 * 1024 + 7))
        .map(|i| (i * 31 % 251) as u8)
        .collect();
    std::fs::write(dir.join("big.bin"), &big).unwrap();
    ["scene.blend", "textures", "big.bin"]
        .iter()
        .map(|p| transfer::parse_input_arg(dir.join(p).to_str().unwrap()).unwrap())
        .collect()
}

/// Uploads inputs as `cmesh submit --input` does; returns the report.
async fn upload(c: &Client, inputs: &[transfer::InputArg]) -> transfer::UploadReport {
    let inputs = inputs.to_vec();
    let prepared = tokio::task::spawn_blocking(move || transfer::prepare_inputs(&inputs))
        .await
        .unwrap()
        .unwrap();
    let mut conn = c.data_connector().connect().await.unwrap();
    transfer::upload_inputs(&mut conn, &prepared, &mut |_, _| {})
        .await
        .unwrap()
}

const RENDER: &str = "mkdir -p renders && cat scene.blend > renders/frame_{i}.png && \
                      ls textures >> renders/frame_{i}.png && cp big.bin renders/big_{i}.bin && \
                      echo scratch > not-collected.txt";

#[tokio::test(flavor = "multi_thread")]
async fn inputs_are_staged_outputs_fetched_and_resubmits_upload_nothing() {
    let m = coordinator(Duration::from_secs(5)).await;
    let (_a, wa) = artifact_worker(&m, "alpha", 2);
    let (_b, _wb) = artifact_worker(&m, "beta", 2);
    let mut c = client(&m).await;
    assert!(c.supports(features::ARTIFACTS));
    let src = tempfile::tempdir().unwrap();
    let inputs = project(src.path());

    let first = upload(&c, &inputs).await;
    assert_eq!(first.files, 4);
    assert_eq!(first.uploaded_bytes, first.total_bytes);
    let uploaded_after_first = m.hub.stats().unwrap().uploaded_bytes;
    assert!(uploaded_after_first >= first.total_bytes);

    let mut j = job(RENDER, 3);
    j.inputs = Some(first.manifest);
    j.collect = vec!["renders/*".into()];
    let (id, _) = c.submit(j.clone()).await.unwrap();
    let v = wait_durable(&mut c, id).await;
    assert_eq!(
        v.succeeded,
        3,
        "{:?}",
        c.job_tasks(id, false, true, None).await.unwrap()
    );

    // Fetch writes DIR/<index>/<path>, verified, nothing else.
    let out = tempfile::tempdir().unwrap();
    let r = transfer::fetch_job(&mut c, id, out.path(), None, false)
        .await
        .unwrap();
    assert_eq!((r.tasks, r.files, r.without_outputs), (3, 6, 0));
    let big = std::fs::read(src.path().join("big.bin")).unwrap();
    for i in 1..=3 {
        let frame =
            std::fs::read_to_string(out.path().join(format!("{i}/renders/frame_{i}.png"))).unwrap();
        assert_eq!(frame, "SCENE-v1\na.png\nb.png\n");
        assert_eq!(
            std::fs::read(out.path().join(format!("{i}/renders/big_{i}.bin"))).unwrap(),
            big
        );
        assert!(!out.path().join(format!("{i}/not-collected.txt")).exists());
    }
    // Only the task filter's directory is written; existing files need --force.
    let one = tempfile::tempdir().unwrap();
    let r = transfer::fetch_job(&mut c, id, one.path(), Some(2), false)
        .await
        .unwrap();
    assert_eq!(r.tasks, 1);
    assert!(one.path().join("2/renders/frame_2.png").exists() && !one.path().join("1").exists());
    let e = transfer::fetch_job(&mut c, id, one.path(), Some(2), false)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("--force"), "{e:#}");
    transfer::fetch_job(&mut c, id, one.path(), Some(2), true)
        .await
        .unwrap();

    // Same inputs again: zero input bytes cross the network.
    let before_second = m.hub.stats().unwrap().uploaded_bytes;
    let second = upload(&c, &inputs).await;
    assert_eq!(second.manifest, first.manifest);
    assert_eq!(second.uploaded_bytes, 0);
    assert_eq!(second.skipped_bytes, first.total_bytes, "{second:?}");
    assert_eq!(m.hub.stats().unwrap().uploaded_bytes, before_second);
    let (id2, _) = c.submit(j).await.unwrap();
    assert_eq!(wait_durable(&mut c, id2).await.succeeded, 3);
    // Workers reuse their cache; workspaces are removed after each task.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let ws = wa.path().join("workspaces");
    assert!(
        std::fs::read_dir(&ws).unwrap().next().is_none(),
        "workspace left behind"
    );
    // Published outputs are pinned by the job, candidates are gone.
    assert!(m
        .hub
        .store
        .owners_with_prefix("candidate:")
        .unwrap()
        .is_empty());
    assert!(!m.hub.store.pins(&job_owner(id)).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_without_artifacts_never_gets_an_artifact_job() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _old = plain_worker(&m, "old");
    let mut c = client(&m).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.status().await.unwrap().0.is_empty() {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut j = job("mkdir out && echo hi > out/x", 2);
    j.collect = vec!["out/*".into()];
    let (id, _) = c.submit(j).await.unwrap();
    // A plain job still runs on the old worker meanwhile.
    let (plain, _) = c.submit(job("true", 2)).await.unwrap();
    wait_until(&mut c, plain, Duration::from_secs(10), |v| v.finished).await;
    let v = c.job(id).await.unwrap();
    assert_eq!((v.pending, v.running), (2, 0), "{v:?}");
    assert_eq!(v.blocked_reasons, vec![NEEDS_ARTIFACTS.to_string()]);
    let (_, jobs, _) = c.status().await.unwrap();
    assert!(jobs.iter().any(|j| j.id == id && j.no_eligible_worker));

    let (_new, _d) = artifact_worker(&m, "new", 2);
    let v = wait_durable(&mut c, id).await;
    assert_eq!(v.succeeded, 2);
    let (_, tasks, _) = c.job_tasks(id, false, false, None).await.unwrap();
    assert!(tasks.iter().all(|t| t.worker.as_deref() == Some("new")));
}

/// A hand-driven worker speaking the protocol directly.
struct Rogue {
    rd: ReadHalf<ClientStream>,
    wr: WriteHalf<ClientStream>,
    id: u64,
    session: String,
}

async fn rogue(m: &Mesh, name: &str) -> Rogue {
    let tls = transport::connect(&m.addr.to_string(), &m.fp)
        .await
        .unwrap();
    let (mut rd, mut wr) = tokio::io::split(tls);
    let mut info = node(name, 1);
    info.features = vec![features::ARTIFACTS.into()];
    write_msg(
        &mut wr,
        &Msg::HelloWorker {
            version: PROTOCOL_VERSION,
            token: m.creds.worker_token.clone(),
            info,
        },
    )
    .await
    .unwrap();
    match read_msg(&mut rd).await.unwrap() {
        Some(Msg::Welcome {
            id,
            session: Some(session),
            ..
        }) => Rogue {
            rd,
            wr,
            id,
            session,
        },
        other => panic!("unexpected {other:?}"),
    }
}

impl Rogue {
    async fn assignment(&mut self) -> TaskSpec {
        loop {
            match read_msg(&mut self.rd).await.unwrap() {
                Some(Msg::Assign { task }) => return task,
                Some(_) => continue,
                None => panic!("coordinator hung up"),
            }
        }
    }

    fn connector(&self, m: &Mesh, worker_id: u64, session: &str, lease: u64) -> Connector {
        Connector {
            addr: m.addr.to_string(),
            fingerprint: m.fp.clone(),
            token: m.creds.worker_token.clone(),
            purpose: DataPurpose::Worker {
                worker_id,
                session: session.into(),
                lease,
            },
        }
    }

    async fn data(&self, m: &Mesh, lease: u64) -> DataConn {
        self.connector(m, self.id, &self.session, lease)
            .connect()
            .await
            .unwrap()
    }
}

async fn put_bytes(conn: &mut DataConn, data: &[u8], manifest: bool) -> anyhow::Result<Digest> {
    let d = Digest::of_bytes(data);
    let bytes = data.to_vec();
    let open = move |off: u64| -> std::io::Result<Box<dyn std::io::Read + Send>> {
        Ok(Box::new(std::io::Cursor::new(
            bytes[off as usize..].to_vec(),
        )))
    };
    conn.put(d, data.len() as u64, manifest, open, &mut |_| {})
        .await?;
    Ok(d)
}

fn manifest_of(files: &[(&str, &[u8])]) -> Manifest {
    Manifest::new(
        files
            .iter()
            .map(|(p, c)| Entry {
                digest: Digest::of_bytes(c),
                executable: false,
                path: RelPath::parse(p).unwrap(),
                size: c.len() as u64,
            })
            .collect(),
    )
    .unwrap()
}

/// Uploads `files` and their manifest as candidates of `lease`.
async fn upload_outputs(conn: &mut DataConn, files: &[(&str, &[u8])]) -> Digest {
    for (_, c) in files {
        put_bytes(conn, c, false).await.unwrap();
    }
    put_bytes(conn, &manifest_of(files).to_canonical_json(), true)
        .await
        .unwrap()
}

async fn wait_for<F: Fn() -> bool>(what: &str, f: F) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_lease_cannot_publish_outputs() {
    let m = coordinator(Duration::from_millis(400)).await;
    let mut c = client(&m).await;
    let mut j = job("mkdir -p out && echo GOOD > out/result.txt", 1);
    j.collect = vec!["out/*".into()];
    let mut r = rogue(&m, "zombie").await;
    let (id, _) = c.submit(j).await.unwrap();
    let task = r.assignment().await;

    // The zombie uploads complete, plausible outputs...
    let mut data = r.data(&m, task.lease).await;
    let bad = upload_outputs(&mut data, &[("out/result.txt", b"BAD\n")]).await;
    assert_eq!(
        m.hub
            .store
            .pins(&candidate_owner(task.lease))
            .unwrap()
            .len(),
        2
    );
    // ...then goes silent and is evicted by the heartbeat timeout.
    let hub = m.hub.clone();
    let lease = task.lease;
    wait_for("candidates of the evicted lease are unpinned", || {
        hub.store.pins(&candidate_owner(lease)).unwrap().is_empty()
    })
    .await;
    // Its data connection can do nothing more, and a late result is ignored.
    let e = put_bytes(&mut data, b"more", false).await.unwrap_err();
    assert!(format!("{e:#}").contains("not running"), "{e:#}");
    let mut late = TaskResult::for_task(&task, "zombie".into());
    late.success = true;
    late.exit_code = Some(0);
    late.outputs = Some(bad);
    let _ = write_msg(&mut r.wr, &Msg::TaskDone { result: late }).await;
    // A new data connection for that lease is refused outright.
    let e = r
        .connector(&m, r.id, &r.session, lease)
        .connect()
        .await
        .err()
        .unwrap();
    assert!(format!("{e:#}").contains("rejected"), "{e:#}");

    // A real worker reruns the task; only its outputs are published.
    let (_w, _d) = artifact_worker(&m, "real", 1);
    let v = wait_durable(&mut c, id).await;
    assert_eq!(v.succeeded, 1);
    let out = tempfile::tempdir().unwrap();
    transfer::fetch_job(&mut c, id, out.path(), None, false)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(out.path().join("1/out/result.txt")).unwrap(),
        b"GOOD\n"
    );
    let (_, tasks, _) = c.job_tasks(id, false, false, None).await.unwrap();
    assert_ne!(tasks[0].last.as_ref().unwrap().outputs, Some(bad));
    assert_eq!(tasks[0].worker.as_deref(), Some("real"));
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_killed_during_upload_reruns_and_only_the_accepted_lease_publishes() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let mut j = job("mkdir -p out && echo GOOD > out/result.txt", 1);
    j.collect = vec!["out/*".into()];
    let mut r = rogue(&m, "doomed").await;
    let (id, _) = c.submit(j).await.unwrap();
    let task = r.assignment().await;
    let mut data = r.data(&m, task.lease).await;
    // One output blob arrives; the manifest upload is cut off mid-stream.
    put_bytes(&mut data, b"BAD\n", false).await.unwrap();
    let half = manifest_of(&[("out/result.txt", b"BAD\n")]).to_canonical_json();
    let d = Digest::of_bytes(&half);
    let open = move |_: u64| -> std::io::Result<Box<dyn std::io::Read + Send>> {
        // Ends early: the "machine" dies after a few bytes.
        Ok(Box::new(std::io::Cursor::new(half[..10].to_vec())))
    };
    let partial = data.put(d, 1000, true, open, &mut |_| {}).await;
    assert!(partial.is_err());
    drop(data);
    drop(r); // killed: both connections close

    let lease = task.lease;
    let hub = m.hub.clone();
    wait_for("the dead lease's candidates are released", || {
        hub.store.pins(&candidate_owner(lease)).unwrap().is_empty()
    })
    .await;
    let (_w, _d) = artifact_worker(&m, "survivor", 1);
    let v = wait_durable(&mut c, id).await;
    assert_eq!(v.succeeded, 1);
    let (_, tasks, _) = c.job_tasks(id, false, false, None).await.unwrap();
    let last = tasks[0].last.as_ref().unwrap();
    assert!(last.attempt > 1, "the task must have been rerun");
    let out = tempfile::tempdir().unwrap();
    transfer::fetch_job(&mut c, id, out.path(), None, false)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(out.path().join("1/out/result.txt")).unwrap(),
        b"GOOD\n"
    );
    // The doomed lease's blob is referenced by nothing.
    let bad = Digest::of_bytes(b"BAD\n");
    assert!(m.hub.store.pin_owners(&bad).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn inputs_and_outputs_survive_a_coordinator_restart() {
    let first = coordinator(Duration::from_secs(5)).await;
    let (dir, addr) = (first.dir.clone(), first.addr);
    let c = client(&first).await;
    let src = tempfile::tempdir().unwrap();
    let report = upload(&c, &project(src.path())).await;
    let mut j = job(RENDER, 2);
    j.inputs = Some(report.manifest);
    j.collect = vec!["renders/frame_*".into()];
    let mut c = c;
    let (id, _) = c.submit(j).await.unwrap();
    // Crash between submit and completion (no worker ever ran it).
    first.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let second = start(dir.clone(), &addr.to_string(), Duration::from_secs(5), None).await;
    let (_w, _d) = artifact_worker(&second, "w", 2);
    let mut c = client(&second).await;
    assert_eq!(wait_durable(&mut c, id).await.succeeded, 2);
    second.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;

    // And the outputs are still fetchable after another restart.
    let third = start(dir, &addr.to_string(), Duration::from_secs(5), None).await;
    let mut c = client(&third).await;
    let out = tempfile::tempdir().unwrap();
    let r = transfer::fetch_job(&mut c, id, out.path(), None, false)
        .await
        .unwrap();
    assert_eq!((r.tasks, r.files), (2, 2));
    assert!(third
        .hub
        .store
        .owners_with_prefix("candidate:")
        .unwrap()
        .is_empty());
    drop(first);
}

#[tokio::test(flavor = "multi_thread")]
async fn corrupt_uploads_and_quota_overruns_are_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let m = start(
        tmp.path().to_path_buf(),
        "127.0.0.1:0",
        Duration::from_secs(5),
        Some(64 * 1024),
    )
    .await;
    let c = client(&m).await;
    let mut conn = c.data_connector().connect().await.unwrap();
    // Announce one digest, send other bytes.
    let claimed = Digest::of_bytes(b"what I said");
    let open = |_: u64| -> std::io::Result<Box<dyn std::io::Read + Send>> {
        Ok(Box::new(std::io::Cursor::new(b"what I sent!".to_vec())))
    };
    let e = conn
        .put(claimed, 12, false, open, &mut |_| {})
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("upload rejected"), "{e:#}");
    assert!(!m.hub.store.has(&claimed).unwrap());

    // Quota: 64 KiB. 40 KiB fits; another 40 KiB does not (fresh blobs are
    // not evictable), with an error that says so.
    let mut conn = c.data_connector().connect().await.unwrap();
    put_bytes(&mut conn, &vec![1u8; 40 * 1024], false)
        .await
        .unwrap();
    let e = put_bytes(&mut conn, &vec![2u8; 40 * 1024], false)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("quota exceeded"), "{e:#}");
    // Larger than the whole store.
    let e = put_bytes(&mut conn, &vec![3u8; 100 * 1024], false)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("limit"), "{e:#}");
    // A submit naming inputs that were never uploaded is refused.
    let mut c = c;
    let mut j = job("true", 1);
    j.inputs = Some(Digest::of_bytes(b"never uploaded"));
    let e = c.submit(j).await.unwrap_err();
    assert!(
        format!("{e:#}").contains("upload the inputs first"),
        "{e:#}"
    );
    drop(tmp);
}

#[tokio::test(flavor = "multi_thread")]
async fn path_traversal_is_rejected_everywhere() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    // --input DEST
    for bad in ["x:../up", "x:a/../../up", "dir:/abs"] {
        assert!(transfer::parse_input_arg(bad).is_err(), "{bad}");
    }
    // --collect patterns
    for bad in ["../*", "/etc/*", "a/../../b", "C:/x"] {
        let mut j = job("true", 1);
        j.collect = vec![bad.into()];
        let e = c.submit(j).await.unwrap_err();
        assert!(format!("{e:#}").contains("collect pattern"), "{bad}: {e:#}");
    }
    // cwd and inputs together.
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("f"), b"f").unwrap();
    let rep = upload(
        &c,
        &[transfer::parse_input_arg(src.path().join("f").to_str().unwrap()).unwrap()],
    )
    .await;
    let mut j = job("true", 1);
    j.inputs = Some(rep.manifest);
    j.cwd = Some("/tmp".into());
    assert!(c.submit(j).await.is_err());

    // An output "manifest" naming ../evil: the hub refuses it as a
    // manifest, and a worker reporting it as outputs fails the attempt.
    let mut j = job("true", 1);
    j.collect = vec!["*".into()];
    j.max_attempts = 1;
    let mut r = rogue(&m, "evil").await;
    let (id, _) = c.submit(j).await.unwrap();
    let task = r.assignment().await;
    let mut data = r.data(&m, task.lease).await;
    let ok = manifest_of(&[("evil", b"x")]).to_canonical_json();
    let evil = String::from_utf8(ok)
        .unwrap()
        .replace("\"evil\"", "\"../evil\"");
    put_bytes(&mut data, b"x", false).await.unwrap();
    let e = put_bytes(&mut data, evil.as_bytes(), true)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("not a valid manifest"), "{e:#}");
    // Smuggled in as a plain blob instead:
    let evil_digest = put_bytes(&mut data, evil.as_bytes(), false).await.unwrap();
    let mut res = TaskResult::for_task(&task, "evil".into());
    res.success = true;
    res.exit_code = Some(0);
    res.outputs = Some(evil_digest);
    write_msg(&mut r.wr, &Msg::TaskDone { result: res })
        .await
        .unwrap();
    let v = wait_until(&mut c, id, Duration::from_secs(10), |v| v.finished).await;
    assert_eq!(v.failed, 1);
    let (_, tasks, _) = c.job_tasks(id, false, false, None).await.unwrap();
    let last = tasks[0].last.as_ref().unwrap();
    assert!(last.outputs.is_none());
    assert!(
        last.error.as_deref().unwrap().contains("outputs rejected"),
        "{last:?}"
    );
    assert!(m.hub.store.pins(&job_owner(id)).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_tokens_reach_only_their_own_leases_inputs() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("mine.txt"), b"mine").unwrap();
    std::fs::write(src.path().join("theirs.txt"), b"theirs").unwrap();
    let arg = |n: &str| transfer::parse_input_arg(src.path().join(n).to_str().unwrap()).unwrap();
    let mine = upload(&c, &[arg("mine.txt")]).await;
    let theirs = upload(&c, &[arg("theirs.txt")]).await;

    let mut a = rogue(&m, "a").await;
    let mut j = job("true", 1);
    j.inputs = Some(mine.manifest);
    let (_ja, _) = c.submit(j).await.unwrap();
    let ta = a.assignment().await;
    let mut b = rogue(&m, "b").await;
    let mut j = job("true", 1);
    j.inputs = Some(theirs.manifest);
    let (_jb, _) = c.submit(j).await.unwrap();
    let tb = b.assignment().await;

    let mut conn = a.data(&m, ta.lease).await;
    // Its own inputs: yes.
    let got = conn.get_manifest(mine.manifest).await.unwrap();
    let own_blob = got.entries()[0].digest;
    assert_eq!(conn.get_begin(own_blob, false, 0).await.unwrap(), 4);
    while conn.next_chunk().await.unwrap().is_some() {}
    // Another job's inputs, though referenced by a job: no.
    let theirs_blob = Digest::of_bytes(b"theirs");
    for (d, manifest) in [(theirs_blob, false), (theirs.manifest, true)] {
        let mut conn = a.data(&m, ta.lease).await;
        let e = conn.get_begin(d, manifest, 0).await.unwrap_err();
        assert!(format!("{e:#}").contains("not authorized"), "{e:#}");
    }
    // A task without collect cannot upload or pin candidates.
    let mut conn = a.data(&m, ta.lease).await;
    let e = put_bytes(&mut conn, b"junk", false).await.unwrap_err();
    assert!(format!("{e:#}").contains("not authorized"), "{e:#}");
    let mut conn = a.data(&m, ta.lease).await;
    assert!(conn.missing(&[theirs_blob]).await.is_err());

    // Acting for b's lease: with a's id, the lease is not a's...
    let e = a
        .connector(&m, a.id, &a.session, tb.lease)
        .connect()
        .await
        .err()
        .unwrap();
    assert!(format!("{e:#}").contains("not running"), "{e:#}");
    // ...and claiming b's id needs b's session secret.
    let e = a
        .connector(&m, b.id, &a.session, tb.lease)
        .connect()
        .await
        .err()
        .unwrap();
    assert!(format!("{e:#}").contains("invalid token"), "{e:#}");
    // The admin token is not a worker token, and the reverse.
    let mut wrong = a.connector(&m, a.id, &a.session, ta.lease);
    wrong.token = m.creds.admin_token.clone();
    assert!(wrong.connect().await.is_err());
    let admin_with_worker_token = Connector {
        purpose: DataPurpose::Admin,
        ..a.connector(&m, a.id, &a.session, ta.lease)
    };
    assert!(admin_with_worker_token.connect().await.is_err());

    // Admins may download what jobs reference, but not arbitrary uploads.
    let mut admin = c.data_connector().connect().await.unwrap();
    admin.get_manifest(theirs.manifest).await.unwrap();
    let stray = put_bytes(&mut admin, b"uploaded, never submitted", false)
        .await
        .unwrap();
    let e = admin.get_begin(stray, false, 0).await.unwrap_err();
    assert!(format!("{e:#}").contains("not authorized"), "{e:#}");
    drop((a.wr, b.wr));
}

#[tokio::test(flavor = "multi_thread")]
async fn fetch_refuses_to_write_outside_its_directory() {
    let m = coordinator(Duration::from_secs(5)).await;
    let (_w, _d) = artifact_worker(&m, "w", 1);
    let mut c = client(&m).await;
    let mut j = job("mkdir -p sub && echo data > sub/file.txt", 1);
    j.collect = vec!["sub/*.txt".into()];
    let (id, _) = c.submit(j).await.unwrap();
    wait_durable(&mut c, id).await;

    let tmp = tempfile::tempdir().unwrap();
    let outside = tmp.path().join("outside");
    std::fs::create_dir(&outside).unwrap();
    let out = tmp.path().join("out");
    std::fs::create_dir(&out).unwrap();
    // A planted symlink where the task directory goes...
    std::os::unix::fs::symlink(&outside, out.join("1")).unwrap();
    let e = transfer::fetch_job(&mut c, id, &out, None, true)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("symlink"), "{e:#}");
    // ...or deeper, where the file's directory goes.
    std::fs::remove_file(out.join("1")).unwrap();
    std::fs::create_dir(out.join("1")).unwrap();
    std::os::unix::fs::symlink(&outside, out.join("1/sub")).unwrap();
    let e = transfer::fetch_job(&mut c, id, &out, None, true)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("symlink"), "{e:#}");
    assert!(
        std::fs::read_dir(&outside).unwrap().next().is_none(),
        "wrote outside --out"
    );
    // Without the trap it works.
    std::fs::remove_file(out.join("1/sub")).unwrap();
    transfer::fetch_job(&mut c, id, &out, None, false)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(out.join("1/sub/file.txt")).unwrap(),
        b"data\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn outputs_over_the_limit_fail_the_attempt() {
    let m = coordinator(Duration::from_secs(5)).await;
    let (_w, _d) = artifact_worker(&m, "w", 1);
    let mut c = client(&m).await;
    let mut j = job("head -c 5000 /dev/zero > big.out", 1);
    j.collect = vec!["*.out".into()];
    j.max_output_bytes = Some(1000);
    j.max_attempts = 1;
    let (id, _) = c.submit(j).await.unwrap();
    let v = wait_until(&mut c, id, Duration::from_secs(20), |v| v.finished).await;
    assert_eq!(v.failed, 1);
    let (_, tasks, _) = c.job_tasks(id, false, false, None).await.unwrap();
    let err = tasks[0].last.as_ref().unwrap().error.clone().unwrap();
    assert!(err.contains("collecting outputs"), "{err}");
    let status = c.artifact_status().await.unwrap();
    assert!(status.max_total_bytes > 0);
    // Admin-triggered GC deletes only unreferenced blobs and reports them.
    let before = m.hub.stats().unwrap().blob_count;
    let (deleted, _, _) = c.artifact_gc(0).await.unwrap();
    assert_eq!(m.hub.stats().unwrap().blob_count, before - deleted as u64);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_stops_an_artifact_task_and_releases_its_candidates() {
    let m = coordinator(Duration::from_secs(5)).await;
    let (_w, wd) = artifact_worker(&m, "w", 1);
    let mut c = client(&m).await;
    let mut j = job("mkdir out && echo x > out/a && sleep 30", 1);
    j.collect = vec!["out/*".into()];
    let (id, _) = c.submit(j).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.running == 1).await;
    c.cancel(id).await.unwrap();
    let v = wait_until(&mut c, id, Duration::from_secs(10), |v| v.finished).await;
    assert_eq!(v.cancelled, 1);
    let ws = wd.path().join("workspaces");
    wait_for("the cancelled task's workspace is removed", || {
        std::fs::read_dir(&ws).unwrap().next().is_none()
    })
    .await;
    assert!(m
        .hub
        .store
        .owners_with_prefix("candidate:")
        .unwrap()
        .is_empty());
    let (_, tasks, _) = c.job_tasks(id, false, false, None).await.unwrap();
    assert_eq!(tasks[0].status, TaskStatus::Cancelled);
    assert!(tasks[0].last.as_ref().is_none_or(|r| r.outputs.is_none()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_cannot_release_or_publish_another_workers_lease() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let mut a = rogue(&m, "a").await;
    let mut b = rogue(&m, "b").await;
    let mut j = job("true", 2);
    j.collect = vec!["out/*".into()];
    j.max_attempts = 1;
    let (id, _) = c.submit(j).await.unwrap();
    let ta = a.assignment().await;
    let tb = b.assignment().await;
    let mut data = b.data(&m, tb.lease).await;
    let md = upload_outputs(&mut data, &[("out/b.txt", b"from b")]).await;
    assert_eq!(
        m.hub.store.pins(&candidate_owner(tb.lease)).unwrap().len(),
        2
    );

    // a reports success for b's task, with b's outputs, under b's lease.
    let mut forged = TaskResult::for_task(&tb, "a".into());
    forged.success = true;
    forged.exit_code = Some(0);
    forged.outputs = Some(md);
    write_msg(&mut a.wr, &Msg::TaskDone { result: forged })
        .await
        .unwrap();
    // Then a failure of its own task, processed after the forged one.
    let mut own = TaskResult::for_task(&ta, "a".into());
    own.error = Some("gave up".into());
    write_msg(&mut a.wr, &Msg::TaskDone { result: own })
        .await
        .unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.running == 1).await;
    assert_eq!(
        m.hub.store.pins(&candidate_owner(tb.lease)).unwrap().len(),
        2,
        "b's candidates must survive a's forged result"
    );
    assert!(m.hub.store.pins(&job_owner(id)).unwrap().is_empty());
    // b's own result publishes them.
    let mut real = TaskResult::for_task(&tb, "b".into());
    real.success = true;
    real.exit_code = Some(0);
    real.outputs = Some(md);
    write_msg(&mut b.wr, &Msg::TaskDone { result: real })
        .await
        .unwrap();
    // Publication pins job:<id> first, then releases the candidates.
    let hub = m.hub.clone();
    wait_for(
        "b's outputs are published and its candidates released",
        || {
            hub.store.pins(&job_owner(id)).unwrap().len() == 2
                && hub
                    .store
                    .pins(&candidate_owner(tb.lease))
                    .unwrap()
                    .is_empty()
        },
    )
    .await;
}
