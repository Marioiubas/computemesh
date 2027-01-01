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
    features, read_msg, write_msg, DataPurpose, HealthCheck, JobId, JobSpec, JobView, Msg,
    NodeInfo, Probe, ServiceSpec, TaskResult, TaskSpec, TaskStatus, PROTOCOL_VERSION,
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
        gpus: vec![],
        cpu_model: None,
        broker: None,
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
        gpus: 0,
        vram_mb: 0,
        after: vec![],
        inputs_from: vec![],
        service: None,
        isolation: Default::default(),
        broker: None,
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
    let mut info = node(name, 1);
    info.features = vec![features::ARTIFACTS.into()];
    rogue_with(m, info).await
}

async fn rogue_with(m: &Mesh, info: NodeInfo) -> Rogue {
    let tls = transport::connect(&m.addr.to_string(), &m.fp)
        .await
        .unwrap();
    let (mut rd, mut wr) = tokio::io::split(tls);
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
    // Long enough for a slow machine to upload before the eviction.
    let m = coordinator(Duration::from_secs(3)).await;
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

/// File names below `dir`, sorted.
fn names(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    v.sort();
    v
}

/// Issue #3: `cmesh fetch --flatten` writes `DIR/<file name>`.
#[tokio::test(flavor = "multi_thread")]
async fn a_flat_fetch_writes_every_file_directly_into_the_directory() {
    let m = coordinator(Duration::from_secs(5)).await;
    let (_w, _d) = artifact_worker(&m, "w", 2);
    let mut c = client(&m).await;
    let mut j = job(
        "mkdir -p frames/deep && echo {i} > frames/frame_{i}.png && \
         echo log {i} > frames/deep/log_{i}.txt && chmod +x frames/deep/log_{i}.txt",
        3,
    );
    j.collect = vec!["frames/**".into()];
    let (id, _) = c.submit(j).await.unwrap();
    assert_eq!(wait_durable(&mut c, id).await.succeeded, 3);

    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out");
    let r = transfer::fetch_job_flat(&mut c, id, &out, None, false)
        .await
        .unwrap();
    assert_eq!((r.fetched.tasks, r.fetched.files, r.left_out), (3, 6, 0));
    assert_eq!(
        names(&out),
        [
            "frame_1.png",
            "frame_2.png",
            "frame_3.png",
            "log_1.txt",
            "log_2.txt",
            "log_3.txt"
        ]
    );
    assert_eq!(std::fs::read(out.join("frame_2.png")).unwrap(), b"2\n");
    use std::os::unix::fs::PermissionsExt;
    let mode = |n: &str| std::fs::metadata(out.join(n)).unwrap().permissions().mode() & 0o777;
    assert_eq!((mode("log_2.txt"), mode("frame_2.png")), (0o755, 0o644));

    // Files that exist already need --force, as without --flatten.
    let e = transfer::fetch_job_flat(&mut c, id, &out, None, false)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("already exists"), "{e:#}");
    std::fs::write(out.join("frame_2.png"), b"old").unwrap();
    transfer::fetch_job_flat(&mut c, id, &out, None, true)
        .await
        .unwrap();
    assert_eq!(std::fs::read(out.join("frame_2.png")).unwrap(), b"2\n");

    // --task still selects one task.
    let one = tmp.path().join("one");
    let r = transfer::fetch_job_flat(&mut c, id, &one, Some(2), false)
        .await
        .unwrap();
    assert_eq!((r.fetched.tasks, r.fetched.files), (1, 2));
    assert_eq!(names(&one), ["frame_2.png", "log_2.txt"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flat_fetch_refuses_equal_file_names_before_writing_anything() {
    let m = coordinator(Duration::from_secs(5)).await;
    let (_w, _d) = artifact_worker(&m, "w", 2);
    let mut c = client(&m).await;
    let mut j = job(
        "mkdir -p a b && echo result {i} > a/result.json && echo own > b/own_{i}.txt",
        3,
    );
    j.collect = vec!["a/*".into(), "b/*".into()];
    let (id, _) = c.submit(j).await.unwrap();
    assert_eq!(wait_durable(&mut c, id).await.succeeded, 3);

    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out");
    let e = transfer::fetch_job_flat(&mut c, id, &out, None, false)
        .await
        .unwrap_err();
    let e = format!("{e:#}");
    assert!(
        e.contains("result.json: 1/a/result.json, 2/a/result.json, 3/a/result.json"),
        "{e}"
    );
    assert!(e.contains("--force") && !e.contains("own_1.txt"), "{e}");
    assert!(!out.exists(), "wrote something before refusing");

    // --force keeps the highest task index, and says how many it left out.
    let r = transfer::fetch_job_flat(&mut c, id, &out, None, true)
        .await
        .unwrap();
    assert_eq!((r.fetched.tasks, r.fetched.files, r.left_out), (3, 4, 2));
    assert_eq!(
        names(&out),
        ["own_1.txt", "own_2.txt", "own_3.txt", "result.json"]
    );
    assert_eq!(
        std::fs::read(out.join("result.json")).unwrap(),
        b"result 3\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flat_fetch_stays_in_its_directory_and_never_merges_names() {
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
    std::fs::write(outside.join("victim"), b"untouched").unwrap();
    // A planted symlink under the file's name, or as the directory itself.
    let out = tmp.path().join("out");
    std::fs::create_dir(&out).unwrap();
    std::os::unix::fs::symlink(outside.join("victim"), out.join("file.txt")).unwrap();
    let link = tmp.path().join("link");
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    // A directory under the file's name is not replaced either.
    let taken = tmp.path().join("taken");
    std::fs::create_dir_all(taken.join("file.txt")).unwrap();
    for dir in [&out, &link, &taken] {
        transfer::fetch_job_flat(&mut c, id, dir, None, true)
            .await
            .unwrap_err();
    }
    assert_eq!(names(&outside), ["victim"]);
    assert_eq!(std::fs::read(outside.join("victim")).unwrap(), b"untouched");

    // Two tasks whose names differ only by Unicode normalisation: both
    // files where the filesystem keeps them apart, otherwise an error.
    let mut j = job(
        "if [ {i} = 1 ]; then n=$(printf 'caf\\303\\251'); else n=$(printf 'cafe\\314\\201'); fi; \
         mkdir out && echo {i} > \"out/$n.txt\"",
        2,
    );
    j.collect = vec!["out/*".into()];
    let (id, _) = c.submit(j).await.unwrap();
    assert_eq!(wait_durable(&mut c, id).await.succeeded, 2);
    std::fs::write(tmp.path().join("caf\u{e9}"), b"x").unwrap();
    let conflates = tmp.path().join("cafe\u{301}").exists();
    for force in [false, true] {
        let out = tempfile::tempdir().unwrap();
        let r = transfer::fetch_job_flat(&mut c, id, out.path(), None, force).await;
        if conflates {
            let e = format!("{:#}", r.unwrap_err());
            assert!(e.contains("refusing to merge"), "{e}");
            assert_eq!(names(out.path()).len(), 1);
        } else {
            assert_eq!(r.unwrap().fetched.files, 2);
            assert_eq!(names(out.path()).len(), 2);
        }
    }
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
    let mut j = job("mkdir out && echo x > out/a && echo made; sleep 30", 1);
    j.collect = vec!["out/*".into()];
    let (id, _) = c.submit(j).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.running == 1).await;
    let made = wd.path().join(format!("workspaces/job-{id}/task-0"));
    wait_for("the task has written its output", || {
        std::fs::read_dir(&made)
            .is_ok_and(|mut d| d.any(|l| l.unwrap().path().join("out/a").exists()))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await; // it prints right after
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
    // The worker removes the workspace and reports the result at the same
    // time, so the result can arrive a moment later.
    let deadline = Instant::now() + Duration::from_secs(10);
    let r = loop {
        let (_, mut tasks, _) = c.job_tasks(id, false, true, None).await.unwrap();
        assert_eq!(tasks[0].status, TaskStatus::Cancelled);
        if let Some(r) = tasks[0].last.take() {
            break r;
        }
        assert!(Instant::now() < deadline, "the result never arrived");
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(r.outputs.is_none());
    assert_eq!(r.stdout_tail, "made\n");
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

// ============ regressions from the 1.1 adversarial review (review 11) ============

/// Serves `data[..gate_at]`, then blocks until `go` fires, then the rest.
struct GatedReader {
    data: Vec<u8>,
    pos: usize,
    gate_at: usize,
    go: Option<std::sync::mpsc::Receiver<()>>,
}

impl std::io::Read for GatedReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.gate_at {
            if let Some(rx) = self.go.take() {
                let _ = rx.recv();
            }
        }
        let end = if self.go.is_some() {
            self.gate_at
        } else {
            self.data.len()
        };
        let n = buf.len().min(end - self.pos);
        buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// 3 MiB + 11 bytes: crosses several 1 MiB chunks.
fn big(seed: u8) -> Vec<u8> {
    (0..(3 * 1024 * 1024 + 11))
        .map(|i| ((i * 7) as u8) ^ seed)
        .collect()
}

type PutTask = JoinHandle<anyhow::Result<transfer::PutOutcome>>;

/// Starts `conn.put` of `data` on a task that stalls after 1 MiB until the
/// returned sender fires. Also returns the offset the hub asked for.
fn gated_put(
    mut conn: DataConn,
    data: Vec<u8>,
) -> (
    PutTask,
    std::sync::mpsc::Sender<()>,
    Arc<std::sync::Mutex<Option<u64>>>,
) {
    let d = Digest::of_bytes(&data);
    let len = data.len() as u64;
    let (tx, rx) = std::sync::mpsc::channel();
    let asked = Arc::new(std::sync::Mutex::new(None));
    let rd = std::sync::Mutex::new(Some(GatedReader {
        data,
        pos: 0,
        gate_at: 1 << 20,
        go: Some(rx),
    }));
    let a = asked.clone();
    let open = move |off: u64| -> std::io::Result<Box<dyn std::io::Read + Send>> {
        *a.lock().unwrap() = Some(off);
        let mut r = rd.lock().unwrap().take().unwrap();
        r.pos = off as usize;
        Ok(Box::new(r))
    };
    let h = tokio::spawn(async move { conn.put(d, len, false, open, &mut |_| {}).await });
    (h, tx, asked)
}

/// Finding 1: two senders of the same new blob used to share one upload,
/// so the second resumed at the first's offset and both wrote into it: one
/// of them failed (`was closed` / `exceeds declared size`). Each sender now
/// streams its own copy, both get `stored`, and the blob is intact.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_uploads_of_the_same_new_blob_all_succeed() {
    let m = coordinator(Duration::from_secs(5)).await;
    let c = client(&m).await;
    let data = big(2);
    let d = Digest::of_bytes(&data);
    let a = c.data_connector().connect().await.unwrap();
    let mut b = c.data_connector().connect().await.unwrap();
    // A sends 1 MiB and stalls...
    let (pa, go, a_offset) = gated_put(a, data.clone());
    // Wait until the hub has really started A's upload (it asked A for an
    // offset and holds a reservation). A fixed sleep was flaky under load:
    // B could finish first and A would never be asked for an offset.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while a_offset.lock().unwrap().is_none() || m.hub.stats().unwrap().active_uploads == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "A's upload never started"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // ...while B uploads the whole blob from the start, independently.
    let bytes = data.clone();
    let b_offset = Arc::new(std::sync::Mutex::new(None));
    let bo = b_offset.clone();
    let open_b = move |off: u64| -> std::io::Result<Box<dyn std::io::Read + Send>> {
        *bo.lock().unwrap() = Some(off);
        Ok(Box::new(std::io::Cursor::new(
            bytes[off as usize..].to_vec(),
        )))
    };
    let rb = b
        .put(d, data.len() as u64, false, open_b, &mut |_| {})
        .await;
    assert_eq!(
        *b_offset.lock().unwrap(),
        Some(0),
        "B must not join A's upload"
    );
    assert_eq!(rb.unwrap().sent, data.len() as u64);
    assert!(m.hub.store.has(&d).unwrap());
    // A learns mid-stream that the blob exists; it finishes and is told
    // `stored` too (after its own bytes were verified).
    go.send(()).unwrap();
    pa.await.unwrap().unwrap();
    assert_eq!(*a_offset.lock().unwrap(), Some(0));
    assert!(m.hub.store.verify(&d).unwrap());
    let st = m.hub.stats().unwrap();
    assert_eq!((st.active_uploads, st.reserved_bytes), (0, 0));

    // Four senders at once, none gated: all succeed.
    let data = big(3);
    let d = Digest::of_bytes(&data);
    let mut puts = Vec::new();
    for _ in 0..4 {
        let mut conn = c.data_connector().connect().await.unwrap();
        let bytes = data.clone();
        puts.push(tokio::spawn(async move {
            let open = move |off: u64| -> std::io::Result<Box<dyn std::io::Read + Send>> {
                Ok(Box::new(std::io::Cursor::new(
                    bytes[off as usize..].to_vec(),
                )))
            };
            conn.put(d, 3 * 1024 * 1024 + 11, false, open, &mut |_| {})
                .await
        }));
    }
    for p in puts {
        p.await.unwrap().unwrap();
    }
    assert!(m.hub.store.verify(&d).unwrap());
    assert_eq!(m.hub.stats().unwrap().reserved_bytes, 0);

    // A dropped sender still resumes its own partial upload.
    let data = big(4);
    let d = Digest::of_bytes(&data);
    let conn = c.data_connector().connect().await.unwrap();
    let (pa, go, _) = gated_put(conn, data.clone());
    // Wait until the hub has written A's first 1 MiB to its temp file. A
    // fixed sleep was flaky under load: the connection could be dropped
    // before any byte arrived, and the resume then rightly started at 0.
    let tmp_dir = m.hub.store.root().join("tmp");
    let received = move || {
        std::fs::read_dir(&tmp_dir)
            .map(|rd| {
                rd.filter_map(|e| e.ok()?.metadata().ok())
                    .map(|md| md.len())
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0)
    };
    wait_for("1 MiB of the upload has arrived", || received() >= 1 << 20).await;
    pa.abort(); // the connection drops after 1 MiB
    drop(go);
    let hub = m.hub.clone();
    wait_for("the partial upload is released", || {
        hub.stats().unwrap().active_uploads == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut conn = c.data_connector().connect().await.unwrap();
    let bytes = data.clone();
    let open = move |off: u64| -> std::io::Result<Box<dyn std::io::Read + Send>> {
        assert!(off > 0, "resumes where the dropped connection stopped");
        Ok(Box::new(std::io::Cursor::new(
            bytes[off as usize..].to_vec(),
        )))
    };
    let r = conn
        .put(d, data.len() as u64, false, open, &mut |_| {})
        .await
        .unwrap();
    assert!(r.sent < data.len() as u64);
    assert!(m.hub.store.verify(&d).unwrap());
}

/// Stalls a 3 MiB candidate upload of `r`'s lease after 1 MiB.
async fn stalled_candidate_upload(
    m: &Mesh,
    r: &Rogue,
    lease: u64,
) -> (Digest, PutTask, std::sync::mpsc::Sender<()>) {
    let junk = big(1);
    let jd = Digest::of_bytes(&junk);
    let conn = r.data(m, lease).await;
    let (put, go, _) = gated_put(conn, junk);
    let hub = m.hub.clone();
    wait_for("the upload is under way", || {
        hub.stats().unwrap().active_uploads == 1
    })
    .await;
    (jd, put, go)
}

/// Finding 2: an upload that finished after its lease was released used to
/// re-pin `candidate:<lease>`, and nothing ever unpinned it. Now the late
/// pin is undone, so the blob is collectable.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_finishing_after_its_lease_ended_leaves_nothing_pinned() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let mut j = job("true", 1);
    j.collect = vec!["out/*".into()];
    let mut r = rogue(&m, "leaky").await;
    let (id, _) = c.submit(j).await.unwrap();
    let task = r.assignment().await;
    let mut d1 = r.data(&m, task.lease).await;
    let md = upload_outputs(&mut d1, &[("out/ok.txt", b"ok")]).await;
    let (jd, put, go) = stalled_candidate_upload(&m, &r, task.lease).await;
    // The result is accepted: published, candidates released.
    let mut res = TaskResult::for_task(&task, "leaky".into());
    res.success = true;
    res.exit_code = Some(0);
    res.outputs = Some(md);
    write_msg(&mut r.wr, &Msg::TaskDone { result: res })
        .await
        .unwrap();
    assert_eq!(wait_durable(&mut c, id).await.succeeded, 1);
    let (hub, lease) = (m.hub.clone(), task.lease);
    wait_for("released", || {
        hub.store.pins(&candidate_owner(lease)).unwrap().is_empty()
    })
    .await;
    // Now the stalled upload completes.
    go.send(()).unwrap();
    let _ = put.await.unwrap();
    assert!(m
        .hub
        .store
        .pins(&candidate_owner(lease))
        .unwrap()
        .is_empty());
    assert!(m.hub.store.pin_owners(&jd).unwrap().is_empty());
    m.hub.gc(Duration::ZERO).unwrap();
    assert!(
        !m.hub.store.has(&jd).unwrap(),
        "the late blob is collectable"
    );
    assert_eq!(m.hub.stats().unwrap().reserved_bytes, 0);
    // The published outputs are untouched.
    assert_eq!(m.hub.store.pins(&job_owner(id)).unwrap().len(), 2);
}

/// Finding 2, eviction variant: the worker goes silent and is evicted while
/// an upload is in flight; the upload completing afterwards pins nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_evicted_workers_late_upload_is_unpinned_and_collectable() {
    // The rogue never heartbeats, so it must still be connected when its
    // data connection opens: 400 ms was too short on a loaded machine (the
    // eviction came first and the upload was refused), 2 s is not.
    let m = coordinator(Duration::from_secs(2)).await;
    let mut c = client(&m).await;
    let mut j = job("true", 1);
    j.collect = vec!["out/*".into()];
    let mut r = rogue(&m, "evicted").await;
    let (id, _) = c.submit(j).await.unwrap();
    let task = r.assignment().await;
    let (jd, put, go) = stalled_candidate_upload(&m, &r, task.lease).await;
    // Silent: evicted by the heartbeat timeout, the task requeued.
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.running == 0).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    go.send(()).unwrap();
    let _ = put.await.unwrap();
    let lease = task.lease;
    assert!(m
        .hub
        .store
        .pins(&candidate_owner(lease))
        .unwrap()
        .is_empty());
    m.hub.gc(Duration::ZERO).unwrap();
    assert!(!m.hub.store.has(&jd).unwrap());
    assert_eq!(m.hub.stats().unwrap().reserved_bytes, 0);
    drop(r);
}

/// Finding 3: one lease could hold all 64 data-connection slots and starve
/// everyone, admins included. Now a lease gets at most 4, and admins have
/// their own pool.
#[tokio::test(flavor = "multi_thread")]
async fn one_lease_cannot_starve_data_connections() {
    let m = coordinator(Duration::from_secs(60)).await;
    let mut c = client(&m).await;
    let mut j = job("true", 1);
    j.collect = vec!["out/*".into()];
    let mut r = rogue(&m, "hog").await;
    let _ = c.submit(j).await.unwrap();
    let task = r.assignment().await;
    let mut held = Vec::new();
    for _ in 0..computemesh::hub::MAX_CONNS_PER_LEASE {
        held.push(r.data(&m, task.lease).await);
    }
    // The fifth is refused as busy (after the client's bounded retries).
    let t = Instant::now();
    let e = r
        .connector(&m, r.id, &r.session, task.lease)
        .connect()
        .await
        .err()
        .unwrap();
    assert!(format!("{e:#}").contains("busy"), "{e:#}");
    assert!(t.elapsed() < Duration::from_secs(15), "{:?}", t.elapsed());
    assert_eq!(
        m.hub.lease_connections(task.lease),
        computemesh::hub::MAX_CONNS_PER_LEASE
    );
    // Admins are not affected.
    let t = Instant::now();
    let mut admin = c.data_connector().connect().await.unwrap();
    assert!(t.elapsed() < Duration::from_secs(2));
    put_bytes(&mut admin, b"still works", false).await.unwrap();
    // A busy refusal is retried: once a slot frees up, the next one gets in.
    let conn = r.connector(&m, r.id, &r.session, task.lease);
    let late = tokio::spawn(async move { conn.connect().await.map(|_| ()) });
    tokio::time::sleep(Duration::from_millis(300)).await;
    held.pop();
    late.await.unwrap().unwrap();
}

/// Finding 6: a worker's `missing` used to tell it whether any blob existed
/// on the hub (and pinned it). Now a worker learns presence only for its
/// own inputs and candidates, and must send the bytes of anything else.
#[tokio::test(flavor = "multi_thread")]
async fn missing_is_no_oracle_for_workers_and_pins_nothing_else() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let mut a = c.data_connector().connect().await.unwrap();
    let secret = put_bytes(&mut a, b"password=hunter2\n", false)
        .await
        .unwrap();
    // Admins keep their deduplication.
    assert!(a.missing(&[secret]).await.unwrap().is_empty());
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("in.txt"), b"an input").unwrap();
    let inputs = upload(
        &c,
        &[transfer::parse_input_arg(src.path().join("in.txt").to_str().unwrap()).unwrap()],
    )
    .await;
    let mut j = job("true", 1);
    j.collect = vec!["out/*".into()];
    j.inputs = Some(inputs.manifest);
    let mut r = rogue(&m, "probe").await;
    let _ = c.submit(j).await.unwrap();
    let task = r.assignment().await;
    let mut d = r.data(&m, task.lease).await;
    let guess_wrong = Digest::of_bytes(b"password=123456\n");
    let input_blob = Digest::of_bytes(b"an input");
    let mut expect = vec![secret, guess_wrong];
    expect.sort();
    assert_eq!(
        d.missing(&[secret, guess_wrong, input_blob]).await.unwrap(),
        expect
    );
    assert_eq!(
        m.hub.store.pin_owners(&secret).unwrap(),
        Vec::<String>::new(),
        "nothing pinned for the worker"
    );
    // Uploading a blob the hub has, but the worker may not know about,
    // requires sending all of it (proof of possession).
    let sent = d
        .put(
            secret,
            17,
            false,
            |_| {
                Ok(Box::new(std::io::Cursor::new(
                    b"password=hunter2\n".to_vec(),
                )))
            },
            &mut |_| {},
        )
        .await
        .unwrap()
        .sent;
    assert_eq!(sent, 17);
    // Without the bytes the "upload" is refused, not deduplicated.
    let e = d
        .put(
            Digest::of_bytes(b"password=hunter3\n"),
            17,
            false,
            |_| Ok(Box::new(std::io::Cursor::new(vec![b'x'; 17]))),
            &mut |_| {},
        )
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("upload rejected"), "{e:#}");
    // Its own candidates and inputs are known: no re-upload.
    let mut d = r.data(&m, task.lease).await;
    assert!(d.missing(&[secret, input_blob]).await.unwrap().is_empty());
    assert_eq!(
        put_bytes(&mut d, b"an input", false).await.unwrap(),
        input_blob
    );
    drop(r);
}

/// Finding 7a: a lease cannot declare (and so reserve) more than its output
/// budget, retries do not count twice, and a lease's abandoned partial
/// uploads are aborted, with their reservation, when the lease ends.
#[tokio::test(flavor = "multi_thread")]
async fn lease_reservations_are_bounded_and_released_with_the_lease() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let mut j = job("true", 1);
    j.collect = vec!["out/*".into()];
    j.max_output_bytes = Some(4 * 1024 * 1024);
    let mut r = rogue(&m, "reserver").await;
    let _ = c.submit(j).await.unwrap();
    let task = r.assignment().await;
    // A declaration far beyond the budget is refused before anything is
    // reserved.
    let mut d = r.data(&m, task.lease).await;
    let e = d
        .put(
            Digest::of_bytes(b"huge"),
            64 << 30,
            false,
            |_| Ok(Box::new(std::io::empty())),
            &mut |_| {},
        )
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("output budget"), "{e:#}");
    assert_eq!(m.hub.stats().unwrap().reserved_bytes, 0);
    // A 3 MiB upload is dropped half way: reserved, resumable...
    let data = big(5);
    let conn = r.data(&m, task.lease).await;
    let (put, go, _) = gated_put(conn, data.clone());
    let hub = m.hub.clone();
    wait_for("reserved", || hub.stats().unwrap().reserved_bytes > 0).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    put.abort();
    drop(go);
    // ...and re-declaring it (a retry) does not eat the budget twice.
    let mut d = r.data(&m, task.lease).await;
    let bytes = data.clone();
    d.put(
        Digest::of_bytes(&data),
        data.len() as u64,
        false,
        move |off| {
            Ok(Box::new(std::io::Cursor::new(
                bytes[off as usize..].to_vec(),
            )))
        },
        &mut |_| {},
    )
    .await
    .unwrap();
    // Another abandoned partial upload, then the lease ends.
    let other = big(6);
    let conn = r.data(&m, task.lease).await;
    let (put, go, _) = gated_put(conn, other[..2 * 1024 * 1024].to_vec());
    wait_for("reserved again", || hub.stats().unwrap().reserved_bytes > 0).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    put.abort();
    drop(go);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(m.hub.stats().unwrap().reserved_bytes > 0);
    let mut res = TaskResult::for_task(&task, "reserver".into());
    res.success = false;
    res.exit_code = Some(1);
    write_msg(&mut r.wr, &Msg::TaskDone { result: res })
        .await
        .unwrap();
    wait_for("the dead lease's reservation is released", || {
        let s = hub.stats().unwrap();
        s.reserved_bytes == 0 && s.active_uploads == 0
    })
    .await;
}

/// Finding 5: `cmesh fetch` wrote straight to the final file name, so a
/// killed fetch left an unverified partial file there, and the next fetch
/// refused to overwrite it. Now bytes go to a temp name renamed only after
/// verification, and a later fetch cleans up the stale temp file.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_fetch_leaves_no_partial_file_and_the_next_fetch_succeeds() {
    let m = coordinator(Duration::from_secs(5)).await;
    let (_w, _d) = artifact_worker(&m, "w", 1);
    let mut c = client(&m).await;
    let mut j = job("mkdir -p out && echo frame > out/frame.txt", 1);
    j.collect = vec!["out/*".into()];
    let (id, _) = c.submit(j).await.unwrap();
    wait_durable(&mut c, id).await;

    let out = tempfile::tempdir().unwrap();
    // A fetch "killed" mid-file: nothing runs its cleanup.
    let root = transfer::SafeDir::create(out.path()).unwrap();
    let dir = root.subdir("1").unwrap();
    let mut f = dir
        .open_file(&RelPath::parse("out/frame.txt").unwrap(), false)
        .unwrap();
    use std::io::Write;
    f.file().write_all(b"fra").unwrap();
    std::mem::forget(f);
    let target = out.path().join("1/out/frame.txt");
    assert!(!target.exists(), "no unverified file under the final name");
    let parts = |p: &Path| -> usize {
        std::fs::read_dir(p)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .contains(".cmesh-part-")
            })
            .count()
    };
    assert_eq!(parts(&out.path().join("1/out")), 1);
    // The next fetch (no --force needed) succeeds and removes the leftover.
    transfer::fetch_job(&mut c, id, out.path(), None, false)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"frame\n");
    assert_eq!(parts(&out.path().join("1/out")), 0);
}

/// Finding 7d: two output names that differ only by Unicode normalisation
/// are distinct manifest entries, but macOS filesystems map them to one
/// file. `fetch --force` used to write both into it silently; it now
/// refuses. (On filesystems that keep them apart both files are written.)
#[tokio::test(flavor = "multi_thread")]
async fn fetch_never_merges_names_the_filesystem_conflates() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let mut j = job("true", 1);
    j.collect = vec!["out/*".into()];
    let mut r = rogue(&m, "unicode").await;
    let (id, _) = c.submit(j).await.unwrap();
    let task = r.assignment().await;
    let nfc = "out/caf\u{e9}.txt";
    let nfd = "out/cafe\u{301}.txt";
    let mut d = r.data(&m, task.lease).await;
    let md = upload_outputs(&mut d, &[(nfc, b"composed"), (nfd, b"decomposed")]).await;
    let mut res = TaskResult::for_task(&task, "unicode".into());
    res.success = true;
    res.exit_code = Some(0);
    res.outputs = Some(md);
    write_msg(&mut r.wr, &Msg::TaskDone { result: res })
        .await
        .unwrap();
    assert_eq!(wait_durable(&mut c, id).await.succeeded, 1);

    let probe = tempfile::tempdir().unwrap();
    std::fs::write(probe.path().join("caf\u{e9}"), b"x").unwrap();
    let conflates = probe.path().join("cafe\u{301}").exists();
    for force in [false, true] {
        let out = tempfile::tempdir().unwrap();
        let r = transfer::fetch_job(&mut c, id, out.path(), None, force).await;
        if conflates {
            let e = r.unwrap_err();
            assert!(format!("{e:#}").contains("refusing to merge"), "{e:#}");
            // Whatever was written is one complete, verified file.
            let names: Vec<_> = std::fs::read_dir(out.path().join("1/out"))
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect();
            assert_eq!(names.len(), 1, "{names:?}");
        } else {
            r.unwrap();
            assert_eq!(
                std::fs::read(out.path().join("1").join(nfc)).unwrap(),
                b"composed"
            );
            assert_eq!(
                std::fs::read(out.path().join("1").join(nfd)).unwrap(),
                b"decomposed"
            );
        }
    }
    drop(r);
}

/// Concatenates the frames of a 3-task render job `r` staged under
/// `deps/<r>/<index>/` into `combined.txt`, and records the staged tree.
fn combine_cmd(r: JobId) -> String {
    format!(
        "cat deps/{r}/1/renders/frame_1.png deps/{r}/2/renders/frame_2.png \
         deps/{r}/3/renders/frame_3.png > combined.txt && \
         find deps -type f | sort > tree.txt"
    )
}

fn combined_job(r: JobId) -> JobSpec {
    let mut j = job(&combine_cmd(r), 1);
    j.inputs_from = vec![r];
    j.collect = vec!["combined.txt".into(), "tree.txt".into()];
    j
}

#[tokio::test(flavor = "multi_thread")]
async fn inputs_from_stages_dependency_outputs_without_copying() {
    let m = coordinator(Duration::from_secs(5)).await;
    let (_a, _wa) = artifact_worker(&m, "alpha", 2);
    let mut c = client(&m).await;
    assert!(c.supports(features::DEPENDENCIES));
    let src = tempfile::tempdir().unwrap();
    let report = upload(&c, &project(src.path())).await;

    // A dependency that collects nothing has nothing to hand over.
    let (plain, _) = c.submit(job("sleep 0.3", 1)).await.unwrap();
    let e = c.submit(combined_job(plain)).await.unwrap_err();
    assert!(format!("{e:#}").contains("collects no outputs"), "{e:#}");
    // Unknown and future ids are refused.
    let mut unknown = job("true", 1);
    unknown.after = vec![plain + 100];
    let e = c.submit(unknown).await.unwrap_err();
    assert!(format!("{e:#}").contains("does not exist yet"), "{e:#}");

    let blobs_before = m.hub.store.stats().unwrap().blob_count;
    let mut render = job(&format!("sleep 0.5 && {RENDER}"), 3);
    render.inputs = Some(report.manifest);
    render.collect = vec!["renders/frame_*".into()];
    let (r, _) = c.submit(render).await.unwrap();
    let (id, _) = c.submit(combined_job(r)).await.unwrap();
    let v = c.job(id).await.unwrap();
    assert_eq!((v.running, v.depends_on.clone()), (0, vec![r]), "{v:?}");
    assert!(
        v.blocked_reasons[0].starts_with(&format!("waiting for job {r} (")),
        "{v:?}"
    );
    let (_, jobs, _) = c.status().await.unwrap();
    assert!(!jobs.iter().find(|j| j.id == id).unwrap().no_eligible_worker);

    wait_durable(&mut c, r).await;
    let v = wait_durable(&mut c, id).await;
    assert_eq!(
        v.succeeded,
        1,
        "{:?}",
        c.job_tasks(id, false, true, None).await
    );
    // New blobs: the render's frame (identical in every task) and its three
    // output manifests; the combined input manifest; the dependent's two
    // outputs and their manifest. Nothing of the render was copied.
    assert_eq!(m.hub.store.stats().unwrap().blob_count, blobs_before + 8);

    let out = tempfile::tempdir().unwrap();
    transfer::fetch_job(&mut c, id, out.path(), None, false)
        .await
        .unwrap();
    let combined = std::fs::read_to_string(out.path().join("1/combined.txt")).unwrap();
    assert_eq!(combined, "SCENE-v1\na.png\nb.png\n".repeat(3));
    let tree = std::fs::read_to_string(out.path().join("1/tree.txt")).unwrap();
    let want: String = (1..=3)
        .map(|i| format!("deps/{r}/{i}/renders/frame_{i}.png\n"))
        .collect();
    assert_eq!(tree, want);
    // The render's output files are pinned by the dependent too, so they
    // outlive the render job's own retention while the dependent exists.
    let pins = m.hub.store.pins(&job_owner(id)).unwrap();
    let (_, tasks, _) = c.job_tasks(r, false, false, None).await.unwrap();
    for t in tasks {
        let md = t.last.unwrap().outputs.unwrap();
        for d in m.hub.store.get_manifest(&md).unwrap().blob_digests() {
            assert!(pins.contains(&d), "render output {d} not pinned for {id}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn inputs_from_survives_a_coordinator_restart() {
    let first = coordinator(Duration::from_secs(5)).await;
    let (dir, addr) = (first.dir.clone(), first.addr);
    let (w, _wd) = artifact_worker(&first, "w", 3);
    let mut c = client(&first).await;
    let src = tempfile::tempdir().unwrap();
    let report = upload(&c, &project(src.path())).await;
    let mut render = job(RENDER, 3);
    render.inputs = Some(report.manifest);
    render.collect = vec!["renders/frame_*".into()];
    let (r, _) = c.submit(render).await.unwrap();
    wait_durable(&mut c, r).await;
    // No worker any more: the dependent is released (its manifest built)
    // but cannot run before the coordinator "crashes".
    w.abort();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !c.status().await.unwrap().0.is_empty() {
        assert!(Instant::now() < deadline, "worker never left");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (id, _) = c.submit(combined_job(r)).await.unwrap();
    let no_workers = vec!["no workers connected".to_string()];
    wait_until(&mut c, id, Duration::from_secs(10), |v| {
        v.blocked_reasons == no_workers
    })
    .await;
    let before = first.hub.store.pins(&job_owner(id)).unwrap();
    // The (deduplicated) frame and the combined manifest.
    assert_eq!(before.len(), 2, "{before:?}");
    first.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let second = start(dir, &addr.to_string(), Duration::from_secs(5), None).await;
    let mut c = client(&second).await;
    // Rebuilt identically after the restart: same manifest, same pins.
    wait_until(&mut c, id, Duration::from_secs(10), |v| {
        v.blocked_reasons == no_workers
    })
    .await;
    assert_eq!(second.hub.store.pins(&job_owner(id)).unwrap(), before);
    let (_w2, _wd2) = artifact_worker(&second, "w2", 2);
    assert_eq!(wait_durable(&mut c, id).await.succeeded, 1);
    let out = tempfile::tempdir().unwrap();
    transfer::fetch_job(&mut c, id, out.path(), None, false)
        .await
        .unwrap();
    let combined = std::fs::read_to_string(out.path().join("1/combined.txt")).unwrap();
    assert_eq!(combined, "SCENE-v1\na.png\nb.png\n".repeat(3));
    drop(first);
}

// ------------------------------------------------- turns for large inputs

/// Sends large inputs to `workers` workers at a time, and never to more if
/// `fixed`.
async fn mesh_with_turns(workers: usize, fixed: bool) -> Mesh {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = coord_cfg(tmp.path(), Duration::from_secs(60), None);
    cfg.hub.input_workers = workers;
    cfg.hub.input_workers_fixed = fixed;
    let c = Coordinator::bind("127.0.0.1:0", cfg).await.unwrap();
    Mesh {
        addr: c.local_addr(),
        fp: c.fingerprint().to_string(),
        creds: c.credentials().clone(),
        hub: c.hub(),
        dir: tmp.path().to_path_buf(),
        _tmp: Some(tmp),
        handle: tokio::spawn(c.run()),
    }
}

/// A task held by a hand-driven worker, and a data connection for it.
struct Held {
    worker: Rogue,
    job: JobId,
    lease: u64,
    conn: DataConn,
}

/// Submits a job with one task and has a new worker take it.
async fn held(m: &Mesh, c: &mut Client, inputs: Digest, timeout: Option<u64>) -> Held {
    let mut worker = rogue(m, "held").await;
    let mut j = job("true", 1);
    j.inputs = Some(inputs);
    j.timeout_secs = timeout;
    let (job, _) = c.submit(j).await.unwrap();
    let lease = worker.assignment().await.lease;
    let conn = worker.data(m, lease).await;
    Held {
        worker,
        job,
        lease,
        conn,
    }
}

/// More than the sockets of both sides hold: who does not read it keeps the
/// coordinator sending, until that gives up after 30 s.
const BIG: usize = 48 << 20;

const SMALL: &[u8] = b"small";

/// Uploads a manifest with one file of `BIG` bytes and one with `SMALL`.
/// Returns the digests of the manifest and the big file.
async fn big_input(c: &Client) -> (Digest, Digest) {
    let data = vec![7u8; BIG];
    let mut a = c.data_connector().connect().await.unwrap();
    let blob = put_bytes(&mut a, &data, false).await.unwrap();
    put_bytes(&mut a, SMALL, false).await.unwrap();
    let m = manifest_of(&[("big.bin", &data), ("small", SMALL)]).to_canonical_json();
    (put_bytes(&mut a, &m, true).await.unwrap(), blob)
}

/// Downloads all of `d`; the connection stays open.
async fn get_all(conn: &mut DataConn, d: Digest) -> anyhow::Result<()> {
    conn.get_begin(d, false, 0).await?;
    read_all(conn).await
}

async fn read_all(conn: &mut DataConn) -> anyhow::Result<()> {
    let mut n = 0;
    while let Some(chunk) = conn.next_chunk().await? {
        n += chunk.len();
    }
    anyhow::ensure!(n == BIG, "{n} bytes");
    Ok(())
}

/// For what must happen. Long, for slow machines.
async fn soon<T>(f: impl std::future::Future<Output = T>) -> T {
    let limit = Duration::from_secs(25);
    tokio::time::timeout(limit, f).await.expect("still waits")
}

/// For what must not happen: `f` is still not done after a moment.
async fn waits<T>(f: impl std::future::Future<Output = T>) -> bool {
    let limit = Duration::from_millis(500);
    tokio::time::timeout(limit, f).await.is_err()
}

#[tokio::test(flavor = "multi_thread")]
async fn large_inputs_go_to_a_few_workers_at_a_time() {
    let m = mesh_with_turns(2, true).await;
    let mut c = client(&m).await;
    let (md, blob) = big_input(&c).await;
    let mut a = held(&m, &mut c, md, None).await;
    let mut b = held(&m, &mut c, md, None).await;
    let mut d = held(&m, &mut c, md, None).await;
    a.conn.get_begin(blob, false, 0).await.unwrap();
    b.conn.get_begin(blob, false, 0).await.unwrap();
    // The manifest is small: nobody waits for it.
    soon(d.conn.get_manifest(md)).await.unwrap();
    let mut third = Box::pin(get_all(&mut d.conn, blob));
    assert!(waits(&mut third).await);
    assert_eq!(m.hub.turns.waiting(), 1);
    // A second connection of a worker shares its turn.
    let mut again = a.worker.data(&m, a.lease).await;
    soon(again.get_begin(blob, false, 0)).await.unwrap();
    drop(again);
    assert!(waits(&mut third).await);
    // Once a file is sent, the next worker is served. The first one keeps its
    // turn for its other files.
    soon(read_all(&mut a.conn)).await.unwrap();
    soon(&mut third).await.unwrap();
    soon(get_all(&mut a.conn, blob)).await.unwrap();
    assert_eq!(m.hub.turns.waiting(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn tasks_with_a_time_limit_never_wait_for_a_turn() {
    let m = mesh_with_turns(1, true).await;
    let mut c = client(&m).await;
    let (md, blob) = big_input(&c).await;
    let mut a = held(&m, &mut c, md, None).await;
    a.conn.get_begin(blob, false, 0).await.unwrap();
    let mut timed = held(&m, &mut c, md, Some(600)).await;
    soon(get_all(&mut timed.conn, blob)).await.unwrap();

    // The same for a service that has to pass a health check in time.
    let mut info = node("service", 1);
    info.features = vec![features::ARTIFACTS.into(), features::SERVICES.into()];
    let mut service = rogue_with(&m, info).await;
    let mut j = job("true", 1);
    j.inputs = Some(md);
    j.timeout_secs = None;
    j.service = Some(ServiceSpec {
        port: true,
        health: Some(HealthCheck {
            probe: Probe::Tcp,
            interval_secs: 5,
            timeout_secs: 3,
            failure_threshold: 3,
            start_period_secs: 60,
        }),
        max_backoff_secs: 300,
    });
    c.submit(j).await.unwrap();
    let task = service.assignment().await;
    let mut conn = service.data(&m, task.lease).await;
    soon(get_all(&mut conn, blob)).await.unwrap();

    // Nor does a task without one while its worker also runs one with a
    // limit, which may need the same file. Here that task arrives while the
    // other one is waiting already.
    let mut info = node("two", 2);
    info.features = vec![features::ARTIFACTS.into()];
    let mut two = rogue_with(&m, info).await;
    let mut j = job("true", 1);
    j.inputs = Some(md);
    j.timeout_secs = None;
    c.submit(j.clone()).await.unwrap();
    let task = two.assignment().await;
    let mut conn = two.data(&m, task.lease).await;
    let mut get = Box::pin(get_all(&mut conn, blob));
    assert!(waits(&mut get).await);
    j.timeout_secs = Some(600);
    c.submit(j).await.unwrap();
    two.assignment().await;
    soon(&mut get).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelled_tasks_and_lost_workers_stop_waiting_for_their_turn() {
    let m = mesh_with_turns(1, true).await;
    let mut c = client(&m).await;
    let (md, blob) = big_input(&c).await;
    let mut a = held(&m, &mut c, md, None).await;
    let mut b = held(&m, &mut c, md, None).await;
    let mut lost = held(&m, &mut c, md, None).await;
    let mut d = held(&m, &mut c, md, None).await;
    a.conn.get_begin(blob, false, 0).await.unwrap();
    let mut first = Box::pin(get_all(&mut b.conn, blob));
    assert!(waits(&mut first).await);
    let mut second = Box::pin(get_all(&mut lost.conn, blob));
    assert!(waits(&mut second).await);
    let mut third = Box::pin(get_all(&mut d.conn, blob));
    assert!(waits(&mut third).await);
    assert_eq!(m.hub.turns.waiting(), 3);
    c.cancel(b.job).await.unwrap();
    let e = soon(&mut first).await.unwrap_err();
    assert!(format!("{e:#}").contains("not running"), "{e:#}");
    drop(lost.worker);
    assert!(soon(&mut second).await.is_err());
    soon(wait_for("the queue", || m.hub.turns.waiting() == 1)).await;
    // The one behind them is next.
    drop(a.conn);
    soon(&mut third).await.unwrap();
}

/// A worker that goes on with thousands of small files hardly uses the link.
#[tokio::test(flavor = "multi_thread")]
async fn small_files_do_not_keep_others_waiting() {
    let m = mesh_with_turns(1, true).await;
    let mut c = client(&m).await;
    let (md, blob) = big_input(&c).await;
    let mut a = held(&m, &mut c, md, None).await;
    let mut b = held(&m, &mut c, md, None).await;
    soon(get_all(&mut a.conn, blob)).await.unwrap();
    let small = tokio::spawn(async move {
        loop {
            let d = Digest::of_bytes(SMALL);
            a.conn.get_begin(d, false, 0).await.unwrap();
            while a.conn.next_chunk().await.unwrap().is_some() {}
        }
    });
    soon(get_all(&mut b.conn, blob)).await.unwrap();
    assert!(!small.is_finished());
    small.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_stops_receiving_does_not_hold_up_the_others() {
    let m = mesh_with_turns(1, false).await;
    let mut c = client(&m).await;
    let (md, blob) = big_input(&c).await;
    let mut a = held(&m, &mut c, md, None).await;
    let mut b = held(&m, &mut c, md, None).await;
    a.conn.get_begin(blob, false, 0).await.unwrap();
    soon(get_all(&mut b.conn, blob)).await.unwrap();
    // It still gets the rest of its file.
    soon(read_all(&mut a.conn)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_limit_large_inputs_go_to_all_at_once() {
    let m = mesh_with_turns(0, false).await;
    let mut c = client(&m).await;
    let (md, blob) = big_input(&c).await;
    let mut all = Vec::new();
    for _ in 0..4 {
        let mut h = held(&m, &mut c, md, None).await;
        soon(h.conn.get_begin(blob, false, 0)).await.unwrap();
        all.push(h);
    }
}

/// Real workers, more of them than turns, two tasks on each.
#[tokio::test(flavor = "multi_thread")]
async fn real_workers_take_turns_and_all_tasks_succeed() {
    for fixed in [true, false] {
        let m = mesh_with_turns(1, fixed).await;
        let mut c = client(&m).await;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("data");
        std::fs::create_dir(&dir).unwrap();
        for i in 0..3u8 {
            std::fs::write(dir.join(format!("{i}.bin")), vec![i; 9 << 20]).unwrap();
        }
        let arg = transfer::parse_input_arg(dir.to_str().unwrap()).unwrap();
        let inputs = upload(&c, &[arg]).await;
        let _workers: Vec<_> = (0..4)
            .map(|i| artifact_worker(&m, &format!("w{i}"), 2))
            .collect();
        let mut j = job("cat data/*.bin | wc -c", 12);
        j.inputs = Some(inputs.manifest);
        j.timeout_secs = None;
        let (id, _) = c.submit(j).await.unwrap();
        let v = wait_until(&mut c, id, Duration::from_secs(90), |v| v.finished).await;
        assert_eq!(v.succeeded, 12, "{v:?}");
        let (_, tasks, _) = c.job_tasks(id, false, true, None).await.unwrap();
        for t in &tasks {
            let out = &t.last.as_ref().unwrap().stdout_tail;
            assert_eq!(out.trim(), (27u64 << 20).to_string());
        }
        assert_eq!(m.hub.turns.waiting(), 0);
    }
}
