//! End-to-end tests: real coordinator, real workers, real TCP, real processes.
#![cfg(unix)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig, Credentials};
use computemesh::protocol::{
    features, read_msg, write_msg, JobId, JobSpec, JobView, Msg, NodeInfo, TaskStatus, TaskView,
    PROTOCOL_VERSION,
};
use computemesh::transport;
use computemesh::worker::{self, WorkerConfig};
use tokio::task::JoinHandle;

/// A running coordinator plus everything needed to talk to it.
struct Mesh {
    addr: SocketAddr,
    fp: String,
    creds: Credentials,
    dir: PathBuf,
    _tmp: Option<tempfile::TempDir>,
    handle: JoinHandle<anyhow::Result<()>>,
}

async fn start(dir: PathBuf, addr: &str, heartbeat_timeout: Duration) -> Mesh {
    let mut cfg = CoordinatorConfig::new(&dir);
    cfg.heartbeat_timeout = heartbeat_timeout;
    let c = Coordinator::bind(addr, cfg).await.unwrap();
    Mesh {
        addr: c.local_addr(),
        fp: c.fingerprint().to_string(),
        creds: c.credentials().clone(),
        dir,
        _tmp: None,
        handle: tokio::spawn(c.run()),
    }
}

async fn coordinator(heartbeat_timeout: Duration) -> Mesh {
    let tmp = tempfile::tempdir().unwrap();
    let mut m = start(tmp.path().to_path_buf(), "127.0.0.1:0", heartbeat_timeout).await;
    m._tmp = Some(tmp);
    m
}

fn node(name: &str, slots: u32, tags: &[&str]) -> NodeInfo {
    NodeInfo {
        name: name.into(),
        os: "test".into(),
        arch: "test".into(),
        cpus: slots,
        slots,
        mem_mb: 4096,
        tags: tags.iter().map(|s| s.to_string()).collect(),
        features: vec![],
        gpus: vec![],
        cpu_model: None,
        broker: None,
    }
}

fn worker_cfg(m: &Mesh, info: NodeInfo) -> WorkerConfig {
    let mut cfg = WorkerConfig::new(m.addr.to_string(), &m.fp, &m.creds.worker_token, info);
    cfg.heartbeat = Duration::from_millis(100);
    cfg
}

fn spawn_worker(m: &Mesh, info: NodeInfo) -> JoinHandle<anyhow::Result<()>> {
    tokio::spawn(worker::run(worker_cfg(m, info)))
}

fn job(command: &str, n: i64) -> JobSpec {
    JobSpec {
        name: "test".into(),
        command: command.into(),
        start: 1,
        end: n,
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
    }
}

async fn client(m: &Mesh) -> Client {
    Client::connect(&m.addr.to_string(), &m.fp, &m.creds.admin_token)
        .await
        .unwrap()
}

async fn wait_for_workers(c: &mut Client, n: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.status().await.unwrap().0.len() < n {
        assert!(Instant::now() < deadline, "workers never connected");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_done(c: &mut Client, id: JobId, limit: Duration) -> (JobView, Vec<TaskView>) {
    let deadline = Instant::now() + limit;
    loop {
        let (job, tasks, _) = c.job_tasks(id, false, true, None).await.unwrap();
        if job.finished {
            return (job, tasks);
        }
        assert!(
            Instant::now() < deadline,
            "job did not finish in time: {job:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn distributes_work_across_workers() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _a = spawn_worker(&m, node("alpha", 2, &[]));
    let _b = spawn_worker(&m, node("beta", 2, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 2).await;

    let (id, n) = c
        .submit(job("sleep 0.05; echo task-{i}", 20))
        .await
        .unwrap();
    assert_eq!(n, 20);
    let (view, tasks) = wait_done(&mut c, id, Duration::from_secs(20)).await;
    assert_eq!(view.succeeded, 20);
    for t in &tasks {
        let out = &t.last.as_ref().unwrap().stdout_tail;
        assert_eq!(out.trim(), format!("task-{}", t.index));
    }
    let workers: std::collections::HashSet<_> =
        tasks.iter().filter_map(|t| t.worker.clone()).collect();
    assert_eq!(workers.len(), 2, "both machines should have done work");
}

#[tokio::test(flavor = "multi_thread")]
async fn survives_worker_crash_mid_job() {
    let m = coordinator(Duration::from_secs(5)).await;
    let doomed = spawn_worker(&m, node("doomed", 2, &[]));
    let _survivor = spawn_worker(&m, node("survivor", 2, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 2).await;

    let (id, _) = c.submit(job("sleep 0.3; echo ok-{i}", 12)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    doomed.abort(); // simulates the machine vanishing: socket closes, children die

    let (view, tasks) = wait_done(&mut c, id, Duration::from_secs(30)).await;
    assert_eq!(
        view.succeeded, 12,
        "every task must complete despite the crash"
    );
    assert_eq!(view.failed, 0);
    assert!(
        tasks.iter().any(|t| t.last.as_ref().unwrap().attempt > 1),
        "at least one task should have been re-run after the crash"
    );
    let (workers, _, _) = c.status().await.unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].info.name, "survivor");
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_worker_is_evicted_by_heartbeat_timeout() {
    let m = coordinator(Duration::from_millis(400)).await;

    // A "zombie" worker: completes the handshake, accepts assignments, then
    // never answers or heartbeats (like a machine that froze).
    let tls = transport::connect(&m.addr.to_string(), &m.fp)
        .await
        .unwrap();
    let mut zombie = tls;
    write_msg(
        &mut zombie,
        &Msg::HelloWorker {
            version: PROTOCOL_VERSION,
            token: m.creds.worker_token.clone(),
            info: node("zombie", 8, &[]),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        read_msg(&mut zombie).await.unwrap(),
        Some(Msg::Welcome { .. })
    ));

    let mut c = client(&m).await;
    let (id, _) = c.submit(job("echo {i}", 4)).await.unwrap();
    // The zombie (the only worker) grabs every task. Skip coordinator pings.
    loop {
        match read_msg(&mut zombie).await.unwrap() {
            Some(Msg::Heartbeat { .. }) => continue,
            Some(Msg::Assign { .. }) => break,
            other => panic!("unexpected {other:?}"),
        }
    }

    let _real = spawn_worker(&m, node("real", 2, &[]));
    let (view, tasks) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!(view.succeeded, 4);
    assert!(tasks.iter().all(|t| t.worker.as_deref() == Some("real")));
    drop(zombie);
}

#[tokio::test(flavor = "multi_thread")]
async fn retries_flaky_tasks_and_fails_broken_ones() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _w = spawn_worker(&m, node("w", 4, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    // Succeeds only on its second attempt.
    let (flaky, _) = c
        .submit(job("[ \"$CMESH_ATTEMPT\" -ge 2 ]", 3))
        .await
        .unwrap();
    let (v, tasks) = wait_done(&mut c, flaky, Duration::from_secs(10)).await;
    assert_eq!(v.succeeded, 3);
    assert!(tasks.iter().all(|t| t.attempts == 1));

    let mut broken = job("echo nope >&2; exit 7", 2);
    broken.max_attempts = 2;
    let (id, _) = c.submit(broken).await.unwrap();
    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!((v.failed, v.succeeded), (2, 0));
    for t in tasks {
        assert_eq!(t.status, TaskStatus::Failed);
        assert_eq!(t.attempts, 2);
        let r = t.last.unwrap();
        assert_eq!(r.exit_code, Some(7));
        assert_eq!(r.stderr_tail.trim(), "nope");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tags_route_jobs_to_capable_machines() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _cpu = spawn_worker(&m, node("laptop", 8, &[]));
    let _gpu = spawn_worker(&m, node("tower", 2, &["gpu"]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 2).await;

    let mut j = job("echo {i}", 6);
    j.require_tags = vec!["gpu".into()];
    let (id, _) = c.submit(j).await.unwrap();
    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!(v.succeeded, 6);
    assert!(tasks.iter().all(|t| t.worker.as_deref() == Some("tower")));
}

#[tokio::test(flavor = "multi_thread")]
async fn timeout_kills_the_whole_process_tree() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _w = spawn_worker(&m, node("w", 1, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    let dir = std::env::temp_dir().join(format!("cmesh-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let marker = dir.join("survived");
    let _ = std::fs::remove_file(&marker);

    // The background subshell would touch the marker after 2s if it survived.
    let mut j = job(&format!("(sleep 2; touch {}) & wait", marker.display()), 1);
    j.timeout_secs = Some(1);
    j.max_attempts = 1;
    let (id, _) = c.submit(j).await.unwrap();
    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!(v.failed, 1);
    assert!(tasks[0]
        .last
        .as_ref()
        .unwrap()
        .error
        .as_ref()
        .unwrap()
        .contains("timed out"));

    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(
        !marker.exists(),
        "grandchild process outlived the task timeout"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn rejects_wrong_credentials() {
    let m = coordinator(Duration::from_secs(5)).await;
    let addr = m.addr.to_string();
    for bad in ["wrong", m.creds.worker_token.as_str()] {
        // The worker token must not grant admin (submit) access.
        let err = Client::connect(&addr, &m.fp, bad).await.err().unwrap();
        assert!(err.to_string().contains("invalid token"), "{err:#}");
    }
    for bad in ["wrong", m.creds.admin_token.as_str()] {
        let cfg = WorkerConfig::new(addr.clone(), &m.fp, bad, node("intruder", 1, &[]));
        let r = tokio::time::timeout(Duration::from_secs(5), worker::run(cfg)).await;
        let err = r
            .expect("rejected worker must stop, not retry forever")
            .unwrap_err();
        assert!(err.to_string().contains("invalid token"), "{err:#}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn refuses_a_coordinator_with_the_wrong_fingerprint() {
    let m = coordinator(Duration::from_secs(5)).await;
    let other = coordinator(Duration::from_secs(5)).await;
    let err = Client::connect(&m.addr.to_string(), &other.fp, &m.creds.admin_token)
        .await
        .err()
        .unwrap();
    assert!(format!("{err:#}").contains("fingerprint"), "{err:#}");
    // A worker pinned to another coordinator must give up, not retry.
    let mut cfg = worker_cfg(&m, node("w", 1, &[]));
    cfg.fingerprint = other.fp.clone();
    let r = tokio::time::timeout(Duration::from_secs(5), worker::run(cfg)).await;
    assert!(r.expect("must not retry forever").is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_keeps_identity_credentials_and_unfinished_work() {
    let first = coordinator(Duration::from_secs(5)).await;
    let (dir, addr) = (first.dir.clone(), first.addr);
    let w = spawn_worker(&first, node("w", 2, &[]));
    let mut c = Client::connect(&addr.to_string(), &first.fp, &first.creds.admin_token)
        .await
        .unwrap();
    wait_for_workers(&mut c, 1).await;
    // 2 slots, 6 tasks of 0.4s: after ~0.6s some are done, some running,
    // some pending. Then the coordinator "crashes".
    let (id, _) = c.submit(job("sleep 0.4; echo out-{i}", 6)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    let (before, _, _) = c.job_tasks(id, false, false, Some(0)).await.unwrap();
    assert!(before.succeeded >= 1 && !before.finished, "{before:?}");
    first.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let second = start(dir, &addr.to_string(), Duration::from_secs(5)).await;
    assert_eq!(second.fp, first.fp, "TLS identity must persist");
    assert_eq!(second.creds, first.creds, "credentials must persist");
    let mut c = client(&second).await;
    // The same worker process reconnects on its own and finishes the job.
    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(20)).await;
    assert_eq!(v.succeeded, 6, "{v:?}");
    for t in &tasks {
        let r = t.last.as_ref().unwrap();
        assert_eq!(r.stdout_tail.trim(), format!("out-{}", t.index));
    }
    // New jobs get fresh ids, not reused ones.
    let (id2, _) = c.submit(job("true", 1)).await.unwrap();
    assert!(id2 > id);
    w.abort();
    drop(first); // keeps the temp dir alive until here
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_kills_running_processes() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _w = spawn_worker(&m, node("w", 2, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    let marker = m.dir.join("survived");
    let cmd = format!("sleep 2 && touch {}", marker.display());
    let (id, _) = c.submit(job(&cmd, 4)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    c.cancel(id).await.unwrap();
    let (v, _) = wait_done(&mut c, id, Duration::from_secs(5)).await;
    assert_eq!(v.cancelled, 4, "{v:?}");
    // Slots are released promptly: the next job runs right away.
    let (id2, _) = c.submit(job("echo next", 2)).await.unwrap();
    let (v2, _) = wait_done(&mut c, id2, Duration::from_secs(2)).await;
    assert_eq!(v2.succeeded, 2);
    tokio::time::sleep(Duration::from_millis(2200)).await;
    assert!(!marker.exists(), "cancelled task kept running");
}

/// Waits until the job's only task has a stored result.
async fn stored_result(c: &mut Client, id: JobId) -> computemesh::protocol::TaskResult {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (_, tasks, _) = c.job_tasks(id, false, true, None).await.unwrap();
        if let Some(r) = &tasks[0].last {
            return r.clone();
        }
        assert!(Instant::now() < deadline, "no result: {tasks:?}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stopped_tasks_keep_what_they_printed() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _w = spawn_worker(&m, node("w", 4, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    // Cancelled.
    let marker = m.dir.join("printed");
    let cmd = format!(
        "echo step 1; echo careful >&2; sleep 0.5; touch {}; sleep 60",
        marker.display()
    );
    let (cancelled, _) = c.submit(job(&cmd, 1)).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !marker.exists() {
        assert!(Instant::now() < deadline, "the task did not start");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    c.cancel(cancelled).await.unwrap();
    let r = stored_result(&mut c, cancelled).await;
    assert_eq!(r.error.as_deref(), Some("cancelled"));
    assert_eq!(
        (&*r.stdout_tail, &*r.stderr_tail),
        ("step 1\n", "careful\n")
    );

    // Out of time.
    let mut j = job("echo step 1; echo careful >&2; sleep 60", 1);
    j.timeout_secs = Some(3);
    j.max_attempts = 1;
    let (late, _) = c.submit(j).await.unwrap();
    let r = stored_result(&mut c, late).await;
    assert_eq!(r.error.as_deref(), Some("timed out after 3s"));
    assert_eq!(
        (&*r.stdout_tail, &*r.stderr_tail),
        ("step 1\n", "careful\n")
    );

    // A service replica whose health check fails.
    let check = computemesh::protocol::HealthCheck {
        failure_threshold: 2,
        ..exec_check("false".into(), 1)
    };
    let (sick, _) = c
        .submit(service("echo serving; exec sleep 60", 1, Some(check)))
        .await
        .unwrap();
    let r = stored_result(&mut c, sick).await;
    let err = r.error.as_deref().unwrap_or_default();
    assert!(err.contains("health check failed"), "{r:?}");
    assert_eq!(r.stdout_tail, "serving\n");
    c.cancel(sick).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_reservations_limit_concurrency() {
    let m = coordinator(Duration::from_secs(5)).await;
    // 8 slots but only 4 GiB: 3 GiB tasks must run one at a time.
    let _w = spawn_worker(&m, node("w", 8, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;
    let log = m.dir.join("conc.log");
    let cmd = format!(
        "echo start >> {l}; sleep 0.2; echo end >> {l}",
        l = log.display()
    );
    let mut j = job(&cmd, 3);
    j.mem_mb = 3072;
    let (id, _) = c.submit(j).await.unwrap();
    let (v, _) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!(v.succeeded, 3);
    let lines = std::fs::read_to_string(&log).unwrap();
    let seq: Vec<&str> = lines.lines().collect();
    assert_eq!(
        seq,
        ["start", "end", "start", "end", "start", "end"],
        "tasks overlapped"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rogue_worker_cannot_store_huge_output() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    // A worker holding a valid token, but sending a 15 MiB "tail".
    let tls = transport::connect(&m.addr.to_string(), &m.fp)
        .await
        .unwrap();
    let (mut rd, mut wr) = tokio::io::split(tls);
    write_msg(
        &mut wr,
        &Msg::HelloWorker {
            version: PROTOCOL_VERSION,
            token: m.creds.worker_token.clone(),
            info: node("rogue", 1, &[]),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        read_msg(&mut rd).await.unwrap(),
        Some(Msg::Welcome { .. })
    ));
    let (id, _) = c.submit(job("echo hi", 1)).await.unwrap();
    let task = loop {
        match read_msg(&mut rd).await.unwrap() {
            Some(Msg::Assign { task }) => break task,
            Some(_) => continue,
            None => panic!("coordinator hung up"),
        }
    };
    let mut r = computemesh::protocol::TaskResult::for_task(&task, "rogue".into());
    r.success = true;
    r.exit_code = Some(0);
    r.stdout_tail = "x".repeat(15 * 1024 * 1024); // just under the frame limit
    write_msg(&mut wr, &Msg::TaskDone { result: r })
        .await
        .unwrap();

    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!(v.succeeded, 1);
    let stored = &tasks[0].last.as_ref().unwrap().stdout_tail;
    assert!(
        stored.len() <= computemesh::worker::OUTPUT_TAIL,
        "{}",
        stored.len()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_sockets_cannot_lock_clients_out_for_long() {
    let m = coordinator(Duration::from_secs(5)).await;
    // Far more idle connections than any handshake limit.
    let mut idle = Vec::new();
    for _ in 0..300 {
        if let Ok(s) = tokio::net::TcpStream::connect(m.addr).await {
            idle.push(s);
        }
    }
    // The pre-auth deadline frees every slot within a few seconds, even
    // though the attacker keeps the sockets open.
    tokio::time::sleep(Duration::from_secs(6)).await;
    let t0 = Instant::now();
    let c = Client::connect(&m.addr.to_string(), &m.fp, &m.creds.admin_token).await;
    assert!(c.is_ok(), "client locked out: {:#}", c.err().unwrap());
    assert!(t0.elapsed() < Duration::from_secs(3));
    drop(idle);
}

// ---- 1.0.1 ---------------------------------------------------------------

/// Polls job `id` until `done(view)` holds.
async fn wait_until(c: &mut Client, id: JobId, limit: Duration, done: impl Fn(&JobView) -> bool) {
    let deadline = Instant::now() + limit;
    loop {
        let v = c.job(id).await.unwrap();
        if done(&v) {
            return;
        }
        assert!(Instant::now() < deadline, "condition never held: {v:?}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn coordinator_announces_its_features() {
    let m = coordinator(Duration::from_secs(5)).await;
    let c = client(&m).await;
    for f in features::ALL {
        assert!(c.supports(f), "{f}");
    }
}

/// The worker notices a silent coordinator on time, not at its next
/// heartbeat (here 30 s away).
#[tokio::test(flavor = "multi_thread")]
async fn worker_leaves_a_silent_coordinator_on_time() {
    // Pings every 5 s, so to this worker it looks silent.
    let m = coordinator(Duration::from_secs(60)).await;
    let mut cfg = worker_cfg(&m, node("w", 1, &[]));
    cfg.heartbeat = Duration::from_secs(30);
    cfg.idle_timeout = Duration::from_millis(500);
    let _w = tokio::spawn(worker::run(cfg));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;
    let first = c.status().await.unwrap().0[0].id;
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let workers = c.status().await.unwrap().0;
        if workers.iter().any(|w| w.id != first) {
            break;
        }
        assert!(Instant::now() < deadline, "still in its first session");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn completion_becomes_durable_after_commit_and_across_restart() {
    let first = coordinator(Duration::from_secs(5)).await;
    let w = spawn_worker(&first, node("w", 2, &[]));
    let mut c = client(&first).await;
    let (id, _) = c.submit(job("echo {i}", 3)).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.durable).await;
    let v = c.job(id).await.unwrap();
    assert!(v.finished && c.is_complete(&v));
    // Unfinished jobs are never durable.
    let (slow, _) = c.submit(job("sleep 5", 1)).await.unwrap();
    let v = c.job(slow).await.unwrap();
    assert!(!v.finished && !v.durable);

    // A job restored from disk as finished is durable at once.
    let (dir, addr) = (first.dir.clone(), first.addr);
    first.handle.abort();
    w.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let second = start(dir, &addr.to_string(), Duration::from_secs(5)).await;
    let mut c = client(&second).await;
    let v = c.job(id).await.unwrap();
    assert!(v.finished && v.durable, "{v:?}");
    drop(first);
}

#[tokio::test(flavor = "multi_thread")]
async fn completion_is_not_durable_when_storage_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join(computemesh::coordinator::STATE_DB);
    {
        // Make every finish mark fail to commit, as a full or broken disk
        // would, while everything else still commits.
        drop(computemesh::storage::Storage::open(&db).unwrap());
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER fail_finish BEFORE UPDATE OF finished_ms ON jobs
             BEGIN SELECT RAISE(ABORT, 'injected storage failure'); END;",
        )
        .unwrap();
    }
    let mut m = start(
        tmp.path().to_path_buf(),
        "127.0.0.1:0",
        Duration::from_secs(5),
    )
    .await;
    m._tmp = Some(tmp);
    let _w = spawn_worker(&m, node("w", 2, &[]));
    let mut c = client(&m).await;
    let (id, _) = c.submit(job("echo {i}", 2)).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.finished).await;
    // Finished in memory, but the outcome is not on disk: never durable, so
    // `cmesh wait` keeps waiting instead of reporting an outcome that a crash
    // could still replace.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let v = c.job(id).await.unwrap();
    assert!(v.finished && !v.durable, "{v:?}");
    assert!(!c.is_complete(&v));
    let (_, jobs, _) = c.status().await.unwrap();
    assert!(jobs.iter().any(|j| j.id == id && j.finished && !j.durable));
}

#[tokio::test(flavor = "multi_thread")]
async fn submit_with_request_id_is_idempotent_across_restart() {
    let first = coordinator(Duration::from_secs(5)).await;
    let (dir, addr) = (first.dir.clone(), first.addr);
    let mut c = client(&first).await;
    let key = || Some("deploy-42".to_string());
    let (a, n) = c.submit_with_id(job("echo {i}", 4), key()).await.unwrap();
    // A retry (even with a different spec) returns the committed job.
    let (b, n2) = c.submit_with_id(job("echo x", 9), key()).await.unwrap();
    assert_eq!((a, n), (b, n2));
    // Another key, or no key, creates a new job.
    let (other, _) = c
        .submit_with_id(job("echo {i}", 1), Some("deploy-43".into()))
        .await
        .unwrap();
    assert_ne!(other, a);
    let (plain, _) = c.submit(job("echo {i}", 1)).await.unwrap();
    assert!(plain > other);
    // Malformed keys are refused by the coordinator.
    for bad in [String::new(), "x".repeat(129)] {
        let e = c
            .submit_with_id(job("true", 1), Some(bad))
            .await
            .unwrap_err();
        assert!(e
            .downcast_ref::<computemesh::client::ServerError>()
            .is_some());
    }

    first.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let second = start(dir, &addr.to_string(), Duration::from_secs(5)).await;
    let mut c = client(&second).await;
    let again = c.submit_with_id(job("echo {i}", 4), key()).await.unwrap();
    assert_eq!(again, (a, 4), "the key must survive a restart");
    let (_, jobs, _) = c.status().await.unwrap();
    assert_eq!(jobs.len(), 3, "no duplicate job: {jobs:?}");
    drop(first);
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_submits_with_one_request_id_create_one_job() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut handles = Vec::new();
    for _ in 0..8 {
        let mut c = client(&m).await;
        handles.push(tokio::spawn(async move {
            c.submit_with_id(job("echo {i}", 2), Some("same-key".into()))
                .await
                .unwrap()
        }));
    }
    let mut ids = std::collections::HashSet::new();
    for h in handles {
        ids.insert(h.await.unwrap());
    }
    assert_eq!(ids.len(), 1, "{ids:?}");
    let mut c = client(&m).await;
    let (_, jobs, _) = c.status().await.unwrap();
    assert_eq!(jobs.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn job_env_cannot_inject_cmesh_variables() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let mut j = job("echo $CMESH_ADMIN_TOKEN", 1);
    j.env = vec![("CMESH_ADMIN_TOKEN".into(), "x".into())];
    let e = c.submit(j).await.unwrap_err();
    assert!(format!("{e:#}").contains("reserved"), "{e:#}");
    let (_, jobs, _) = c.status().await.unwrap();
    assert!(jobs.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn status_explains_why_jobs_are_stuck() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let (id, _) = c.submit(job("echo {i}", 1)).await.unwrap();
    let (_, jobs, _) = c.status().await.unwrap();
    assert_eq!(jobs[0].blocked_reasons, vec!["no workers connected"]);
    assert!(!jobs[0].no_eligible_worker, "1.0 meaning is kept");

    let _w = spawn_worker(&m, node("w", 2, &[]));
    let mut gpu = job("echo {i}", 1);
    gpu.require_tags = vec!["gpu".into()];
    let (gid, _) = c.submit(gpu).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.finished).await;
    let (_, jobs, _) = c.status().await.unwrap();
    let g = jobs.iter().find(|j| j.id == gid).unwrap();
    assert_eq!(
        g.blocked_reasons,
        vec!["requires tag gpu: no connected worker has it"]
    );
    assert!(g.no_eligible_worker);
    let done = jobs.iter().find(|j| j.id == id).unwrap();
    assert!(done.blocked_reasons.is_empty());
    // `cmesh job` and `--wait` progress get the same reasons.
    assert_eq!(c.job(gid).await.unwrap().blocked_reasons, g.blocked_reasons);
}

// ---- 1.2 GPUs --------------------------------------------------------------

/// A worker with a fake GPU inventory. Tests inject it straight into
/// `NodeInfo` (the library API), so there is no detection hook a production
/// worker could be tricked with.
fn gpu_node(name: &str, slots: u32, vram: &[u64]) -> NodeInfo {
    let mut n = node(name, slots, &[]);
    n.gpus = vram
        .iter()
        .enumerate()
        .map(|(i, &v)| computemesh::protocol::GpuInfo {
            index: i as u32,
            name: format!("Fake GPU {i}"),
            vram_mb: v,
            kind: "cuda".into(),
            ..Default::default()
        })
        .collect();
    n
}

#[tokio::test(flavor = "multi_thread")]
async fn gpu_tasks_get_distinct_devices_and_wait_for_a_free_one() {
    let m = coordinator(Duration::from_secs(5)).await;
    // Plenty of slots everywhere: only the two GPUs limit concurrency, and
    // the GPU-less worker must never get a GPU task.
    let _g = spawn_worker(&m, gpu_node("gpubox", 8, &[24000, 24000]));
    let _c = spawn_worker(&m, node("cpubox", 8, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 2).await;
    let (workers, _, _) = c.status().await.unwrap();
    let gw = workers.iter().find(|w| w.info.name == "gpubox").unwrap();
    assert_eq!(gw.info.gpus.len(), 2);
    assert!(gw.info.has_feature(features::GPUS));

    let mut j = job("echo $CUDA_VISIBLE_DEVICES $CMESH_GPUS; sleep 1.5", 3);
    j.gpus = 1;
    j.vram_mb = 16000;
    let (id, _) = c.submit(j).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.running == 2).await;
    let v = c.job(id).await.unwrap();
    assert_eq!((v.running, v.pending), (2, 1), "third task waits for a gpu");
    assert!(v.blocked_reasons.is_empty(), "busy is not blocked");
    let (workers, _, _) = c.status().await.unwrap();
    let gw = workers.iter().find(|w| w.info.name == "gpubox").unwrap();
    assert_eq!(gw.busy_gpus, vec![0, 1]);

    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(20)).await;
    assert_eq!(v.succeeded, 3);
    let mut first_two = Vec::new();
    for t in &tasks {
        assert_eq!(t.worker.as_deref(), Some("gpubox"));
        let out = t.last.as_ref().unwrap().stdout_tail.trim().to_string();
        let (cuda, cmesh) = out.split_once(' ').expect("both variables set");
        assert_eq!(cuda, cmesh);
        assert!(cuda == "0" || cuda == "1", "{out}");
        if t.slot < 2 {
            first_two.push(cuda.to_string());
        }
    }
    assert_ne!(first_two[0], first_two[1], "concurrent tasks shared a gpu");
    let (workers, _, _) = c.status().await.unwrap();
    assert!(
        workers.iter().all(|w| w.busy_gpus.is_empty()),
        "gpus released"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn gpu_jobs_explain_why_they_wait() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _g = spawn_worker(&m, gpu_node("gpubox", 4, &[8000, 8000]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;
    let mut j = job("true", 1);
    j.gpus = 2;
    j.vram_mb = 16000;
    let (id, _) = c.submit(j).await.unwrap();
    assert_eq!(
        c.job(id).await.unwrap().blocked_reasons,
        vec!["needs 2 gpus with 16000 MiB VRAM: no connected worker has them"]
    );
    // An invalid request is refused at submit.
    let mut bad = job("true", 1);
    bad.vram_mb = 1;
    assert!(c.submit(bad).await.is_err());
}

// ---- per-worker tokens ---------------------------------------------------

async fn start_with(
    dir: PathBuf,
    addr: &str,
    configure: impl FnOnce(&mut CoordinatorConfig),
) -> Mesh {
    let mut cfg = CoordinatorConfig::new(&dir);
    cfg.heartbeat_timeout = Duration::from_secs(10);
    configure(&mut cfg);
    let c = Coordinator::bind(addr, cfg).await.unwrap();
    Mesh {
        addr: c.local_addr(),
        fp: c.fingerprint().to_string(),
        creds: c.credentials().clone(),
        dir,
        _tmp: None,
        handle: tokio::spawn(c.run()),
    }
}

fn token_worker(m: &Mesh, token: &str, info: NodeInfo) -> JoinHandle<anyhow::Result<()>> {
    let mut cfg = WorkerConfig::new(m.addr.to_string(), &m.fp, token, info);
    cfg.heartbeat = Duration::from_millis(100);
    tokio::spawn(worker::run(cfg))
}

/// Sends a worker hello with `token` and returns the reply and the stream.
async fn hello_worker(m: &Mesh, token: &str, name: &str) -> (Msg, transport::ClientStream) {
    let mut s = transport::connect(&m.addr.to_string(), &m.fp)
        .await
        .unwrap();
    write_msg(
        &mut s,
        &Msg::HelloWorker {
            version: PROTOCOL_VERSION,
            token: token.into(),
            info: node(name, 1, &[]),
        },
    )
    .await
    .unwrap();
    let reply = read_msg(&mut s).await.unwrap().unwrap();
    (reply, s)
}

fn assert_invalid(reply: &Msg) {
    match reply {
        Msg::Rejected { reason } => assert_eq!(reason, "invalid token"),
        other => panic!("expected rejection, got {other:?}"),
    }
}

/// A worker token with the last character of its secret changed.
fn wrong_secret(token: &str) -> String {
    let mut t = token.to_string();
    let last = t.pop().unwrap();
    t.push(if last == '0' { '1' } else { '0' });
    t
}

async fn expect_worker_refused(run: JoinHandle<anyhow::Result<()>>) {
    let r = tokio::time::timeout(Duration::from_secs(15), run)
        .await
        .expect("a refused worker must stop, not retry forever")
        .unwrap();
    let err = r.unwrap_err();
    assert!(err.to_string().contains("invalid token"), "{err:#}");
}

#[tokio::test(flavor = "multi_thread")]
async fn revoking_a_worker_token_disconnects_only_its_workers() {
    let m = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&m).await;
    let (ta, ia) = c.token_create(Some("alpha".into()), None).await.unwrap();
    let (tb, ib) = c
        .token_create(Some("beta".into()), Some(3600))
        .await
        .unwrap();
    assert!(ta.starts_with("cmw_") && ta.contains(&ia.id));
    assert!(ib.expires_ms.is_some() && ia.expires_ms.is_none());
    // Names are unique among live tokens.
    let e = c
        .token_create(Some("alpha".into()), None)
        .await
        .unwrap_err();
    assert!(e.to_string().contains("already exists"), "{e:#}");

    let a = token_worker(&m, &ta, node("alpha", 2, &[]));
    let _b = token_worker(&m, &tb, node("beta", 2, &[]));
    wait_for_workers(&mut c, 2).await;
    let (ws, _, _) = c.status().await.unwrap();
    for w in &ws {
        let t = w.token.as_ref().expect("connected with a worker token");
        assert_eq!(t.name.as_deref(), Some(w.info.name.as_str()));
    }

    let (id, _) = c.submit(job("sleep 0.4; echo ok-{i}", 16)).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (ws, _, _) = c.status().await.unwrap();
        if ws.iter().all(|w| w.busy_slots > 0) {
            break;
        }
        assert!(Instant::now() < deadline, "both workers should be busy");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let (info, disconnected) = c.token_revoke("alpha").await.unwrap();
    assert_eq!((info.id.as_str(), disconnected), (ia.id.as_str(), 1));
    assert!(info.revoked_ms.is_some());
    // The reply comes after the session was torn down.
    let (ws, _, _) = c.status().await.unwrap();
    let names: Vec<_> = ws.iter().map(|w| w.info.name.as_str()).collect();
    assert_eq!(names, ["beta"]);
    // alpha's worker reconnects, is refused, and stops.
    expect_worker_refused(a).await;

    // Its tasks were requeued and the job finishes on beta.
    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(30)).await;
    assert_eq!((v.succeeded, v.failed), (16, 0));
    assert!(tasks.iter().any(|t| t.last.as_ref().unwrap().attempt > 1));

    let (tokens, shared_enabled, shared_workers) = c.token_list().await.unwrap();
    assert!(shared_enabled && shared_workers.is_empty());
    let alpha = tokens.iter().find(|t| t.id == ia.id).unwrap();
    assert!(alpha.revoked_ms.is_some() && alpha.workers.is_empty());
    assert!(alpha.last_used_ms.is_some());
    let beta = tokens.iter().find(|t| t.id == ib.id).unwrap();
    assert!(beta.revoked_ms.is_none() && beta.last_used_ms.is_some());
    assert_eq!(beta.workers.len(), 1);
    assert_eq!(beta.workers[0].name, "beta");

    // Revoked, wrong secret, unknown id, malformed: one identical answer.
    let unknown = format!("cmw_000000000000_{}", "0".repeat(64));
    for t in [ta.as_str(), &wrong_secret(&tb), &unknown, "cmw_x", "nope"] {
        assert_invalid(&hello_worker(&m, t, "probe").await.0);
    }
    // Revoking again: by id it is idempotent, by name it says so.
    c.token_revoke(&ia.id).await.unwrap();
    let e = c.token_revoke("alpha").await.unwrap_err();
    assert!(e.to_string().contains("already revoked"), "{e:#}");
    // The name is free for a replacement machine.
    c.token_create(Some("alpha".into()), None).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn revoking_a_token_closes_its_data_connections() {
    let tmp = tempfile::tempdir().unwrap();
    let m = start_with(tmp.path().to_path_buf(), "127.0.0.1:0", |_| {}).await;
    let mut c = client(&m).await;
    let (ta, _) = c.token_create(Some("a".into()), None).await.unwrap();
    let (tb, _) = c.token_create(Some("b".into()), None).await.unwrap();
    let (welcome, mut ctl) = hello_worker(&m, &ta, "raw").await;
    let Msg::Welcome {
        id: worker_id,
        session: Some(session),
        ..
    } = welcome
    else {
        panic!("{welcome:?}");
    };
    let (job_id, _) = c.submit(job("sleep 30", 1)).await.unwrap();
    let lease = loop {
        if let Msg::Assign { task } = read_msg(&mut ctl).await.unwrap().unwrap() {
            break task.lease;
        }
    };
    let data_hello = |token: &str| Msg::HelloData {
        version: PROTOCOL_VERSION,
        token: token.into(),
        purpose: computemesh::protocol::DataPurpose::Worker {
            worker_id,
            session: session.clone(),
            lease,
        },
    };
    let open = |hello: Msg| {
        let (addr, fp) = (m.addr.to_string(), m.fp.clone());
        async move {
            let mut s = transport::connect(&addr, &fp).await.unwrap();
            write_msg(&mut s, &hello).await.unwrap();
            let reply = read_msg(&mut s).await.unwrap().unwrap();
            (reply, s)
        }
    };
    // Another valid token cannot open data connections for this session.
    assert_invalid(&open(data_hello(&tb)).await.0);
    let (reply, mut data) = open(data_hello(&ta)).await;
    assert!(matches!(reply, Msg::Welcome { .. }), "{reply:?}");

    let (_, n) = c.token_revoke("a").await.unwrap();
    assert_eq!(n, 1);
    // Both the control and the data connection are closed.
    for s in [&mut ctl, &mut data] {
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            // Skip frames already in flight (pings).
            while let Ok(Some(_)) = read_msg(s).await {}
        })
        .await;
        assert!(closed.is_ok(), "connection must be closed on revoke");
    }
    // The running task went back to the queue.
    let v = c.job(job_id).await.unwrap();
    assert_eq!((v.running, v.pending), (0, 1), "{v:?}");
    assert_invalid(&open(data_hello(&ta)).await.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_worker_token_can_be_disabled() {
    let tmp = tempfile::tempdir().unwrap();
    let m = start_with(tmp.path().to_path_buf(), "127.0.0.1:0", |cfg| {
        cfg.shared_worker_token = false
    })
    .await;
    let mut c = client(&m).await;
    // The shared token is refused exactly like a wrong one.
    assert_invalid(&hello_worker(&m, &m.creds.worker_token, "old").await.0);
    expect_worker_refused(spawn_worker(&m, node("old", 1, &[]))).await;
    // The admin token still works, and per-worker tokens do.
    let (t, _) = c.token_create(Some("new".into()), None).await.unwrap();
    let _w = token_worker(&m, &t, node("new", 1, &[]));
    wait_for_workers(&mut c, 1).await;
    let (id, _) = c.submit(job("echo {i}", 2)).await.unwrap();
    let (v, _) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!(v.succeeded, 2);
    let (_, shared_enabled, _) = c.token_list().await.unwrap();
    assert!(!shared_enabled);
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_token_workers_are_listed_and_keep_working() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _w = spawn_worker(&m, node("legacy", 1, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;
    let (ws, _, _) = c.status().await.unwrap();
    assert!(ws[0].token.is_none(), "shared token");
    let (tokens, enabled, shared_workers) = c.token_list().await.unwrap();
    assert!(tokens.is_empty() && enabled);
    assert_eq!(shared_workers.len(), 1);
    assert_eq!(shared_workers[0].name, "legacy");
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_tokens_and_revocations_survive_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let fast_flush = |cfg: &mut CoordinatorConfig| {
        cfg.token_last_used_flush = Duration::from_millis(50);
        cfg.heartbeat_timeout = Duration::from_millis(400);
    };
    let first = start_with(dir.clone(), "127.0.0.1:0", fast_flush).await;
    let addr = first.addr.to_string();
    let mut c = client(&first).await;
    let (keep, ik) = c.token_create(Some("keep".into()), None).await.unwrap();
    let (gone, ig) = c.token_create(Some("gone".into()), None).await.unwrap();
    let w = token_worker(&first, &keep, node("w", 1, &[]));
    wait_for_workers(&mut c, 1).await;
    c.token_revoke("gone").await.unwrap();
    // Give the batched `last_used` write time to happen.
    tokio::time::sleep(Duration::from_millis(500)).await;
    first.handle.abort();
    w.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let second = start_with(dir, &addr, fast_flush).await;
    let mut c = client(&second).await;
    let (tokens, _, _) = c.token_list().await.unwrap();
    assert_eq!(tokens.len(), 2);
    let k = tokens.iter().find(|t| t.id == ik.id).unwrap();
    assert!(k.revoked_ms.is_none() && k.last_used_ms.is_some(), "{k:?}");
    assert_eq!(k.name.as_deref(), Some("keep"));
    let g = tokens.iter().find(|t| t.id == ig.id).unwrap();
    assert!(g.revoked_ms.is_some(), "revocation must survive a restart");
    assert_invalid(&hello_worker(&second, &gone, "x").await.0);
    let _w = token_worker(&second, &keep, node("w", 1, &[]));
    wait_for_workers(&mut c, 1).await;
    drop(first);
}

#[tokio::test(flavor = "multi_thread")]
async fn token_commands_need_a_coordinator_that_supports_them() {
    // A coordinator that predates worker tokens: it announces 1.1 features
    // only. The client must refuse locally (an old coordinator would drop
    // the connection on an unknown request).
    let tmp = tempfile::tempdir().unwrap();
    let id = transport::ServerIdentity::load_or_create(tmp.path()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let acceptor = id.acceptor();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut s = transport::accept(&acceptor, tcp).await.unwrap();
        let _hello = read_msg(&mut s).await.unwrap();
        let welcome = Msg::Welcome {
            id: 0,
            features: vec![features::ARTIFACTS.into()],
            session: None,
        };
        write_msg(&mut s, &welcome).await.unwrap();
        // No token request may arrive: the client gives up locally.
        assert!(!matches!(read_msg(&mut s).await, Ok(Some(_))));
    });
    let mut c = Client::connect(&addr, id.fingerprint(), "a_token")
        .await
        .unwrap();
    for e in [
        c.token_list().await.unwrap_err(),
        c.token_create(None, None).await.unwrap_err(),
        c.token_revoke("x").await.unwrap_err(),
    ] {
        assert!(
            e.to_string().contains("does not support per-worker tokens"),
            "{e:#}"
        );
    }
    drop(c);
    server.await.unwrap();
}

fn after(command: &str, n: i64, deps: &[JobId]) -> JobSpec {
    let mut j = job(command, n);
    j.after = deps.to_vec();
    j
}

#[tokio::test(flavor = "multi_thread")]
async fn dependent_jobs_wait_for_success_and_failures_cascade() {
    let m = coordinator(Duration::from_secs(5)).await;
    let _w = spawn_worker(&m, node("w", 4, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;
    let tmp = tempfile::tempdir().unwrap();
    let d = tmp.path().display();

    // B only succeeds if every task of A ran before it (one attempt).
    let (a, _) = c
        .submit(job(&format!("sleep 0.5; touch {d}/a-{{i}}"), 2))
        .await
        .unwrap();
    let mut b = after(
        &format!("test -f {d}/a-1 && test -f {d}/a-2 && echo ok"),
        2,
        &[a],
    );
    b.max_attempts = 1;
    let (bid, _) = c.submit(b).await.unwrap();
    let v = c.job(bid).await.unwrap();
    assert_eq!((v.running, v.depends_on.clone()), (0, vec![a]), "{v:?}");
    assert_eq!(
        v.blocked_reasons,
        vec![format!("waiting for job {a} (0/2 tasks done)")]
    );
    let (_, jobs, _) = c.status().await.unwrap();
    let sb = jobs.iter().find(|j| j.id == bid).unwrap();
    assert!(!sb.no_eligible_worker && !sb.blocked_reasons.is_empty());
    let (v, _) = wait_done(&mut c, bid, Duration::from_secs(20)).await;
    assert_eq!(v.succeeded, 2, "{v:?}");

    // F fails; G (after F) and H (after G) are cancelled with a reason and
    // never run anything.
    // F waits for a file written once G and H exist, so it cannot fail first.
    let mut f = job(
        &format!("while [ ! -e {d}/f-go ]; do sleep 0.05; done; exit 3"),
        1,
    );
    f.max_attempts = 1;
    let (fid, _) = c.submit(f).await.unwrap();
    let (gid, _) = c
        .submit(after(&format!("touch {d}/g-ran"), 1, &[fid]))
        .await
        .unwrap();
    let (hid, _) = c.submit(after("true", 1, &[gid])).await.unwrap();
    std::fs::write(format!("{d}/f-go"), b"").unwrap();
    let (vh, th) = wait_done(&mut c, hid, Duration::from_secs(20)).await;
    let (vg, tg) = wait_done(&mut c, gid, Duration::from_secs(5)).await;
    assert_eq!((vg.cancelled, vg.succeeded), (1, 0));
    assert_eq!(
        vg.cancel_reason.as_deref(),
        Some(format!("dependency job {fid} failed (1 of 1 tasks failed)").as_str())
    );
    assert_eq!(
        vh.cancel_reason,
        Some(format!(
            "dependency job {gid} was cancelled because one of its own dependencies did not succeed"
        ))
    );
    assert!(tg[0].last.is_none() && th[0].last.is_none());
    assert!(!tmp.path().join("g-ran").exists());
    wait_until(&mut c, hid, Duration::from_secs(10), |v| v.durable).await;
    // A job that already failed cannot be depended on.
    let e = c.submit(after("true", 1, &[fid])).await.unwrap_err();
    assert!(format!("{e:#}").contains("without succeeding"), "{e:#}");

    // Cancelling a dependency cancels its dependents in the same request.
    let (s, _) = c.submit(job("sleep 30", 1)).await.unwrap();
    let (t, _) = c.submit(after("true", 1, &[s])).await.unwrap();
    c.cancel(s).await.unwrap();
    let vt = c.job(t).await.unwrap();
    assert!(vt.finished && vt.durable, "{vt:?}");
    assert_eq!(
        vt.cancel_reason,
        Some(format!("dependency job {s} was cancelled"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn dependency_edges_survive_a_coordinator_restart() {
    let first = coordinator(Duration::from_secs(5)).await;
    let (dir, addr) = (first.dir.clone(), first.addr);
    let mut c = client(&first).await;
    // No worker yet: everything is still pending when the coordinator dies.
    let (a, _) = c.submit(job("echo a-{i}", 2)).await.unwrap();
    let mut f = job("exit 1", 1);
    f.max_attempts = 1;
    let (fid, _) = c.submit(f).await.unwrap();
    let (b, _) = c.submit(after("echo b", 1, &[a])).await.unwrap();
    let (g, _) = c.submit(after("echo g", 1, &[fid])).await.unwrap();
    first.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let second = start(dir, &addr.to_string(), Duration::from_secs(5)).await;
    let mut c = client(&second).await;
    for (id, dep) in [(b, a), (g, fid)] {
        let v = c.job(id).await.unwrap();
        assert_eq!(v.depends_on, vec![dep]);
        assert_eq!(
            v.blocked_reasons,
            vec![format!(
                "waiting for job {dep} (0/{} tasks done)",
                if dep == a { 2 } else { 1 }
            )]
        );
    }
    let _w = spawn_worker(&second, node("w", 4, &[]));
    let (vb, tb) = wait_done(&mut c, b, Duration::from_secs(20)).await;
    assert_eq!(vb.succeeded, 1);
    assert_eq!(tb[0].last.as_ref().unwrap().stdout_tail.trim(), "b");
    let (vg, _) = wait_done(&mut c, g, Duration::from_secs(20)).await;
    assert_eq!(vg.cancelled, 1);
    assert!(vg.cancel_reason.is_some());
    // The cascaded cancel is persisted: it is still there after another
    // restart, with its (re-derived) reason.
    wait_until(&mut c, g, Duration::from_secs(10), |v| v.durable).await;
    second.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let third = start(
        second.dir.clone(),
        &addr.to_string(),
        Duration::from_secs(5),
    )
    .await;
    let mut c = client(&third).await;
    let vg = c.job(g).await.unwrap();
    assert!(vg.finished && vg.cancelled == 1, "{vg:?}");
    assert_eq!(
        vg.cancel_reason,
        Some(format!("dependency job {fid} failed (1 of 1 tasks failed)"))
    );
    drop(first);
}

/// A coordinator that answers the handshake like ComputeMesh 1.1 (no
/// `dependencies` feature) and counts the submits it receives.
async fn coordinator_1_1() -> (
    SocketAddr,
    String,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let id = transport::ServerIdentity::load_or_create(tmp.path()).unwrap();
    let fp = id.fingerprint().to_string();
    let acceptor = id.acceptor();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let submits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = submits.clone();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            let seen = seen.clone();
            tokio::spawn(async move {
                let Ok(tls) = transport::accept(&acceptor, tcp).await else {
                    return;
                };
                let (mut rd, mut wr) = tokio::io::split(tls);
                while let Ok(Some(msg)) = read_msg(&mut rd).await {
                    let reply = match msg {
                        Msg::HelloClient { .. } => Msg::Welcome {
                            id: 0,
                            features: vec![
                                features::DURABLE_COMPLETION.into(),
                                features::IDEMPOTENT_SUBMIT.into(),
                                features::BLOCKED_REASONS.into(),
                                features::ARTIFACTS.into(),
                            ],
                            session: None,
                        },
                        Msg::Submit { .. } => {
                            seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            Msg::Submitted { id: 7, tasks: 1 }
                        }
                        _ => Msg::Ok,
                    };
                    if write_msg(&mut wr, &reply).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (addr, fp, submits, tmp)
}

/// C1 (1.3): the library refuses a broker job before sending it to a
/// coordinator that does not know execution backends, which would drop the
/// isolation fields and run the tasks natively, as the worker's user.
#[tokio::test(flavor = "multi_thread")]
async fn broker_jobs_are_never_sent_to_a_coordinator_without_isolation() {
    let (addr, fp, submits, _tmp) = coordinator_1_1().await;
    let mut c = Client::connect(&addr.to_string(), &fp, "token")
        .await
        .unwrap();
    assert!(!c.supports(features::ISOLATION));
    let mut j = job("true", 1);
    j.isolation = computemesh::isolation::Isolation::Broker;
    j.broker = Some(computemesh::isolation::BrokerGrants {
        policy_digest: format!("sha256:{}", "a".repeat(64)),
        ..Default::default()
    });
    let e = c.submit(j.clone()).await.unwrap_err();
    assert!(
        format!("{e:#}").contains("does not support execution backends"),
        "{e:#}"
    );
    // Through the idempotent path too.
    assert!(c.submit_with_id(j, Some("k".into())).await.is_err());
    // Services likewise: an older coordinator would run each replica once.
    let mut s = job("true", 1);
    s.service = Some(computemesh::protocol::ServiceSpec {
        port: false,
        health: None,
        max_backoff_secs: 300,
    });
    let e = c.submit(s).await.unwrap_err();
    assert!(
        format!("{e:#}").contains("does not support services"),
        "{e:#}"
    );
    assert_eq!(submits.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(c.submit(job("true", 1)).await.unwrap(), (7, 1));
}

#[tokio::test(flavor = "multi_thread")]
async fn dependencies_are_never_sent_to_a_coordinator_without_them() {
    let (addr, fp, submits, _tmp) = coordinator_1_1().await;
    let mut c = Client::connect(&addr.to_string(), &fp, "token")
        .await
        .unwrap();
    assert!(!c.supports(features::DEPENDENCIES));
    let e = c.submit(after("true", 1, &[1])).await.unwrap_err();
    assert!(
        format!("{e:#}").contains("does not support job dependencies"),
        "{e:#}"
    );
    let mut j = job("true", 1);
    j.inputs_from = vec![1];
    assert!(c.submit(j).await.is_err());
    assert_eq!(submits.load(std::sync::atomic::Ordering::SeqCst), 0);
    // Jobs without dependencies still go through.
    assert_eq!(c.submit(job("true", 1)).await.unwrap(), (7, 1));
    assert_eq!(submits.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// ---- review 1.2 ------------------------------------------------------------

/// `cmesh coordinator` shuts down on Ctrl-C by dropping `Coordinator::run`
/// (exactly like `handle.abort()` here). Nothing flushes the batched
/// `last_used` times on that path, so every use since the last periodic
/// flush (default: one minute) is lost on a clean shutdown, not only on a
/// crash as documented.
#[tokio::test(flavor = "multi_thread")]
async fn token_last_used_survives_a_clean_shutdown() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    // Default flush interval (60 s).
    let first = start_with(dir.clone(), "127.0.0.1:0", |_| {}).await;
    let addr = first.addr.to_string();
    let mut c = client(&first).await;
    let (tok, info) = c.token_create(Some("box".into()), None).await.unwrap();
    let w = token_worker(&first, &tok, node("w", 1, &[]));
    wait_for_workers(&mut c, 1).await;
    let (tokens, _, _) = c.token_list().await.unwrap();
    assert!(tokens[0].last_used_ms.is_some(), "used in memory");
    // Clean shutdown (what Ctrl-C does in `cmesh coordinator`).
    first.handle.abort();
    w.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let second = start_with(dir, &addr, |_| {}).await;
    let mut c = client(&second).await;
    let (tokens, _, _) = c.token_list().await.unwrap();
    let t = tokens.iter().find(|t| t.id == info.id).unwrap();
    assert!(
        t.last_used_ms.is_some(),
        "last_used of a token used before a clean shutdown was lost: {t:?}"
    );
    drop(first);
}

/// The graceful path `cmesh coordinator` takes on Ctrl-C/SIGTERM: stop
/// serving, then wait for every pending write (here the batched
/// `last_used`) to commit before returning, so a restart right away sees it.
#[tokio::test(flavor = "multi_thread")]
async fn run_until_commits_pending_writes_before_returning() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let coord = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(&dir))
        .await
        .unwrap();
    let m = Mesh {
        addr: coord.local_addr(),
        fp: coord.fingerprint().to_string(),
        creds: coord.credentials().clone(),
        dir: dir.clone(),
        _tmp: None,
        handle: tokio::spawn(std::future::pending()),
    };
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let run = tokio::spawn(coord.run_until(async {
        let _ = stop_rx.await;
    }));
    let mut c = client(&m).await;
    let (tok, info) = c.token_create(None, None).await.unwrap();
    let w = token_worker(&m, &tok, node("w", 1, &[]));
    wait_for_workers(&mut c, 1).await;
    stop_tx.send(()).unwrap();
    run.await.unwrap().unwrap();
    w.abort();
    m.handle.abort();

    // No grace period: run_until returned after the commit.
    let second = start_with(dir, "127.0.0.1:0", |_| {}).await;
    let mut c = client(&second).await;
    let (tokens, _, _) = c.token_list().await.unwrap();
    let t = tokens.iter().find(|t| t.id == info.id).unwrap();
    assert!(t.last_used_ms.is_some(), "{t:?}");
}

/// Review 1.2 end to end: the reason a dependent was cancelled is stored
/// with the cancel, so it survives a restart after retention deleted the
/// failed dependency (and `cmesh wait` keeps exiting 2 for it).
#[tokio::test(flavor = "multi_thread")]
async fn cancel_reason_survives_retention_of_its_dependency_and_a_restart() {
    let first = coordinator(Duration::from_secs(5)).await;
    let (dir, addr) = (first.dir.clone(), first.addr);
    let mut c = client(&first).await;
    let mut f = job("exit 3", 1);
    f.max_attempts = 1;
    let (fid, _) = c.submit(f).await.unwrap();
    let (g, _) = c.submit(after("true", 1, &[fid])).await.unwrap();
    // The worker joins only now, so `f` cannot fail before `g` exists.
    let _w = spawn_worker(&first, node("w", 2, &[]));
    let (vg, _) = wait_done(&mut c, g, Duration::from_secs(20)).await;
    let reason = format!("dependency job {fid} failed (1 of 1 tasks failed)");
    assert_eq!(vg.cancel_reason.as_deref(), Some(reason.as_str()));
    wait_until(&mut c, g, Duration::from_secs(10), |v| v.durable).await;
    first.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;
    // What retention does once nothing depends on the failed job any more.
    computemesh::storage::Storage::open(&dir.join(computemesh::coordinator::STATE_DB))
        .unwrap()
        .delete_job(fid)
        .unwrap();

    let second = start(dir, &addr.to_string(), Duration::from_secs(5)).await;
    let mut c = client(&second).await;
    assert!(c.job(fid).await.is_err(), "the dependency is gone");
    let vg = c.job(g).await.unwrap();
    assert!(vg.finished && vg.cancelled == 1, "{vg:?}");
    assert_eq!(vg.cancel_reason.as_deref(), Some(reason.as_str()));
    drop(first);
}

/// Review 1.2: tokens revoked longer ago than the retention are deleted by
/// housekeeping (and stay refused), so they stop counting toward the
/// stored-token bound.
#[tokio::test(flavor = "multi_thread")]
async fn long_revoked_tokens_are_purged() {
    let first = coordinator(Duration::from_secs(5)).await;
    let mut c = client(&first).await;
    let (old, old_info) = c.token_create(Some("old".into()), None).await.unwrap();
    let (_keep, keep_info) = c.token_create(Some("keep".into()), None).await.unwrap();
    c.token_revoke(&old_info.id).await.unwrap();
    first.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let dir = first.dir.clone();
    let second = start_with(dir.clone(), "127.0.0.1:0", |cfg| {
        cfg.token_retention = Duration::from_millis(1);
    })
    .await;
    let mut c = client(&second).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (tokens, _, _) = c.token_list().await.unwrap();
        if tokens.len() == 1 {
            assert_eq!(tokens[0].id, keep_info.id);
            break;
        }
        assert!(Instant::now() < deadline, "never purged: {tokens:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (reply, _s) = hello_worker(&second, &old, "w").await;
    assert_invalid(&reply);
    second.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;
    // The delete was committed: still gone after a restart with the
    // default retention.
    let third = start_with(dir, "127.0.0.1:0", |_| {}).await;
    let mut c = client(&third).await;
    let (tokens, _, _) = c.token_list().await.unwrap();
    assert_eq!(
        tokens.iter().map(|t| t.id.clone()).collect::<Vec<_>>(),
        vec![keep_info.id]
    );
    drop(first);
}

/// 1.2.1 (security review): a worker reports its own capacity. One claiming
/// four billion slots used to be handed every queued task; the coordinator
/// now caps the claim (`--max-worker-slots`), so an honest worker still gets
/// work.
#[tokio::test(flavor = "multi_thread")]
async fn worker_cannot_claim_the_whole_queue() {
    let tmp = tempfile::tempdir().unwrap();
    let m = start_with(tmp.path().to_path_buf(), "127.0.0.1:0", |cfg| {
        cfg.max_worker_slots = 4;
    })
    .await;
    let _rogue = spawn_worker(&m, node("rogue", 4_000_000_000, &["gpu"]));
    let _honest = spawn_worker(&m, node("honest", 2, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 2).await;

    let (ws, _, _) = c.status().await.unwrap();
    let rogue = ws.iter().find(|w| w.info.name == "rogue").unwrap();
    assert_eq!(rogue.info.slots, 4, "claim must be capped");

    let (id, _) = c.submit(job("sleep 0.5; echo ok-{i}", 30)).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (ws, _, _) = c.status().await.unwrap();
        let busy = |n: &str| ws.iter().find(|w| w.info.name == n).unwrap().busy_slots;
        assert!(busy("rogue") <= 4);
        if busy("honest") > 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the honest worker never got work"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = c.cancel(id).await;
    drop(tmp);
}

/// 1.2.1 (review): the slot cap is per session, so a per-worker token gets
/// one live session; a newer one replaces the older (as after a reconnect).
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_token_has_one_live_session() {
    let tmp = tempfile::tempdir().unwrap();
    let m = start_with(tmp.path().to_path_buf(), "127.0.0.1:0", |cfg| {
        cfg.max_worker_slots = 4;
    })
    .await;
    let mut c = client(&m).await;
    let (tok, info) = c.token_create(Some("solo".into()), None).await.unwrap();
    let mut sessions = Vec::new();
    for i in 0..5 {
        let (reply, s) = hello_worker(&m, &tok, &format!("s{i}")).await;
        assert!(matches!(reply, Msg::Welcome { .. }), "{reply:?}");
        sessions.push(s);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (ws, _, _) = c.status().await.unwrap();
        let mine: Vec<_> = ws
            .iter()
            .filter(|w| w.token.as_ref().map(|t| t.id.as_str()) == Some(info.id.as_str()))
            .collect();
        if mine.len() == 1 {
            assert_eq!(mine[0].info.name, "s4", "the newest session stays");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{} sessions still live",
            mine.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(sessions);
}

fn service(
    command: &str,
    replicas: i64,
    health: Option<computemesh::protocol::HealthCheck>,
) -> JobSpec {
    JobSpec {
        start: 0,
        end: replicas - 1,
        max_attempts: 1,
        service: Some(computemesh::protocol::ServiceSpec {
            port: true,
            health,
            max_backoff_secs: 1,
        }),
        ..job(command, 1)
    }
}

/// 1.3 services end to end: replicas get a port and an endpoint, a replica
/// that exits is started again, one that fails its health check is killed
/// and started again, and stopping the service ends it for good.
#[tokio::test(flavor = "multi_thread")]
async fn services_restart_report_endpoints_and_stop() {
    let m = coordinator(Duration::from_secs(2)).await;
    let tmp = tempfile::tempdir().unwrap();
    let d = tmp.path().display();
    let _w = spawn_worker(&m, node("w", 4, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    // Two replicas, ready at once (no health check): endpoints are the
    // worker's address and each replica's port, which it also sees as
    // {port}, PORT and CMESH_PORT.
    let (a, n) = c
        .submit(service(
            &format!("echo {{port}} $PORT $CMESH_PORT > {d}/port-{{i}}; exec sleep 1000"),
            2,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(n, 2);
    wait_until(&mut c, a, Duration::from_secs(10), |v| {
        v.endpoints.len() == 2
    })
    .await;
    let v = c.job(a).await.unwrap();
    assert!(v.service && !v.finished);
    for (i, ep) in v.endpoints.iter().enumerate() {
        let port = ep.strip_prefix("127.0.0.1:").expect("worker address");
        // Without a health check a replica is ready once its process has
        // started, which can be before its shell has written the file.
        let deadline = Instant::now() + Duration::from_secs(10);
        let seen = loop {
            let s = std::fs::read_to_string(format!("{d}/port-{i}")).unwrap_or_default();
            if s.ends_with('\n') || Instant::now() >= deadline {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(
            v.endpoints
                .iter()
                .any(|e| seen.trim() == format!("{p} {p} {p}", p = &e[10..])),
            "replica {i} saw {seen:?}, endpoints {:?} ({port})",
            v.endpoints
        );
    }

    // A replica that keeps exiting is started again (backoff capped at 1 s).
    let (b, _) = c
        .submit(service(&format!("echo x >> {d}/starts; exit 1"), 1, None))
        .await
        .unwrap();
    wait_until(&mut c, b, Duration::from_secs(15), |v| v.restarts >= 3).await;
    assert!(
        std::fs::read_to_string(format!("{d}/starts"))
            .unwrap()
            .lines()
            .count()
            >= 3
    );

    // A replica failing its health check is killed and started again.
    let check = computemesh::protocol::HealthCheck {
        probe: computemesh::protocol::Probe::Exec {
            command: format!("test -e {d}/healthy"),
        },
        interval_secs: 1,
        timeout_secs: 1,
        failure_threshold: 2,
        start_period_secs: 0,
    };
    let (h, _) = c
        .submit(service("exec sleep 1000", 1, Some(check)))
        .await
        .unwrap();
    wait_until(&mut c, h, Duration::from_secs(20), |v| v.restarts >= 1).await;
    let (_, tasks, _) = c.job_tasks(h, false, false, None).await.unwrap();
    let err = tasks[0]
        .last
        .as_ref()
        .and_then(|r| r.error.clone())
        .unwrap_or_default();
    assert!(err.contains("health check failed"), "{err}");
    assert!(c.job(h).await.unwrap().endpoints.is_empty());
    // Once the check passes, the replica becomes an endpoint.
    std::fs::write(format!("{d}/healthy"), b"").unwrap();
    wait_until(&mut c, h, Duration::from_secs(20), |v| {
        v.endpoints.len() == 1
    })
    .await;

    // Stopping ends a service for good: its replicas are killed.
    for id in [a, b, h] {
        c.cancel(id).await.unwrap();
        let (v, _) = wait_done(&mut c, id, Duration::from_secs(10)).await;
        assert!(v.finished && v.endpoints.is_empty(), "{v:?}");
    }
    // The stop is recorded at once; a replica's slot is freed when its worker
    // reports that the process is gone.
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.status().await.unwrap().0[0].busy_slots != 0 {
        assert!(Instant::now() < deadline, "replicas still hold slots");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Whether a process with this pid exists (`kill -0`).
fn pid_alive(pid: &str) -> bool {
    std::process::Command::new("sh")
        .args(["-c", &format!("kill -0 {pid} 2>/dev/null")])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// Pids an exec health check recorded in `file`, one per line.
fn recorded_pids(file: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(file)
        .unwrap_or_default()
        .lines()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect()
}

/// Waits until every pid is gone; panics naming the survivors.
async fn assert_all_gone(pids: &[String], within: Duration, what: &str) {
    assert!(!pids.is_empty(), "{what}: the check recorded no pids");
    let end = Instant::now() + within;
    loop {
        let alive: Vec<&String> = pids.iter().filter(|p| pid_alive(p)).collect();
        if alive.is_empty() {
            return;
        }
        if Instant::now() > end {
            // Do not leave them behind for the next test run.
            for p in &alive {
                let _ = std::process::Command::new("kill").args(["-9", p]).status();
            }
            panic!("{what}: health-check processes still alive: {alive:?}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_pids(file: &std::path::Path, n: usize, limit: Duration) -> Vec<String> {
    let end = Instant::now() + limit;
    loop {
        let p = recorded_pids(file);
        if p.len() >= n {
            return p;
        }
        assert!(Instant::now() < end, "no health check ran ({file:?})");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn exec_check(command: String, timeout_secs: u64) -> computemesh::protocol::HealthCheck {
    computemesh::protocol::HealthCheck {
        probe: computemesh::protocol::Probe::Exec { command },
        interval_secs: 1,
        timeout_secs,
        failure_threshold: 1000,
        start_period_secs: 0,
    }
}

/// CM13-01: an exec health check's whole process tree is ended, not just its
/// shell: when the check exits, when it times out, when the service is
/// stopped or the replica exits while a check runs, and when the worker
/// shuts down. This is process-tree cleanup, not isolation: a process that
/// leaves the check's process group on purpose (`setsid`) is not covered.
#[tokio::test(flavor = "multi_thread")]
async fn health_check_processes_do_not_outlive_their_check() {
    let m = coordinator(Duration::from_secs(2)).await;
    let tmp = tempfile::tempdir().unwrap();
    let d = tmp.path();
    let w = spawn_worker(&m, node("w", 8, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    // 1. A check that passes but leaves a child behind.
    let f1 = d.join("exits");
    let (s1, _) = c
        .submit(service(
            "exec sleep 1000",
            1,
            Some(exec_check(
                format!("sleep 300 & echo $! >> {}; exit 0", f1.display()),
                5,
            )),
        ))
        .await
        .unwrap();
    wait_until(&mut c, s1, Duration::from_secs(15), |v| {
        v.endpoints.len() == 1
    })
    .await;
    let p1 = wait_for_pids(&f1, 2, Duration::from_secs(10)).await;
    assert_all_gone(&p1, Duration::from_secs(3), "check exited").await;

    // 2. A check that times out with a child still running.
    let f2 = d.join("timeout");
    let (s2, _) = c
        .submit(service(
            "exec sleep 1000",
            1,
            Some(exec_check(
                format!(
                    "echo $$ >> {f}; sleep 300 & echo $! >> {f}; wait",
                    f = f2.display()
                ),
                1,
            )),
        ))
        .await
        .unwrap();
    let p2 = wait_for_pids(&f2, 4, Duration::from_secs(15)).await;
    assert_all_gone(&p2, Duration::from_secs(4), "check timed out").await;

    // 3. The service is stopped while a check is running (the reviewer's case).
    let f3 = d.join("stopped");
    let (s3, _) = c
        .submit(service(
            "exec sleep 1000",
            1,
            Some(exec_check(
                format!("sleep 300 & echo $! >> {}; wait", f3.display()),
                600,
            )),
        ))
        .await
        .unwrap();
    let p3 = wait_for_pids(&f3, 1, Duration::from_secs(10)).await;
    c.cancel(s3).await.unwrap();
    let (v3, _) = wait_done(&mut c, s3, Duration::from_secs(10)).await;
    assert!(v3.finished, "{v3:?}");
    assert_all_gone(&p3, Duration::from_secs(3), "service stopped").await;

    // 4. The replica exits while a check is running.
    let f4 = d.join("replica-exit");
    let (s4, _) = c
        .submit(service(
            "sleep 2; exit 1",
            1,
            Some(exec_check(
                format!("sleep 300 & echo $! >> {}; wait", f4.display()),
                600,
            )),
        ))
        .await
        .unwrap();
    let p4 = wait_for_pids(&f4, 1, Duration::from_secs(10)).await;
    wait_until(&mut c, s4, Duration::from_secs(15), |v| v.restarts >= 1).await;
    assert_all_gone(&p4, Duration::from_secs(3), "replica exited").await;

    // 5. The worker shuts down while a check is running.
    let f5 = d.join("worker-stop");
    let (_s5, _) = c
        .submit(service(
            "exec sleep 1000",
            1,
            Some(exec_check(
                format!("sleep 300 & echo $! >> {}; wait", f5.display()),
                600,
            )),
        ))
        .await
        .unwrap();
    let p5 = wait_for_pids(&f5, 1, Duration::from_secs(10)).await;
    for id in [s1, s2, s4] {
        c.cancel(id).await.unwrap();
    }
    w.abort();
    let _ = w.await;
    assert_all_gone(&p5, Duration::from_secs(3), "worker shut down").await;
}

/// D-1 (Chronos rc.3 campaign) end to end: a replica restarted because its
/// worker was lost, or because the coordinator restarted, counts in the
/// service's `restarts`, not only its own exits.
#[tokio::test(flavor = "multi_thread")]
async fn service_restarts_count_lost_workers_and_coordinator_restarts() {
    let first = coordinator(Duration::from_secs(2)).await;
    let (dir, addr) = (first.dir.clone(), first.addr);
    let w1 = spawn_worker(&first, node("w1", 2, &[]));
    let mut c = Client::connect(&addr.to_string(), &first.fp, &first.creds.admin_token)
        .await
        .unwrap();
    wait_for_workers(&mut c, 1).await;
    let (id, _) = c.submit(service("exec sleep 1000", 1, None)).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| {
        v.endpoints.len() == 1
    })
    .await;
    assert_eq!(c.job(id).await.unwrap().restarts, 0);

    // The worker goes away; the replica starts again on another worker.
    w1.abort();
    let _ = w1.await;
    let w2 = spawn_worker(&first, node("w2", 2, &[]));
    wait_until(&mut c, id, Duration::from_secs(15), |v| {
        v.restarts == 1 && v.endpoints.len() == 1
    })
    .await;

    // The coordinator restarts while the replica runs.
    first.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let second = start(dir, &addr.to_string(), Duration::from_secs(2)).await;
    let mut c = client(&second).await;
    wait_until(&mut c, id, Duration::from_secs(20), |v| {
        v.restarts == 2 && v.endpoints.len() == 1
    })
    .await;

    c.cancel(id).await.unwrap();
    wait_done(&mut c, id, Duration::from_secs(10)).await;
    w2.abort();
    drop(first);
}

// ---- CM13-04: a service replica starts only after its start record has
// committed (docs/design/cm13-04-service-start-durability.md). Storage is
// held up by holding SQLite's write lock on the coordinator's database.

/// Holds SQLite's write lock on `<dir>/state.db` until dropped.
struct WriteLock {
    release: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

fn hold_write_lock(dir: &std::path::Path) -> WriteLock {
    let db = dir.join("state.db");
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let thread = std::thread::spawn(move || {
        let c = rusqlite::Connection::open(db).unwrap();
        c.busy_timeout(Duration::from_secs(10)).unwrap();
        c.execute_batch("BEGIN EXCLUSIVE").unwrap();
        locked_tx.send(()).unwrap();
        let _ = release_rx.recv();
        c.execute_batch("ROLLBACK").unwrap();
    });
    locked_rx.recv().unwrap();
    WriteLock {
        release: Some(release_tx),
        thread: Some(thread),
    }
}

impl Drop for WriteLock {
    fn drop(&mut self) {
        drop(self.release.take());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Lines in `file` (0 if it does not exist): one per replica start.
fn starts(file: &std::path::Path) -> usize {
    std::fs::read_to_string(file).map_or(0, |s| s.lines().count())
}

async fn wait_starts(file: &std::path::Path, n: usize, limit: Duration) {
    let deadline = Instant::now() + limit;
    while starts(file) < n {
        assert!(Instant::now() < deadline, "{n} starts never happened");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A one-replica service needing 2 slots, which records each start in
/// `marker`. Submitted while only a 1-slot worker is connected, it stays
/// pending until a bigger worker joins.
fn recorded_service(marker: &std::path::Path) -> JobSpec {
    JobSpec {
        cpus: 2,
        ..service(
            &format!("echo $$ >> {}; exec sleep 1000", marker.display()),
            1,
            None,
        )
    }
}

/// A mesh with a 1-slot worker and a pending [`recorded_service`].
async fn pending_service(
    m: &Mesh,
    marker: &std::path::Path,
) -> (Client, JobId, JoinHandle<anyhow::Result<()>>) {
    let w1 = spawn_worker(m, node("small", 1, &[]));
    let mut c = client(m).await;
    wait_for_workers(&mut c, 1).await;
    let (id, _) = c.submit(recorded_service(marker)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(starts(marker), 0);
    (c, id, w1)
}

#[tokio::test(flavor = "multi_thread")]
async fn service_replica_starts_only_after_its_start_record_commits() {
    let m = coordinator(Duration::from_secs(5)).await;
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("starts");
    let (mut c, id, _w1) = pending_service(&m, &marker).await;

    let lock = hold_write_lock(&m.dir);
    let _w2 = spawn_worker(&m, node("big", 2, &[]));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(starts(&marker), 0, "started before its record committed");
    drop(lock);
    wait_starts(&marker, 1, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(starts(&marker), 1, "dispatched twice");
    assert_eq!(c.job(id).await.unwrap().restarts, 0);
    c.cancel(id).await.unwrap();
    wait_done(&mut c, id, Duration::from_secs(10)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn service_cancelled_while_its_start_record_commits_never_starts() {
    let m = coordinator(Duration::from_secs(5)).await;
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("starts");
    let (c, id, _w1) = pending_service(&m, &marker).await;

    let lock = hold_write_lock(&m.dir);
    let _w2 = spawn_worker(&m, node("big", 2, &[]));
    tokio::time::sleep(Duration::from_millis(700)).await;
    // The cancel's own reply waits for storage too.
    let cancel = tokio::spawn(async move {
        let mut c = c;
        c.cancel(id).await.unwrap();
        c
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(lock);
    let mut c = cancel.await.unwrap();
    let (v, _) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert!(v.finished, "{v:?}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(starts(&marker), 0, "a cancelled replica started");
}

#[tokio::test(flavor = "multi_thread")]
async fn service_worker_lost_while_its_start_record_commits() {
    let m = coordinator(Duration::from_secs(5)).await;
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("starts");
    let (mut c, id, _w1) = pending_service(&m, &marker).await;

    let lock = hold_write_lock(&m.dir);
    let w2 = spawn_worker(&m, node("big", 2, &[]));
    tokio::time::sleep(Duration::from_millis(700)).await;
    w2.abort();
    let _ = w2.await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _w3 = spawn_worker(&m, node("big2", 2, &[]));
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(starts(&marker), 0);
    drop(lock);
    wait_starts(&marker, 1, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    // The lost worker's lease is never sent; the newer one is, once.
    assert_eq!(starts(&marker), 1);
    let (v, tasks, _) = c.job_tasks(id, false, true, None).await.unwrap();
    assert_eq!(tasks[0].worker.as_deref(), Some("big2"), "{tasks:?}");
    // CM13-05: the dispatch to the lost worker was never sent, so it is not
    // a restart (rc.5 counted it, outside the documented bound).
    assert_eq!(v.restarts, 0);
    c.cancel(id).await.unwrap();
    wait_done(&mut c, id, Duration::from_secs(10)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn service_whose_start_record_cannot_commit_is_retried_not_started() {
    let m = coordinator(Duration::from_secs(5)).await;
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("starts");
    let (mut c, id, _w1) = pending_service(&m, &marker).await;

    // The commit fails only after two 5 s busy timeouts: the group commit,
    // then the persister's retry of each batch on its own. Hold the lock
    // past both (about 10 s), so the failure and the 1 s retry happen; the
    // retried dispatch then waits for the lock and starts after it.
    let lock = hold_write_lock(&m.dir);
    let _w2 = spawn_worker(&m, node("big", 2, &[]));
    tokio::time::sleep(Duration::from_secs(13)).await;
    assert_eq!(starts(&marker), 0, "started without a committed record");
    drop(lock);
    wait_starts(&marker, 1, Duration::from_secs(15)).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(starts(&marker), 1);
    assert_eq!(c.job(id).await.unwrap().restarts, 0);
    c.cancel(id).await.unwrap();
    wait_done(&mut c, id, Duration::from_secs(10)).await;
}

/// CM13-06: a replica attempt that fails before its process starts (here
/// its working directory does not exist yet, so spawning fails) is retried
/// with backoff but is not a restart. rc.6 and earlier counted each one.
#[tokio::test(flavor = "multi_thread")]
async fn service_attempts_that_never_start_are_not_restarts() {
    let m = coordinator(Duration::from_secs(5)).await;
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("starts");
    let dir = tmp.path().join("not-yet");
    let _w = spawn_worker(&m, node("w", 2, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;
    let spec = JobSpec {
        cwd: Some(dir.to_string_lossy().into_owned()),
        ..service(
            &format!("echo $$ >> {}; exec sleep 1000", marker.display()),
            1,
            None,
        )
    };
    let (id, _) = c.submit(spec).await.unwrap();
    // Several attempts fail (backoff 1 s at most).
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (_, tasks, _) = c.job_tasks(id, false, true, None).await.unwrap();
        let err = tasks[0].last.as_ref().and_then(|r| r.error.clone());
        if err.is_some_and(|e| e.contains("failed to start")) {
            break;
        }
        assert!(Instant::now() < deadline, "no failed attempt: {tasks:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (v, tasks, _) = c.job_tasks(id, false, true, None).await.unwrap();
    assert_eq!(starts(&marker), 0);
    assert_eq!(tasks[0].attempts, 0, "a failed start counted as an attempt");
    assert_eq!(v.restarts, 0, "never started, yet restarts {}", v.restarts);

    std::fs::create_dir(&dir).unwrap();
    wait_starts(&marker, 1, Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(starts(&marker), 1);
    assert_eq!(c.job(id).await.unwrap().restarts, 0, "1 start, no restart");
    c.cancel(id).await.unwrap();
    wait_done(&mut c, id, Duration::from_secs(10)).await;
}

/// Batch tasks keep 1.2's semantics: their starts are not persisted, so
/// they start while storage is held up and leave no task row behind.
#[tokio::test(flavor = "multi_thread")]
async fn batch_starts_do_not_wait_for_storage() {
    let m = coordinator(Duration::from_secs(5)).await;
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("starts");
    let _w1 = spawn_worker(&m, node("small", 1, &[]));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;
    let (id, _) = c
        .submit(JobSpec {
            cpus: 2,
            ..job(
                &format!("echo $$ >> {}; exec sleep 1000", marker.display()),
                1,
            )
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let lock = hold_write_lock(&m.dir);
    let _w2 = spawn_worker(&m, node("big", 2, &[]));
    wait_starts(&marker, 1, Duration::from_secs(4)).await;
    drop(lock);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let db = rusqlite::Connection::open(m.dir.join("state.db")).unwrap();
    let rows: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM tasks WHERE job_id = ?1",
            [id as i64],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, 0, "a batch start was persisted");
    c.cancel(id).await.unwrap();
    wait_done(&mut c, id, Duration::from_secs(10)).await;
}

// ---- A cancel whose commit fails. docs/failure-semantics.md: "the client
// gets `error: accepted but not persisted: …` and the cancel does not survive
// a restart". So after a restart the job must be whole again.

/// Cancels `id` while storage refuses writes, lets storage recover, then
/// restarts the coordinator on the same state directory and address.
async fn cancel_fails_to_commit_then_restart(first: &Mesh, mut c: Client, id: JobId) -> Mesh {
    // As above: the commit fails after two 5 s busy timeouts.
    let lock = hold_write_lock(&first.dir);
    let e = c.cancel(id).await.unwrap_err();
    assert!(
        e.to_string().contains("accepted but not persisted"),
        "{e:#}"
    );
    drop(lock);
    restart_after_failed_cancel(first, c).await
}

async fn restart_after_failed_cancel(first: &Mesh, mut c: Client) -> Mesh {
    // Batches commit in queue order, so once this submit is acknowledged,
    // everything the cancel left behind is on disk too.
    c.submit(job("true", 1)).await.unwrap();
    first.handle.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (dir, addr) = (first.dir.clone(), first.addr.to_string());
    start(dir, &addr, Duration::from_secs(5)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn service_runs_again_after_a_cancel_that_did_not_commit() {
    let first = coordinator(Duration::from_secs(5)).await;
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("starts");
    let _w = spawn_worker(&first, node("w", 1, &[]));
    let mut c = client(&first).await;
    let command = format!("echo $$ >> {}; exec sleep 1000", marker.display());
    let (id, _) = c.submit(service(&command, 1, None)).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| {
        v.endpoints.len() == 1
    })
    .await;
    wait_starts(&marker, 1, Duration::from_secs(10)).await;

    let second = cancel_fails_to_commit_then_restart(&first, c, id).await;
    let mut c = client(&second).await;
    wait_until(&mut c, id, Duration::from_secs(15), |v| {
        v.endpoints.len() == 1
    })
    .await;
    // `restarts` never undercounts: the cancel stopped a running replica.
    wait_starts(&marker, 2, Duration::from_secs(10)).await;
    let v = c.job(id).await.unwrap();
    assert_eq!((starts(&marker), v.restarts), (2, 1), "{v:?}");
}

/// The replica's start record fails to commit too, so it never ran before
/// the restart, and its first start is not a restart.
#[tokio::test(flavor = "multi_thread")]
async fn unstarted_replica_counts_no_restart_after_a_cancel_that_did_not_commit() {
    let first = coordinator(Duration::from_secs(5)).await;
    let tmp = tempfile::tempdir().unwrap();
    let marker = tmp.path().join("starts");
    let (mut c, id, _w1) = pending_service(&first, &marker).await;

    let lock = hold_write_lock(&first.dir);
    let _w2 = spawn_worker(&first, node("big", 2, &[]));
    tokio::time::sleep(Duration::from_millis(700)).await;
    let e = c.cancel(id).await.unwrap_err();
    assert!(
        e.to_string().contains("accepted but not persisted"),
        "{e:#}"
    );
    drop(lock);
    let second = restart_after_failed_cancel(&first, c).await;
    let mut c = client(&second).await;
    wait_starts(&marker, 1, Duration::from_secs(15)).await;
    let v = c.job(id).await.unwrap();
    assert_eq!((starts(&marker), v.restarts), (1, 0), "{v:?}");
}

/// Cancelling again once storage works makes the cancel last.
#[tokio::test(flavor = "multi_thread")]
async fn second_cancel_lasts_after_one_that_did_not_commit() {
    let first = coordinator(Duration::from_secs(5)).await;
    let _w = spawn_worker(&first, node("w", 1, &[]));
    let mut c = client(&first).await;
    let (id, _) = c.submit(service("exec sleep 1000", 2, None)).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| {
        v.endpoints.len() == 1
    })
    .await;
    let lock = hold_write_lock(&first.dir);
    c.cancel(id).await.unwrap_err();
    drop(lock);
    c.cancel(id).await.unwrap();
    // `cmesh wait` returns too: the finish mark was lost with the first cancel.
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.durable).await;

    let second = restart_after_failed_cancel(&first, c).await;
    let mut c = client(&second).await;
    let (v, _) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!((v.cancelled, v.restarts), (2, 0), "{v:?}");
}

/// One replica runs and one waits for a slot when the cancel fails. After the
/// restart there is room for both.
#[tokio::test(flavor = "multi_thread")]
async fn service_gets_all_replicas_back_after_a_cancel_that_did_not_commit() {
    let first = coordinator(Duration::from_secs(5)).await;
    let _w1 = spawn_worker(&first, node("w1", 1, &[]));
    let mut c = client(&first).await;
    let (id, _) = c.submit(service("exec sleep 1000", 2, None)).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| {
        v.endpoints.len() == 1
    })
    .await;

    let second = cancel_fails_to_commit_then_restart(&first, c, id).await;
    let _w2 = spawn_worker(&second, node("w2", 1, &[]));
    let mut c = client(&second).await;
    wait_until(&mut c, id, Duration::from_secs(15), |v| {
        v.endpoints.len() == 2
    })
    .await;
}

/// The same for a batch job: one task runs and two wait when the cancel fails.
#[tokio::test(flavor = "multi_thread")]
async fn batch_job_runs_every_task_after_a_cancel_that_did_not_commit() {
    let first = coordinator(Duration::from_secs(5)).await;
    let tmp = tempfile::tempdir().unwrap();
    let gate = tmp.path().join("gate");
    let _w = spawn_worker(&first, node("w", 1, &[]));
    let mut c = client(&first).await;
    let command = format!("until [ -e {} ]; do sleep 0.05; done", gate.display());
    let (id, _) = c.submit(job(&command, 3)).await.unwrap();
    wait_until(&mut c, id, Duration::from_secs(10), |v| v.running == 1).await;

    let second = cancel_fails_to_commit_then_restart(&first, c, id).await;
    std::fs::write(&gate, "").unwrap();
    let mut c = client(&second).await;
    let (v, _) = wait_done(&mut c, id, Duration::from_secs(20)).await;
    assert_eq!(v.succeeded, 3, "{v:?}");
}
