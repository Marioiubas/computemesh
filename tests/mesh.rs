//! End-to-end tests: real coordinator, real workers, real TCP, real processes.
#![cfg(unix)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig, Credentials};
use computemesh::protocol::{
    read_msg, write_msg, JobId, JobSpec, JobView, Msg, NodeInfo, TaskStatus, TaskView,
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
