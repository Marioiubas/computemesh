//! End-to-end tests: real coordinator, real workers, real TCP, real processes.
#![cfg(unix)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{
    read_msg, write_msg, JobId, JobSpec, JobView, Msg, NodeInfo, TaskStatus, TaskView,
    PROTOCOL_VERSION,
};
use computemesh::worker::{self, WorkerConfig};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

const TOKEN: &str = "test-token";

async fn coordinator(heartbeat_timeout: Duration) -> SocketAddr {
    let mut cfg = CoordinatorConfig::new(TOKEN);
    cfg.heartbeat_timeout = heartbeat_timeout;
    let c = Coordinator::bind("127.0.0.1:0", cfg).await.unwrap();
    let addr = c.local_addr();
    tokio::spawn(c.run());
    addr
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

fn spawn_worker(addr: SocketAddr, info: NodeInfo) -> JoinHandle<anyhow::Result<()>> {
    let mut cfg = WorkerConfig::new(addr.to_string(), TOKEN, info);
    cfg.heartbeat = Duration::from_millis(100);
    tokio::spawn(worker::run(cfg))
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

async fn client(addr: SocketAddr) -> Client {
    Client::connect(&addr.to_string(), TOKEN).await.unwrap()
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
    let addr = coordinator(Duration::from_secs(5)).await;
    let _a = spawn_worker(addr, node("alpha", 2, &[]));
    let _b = spawn_worker(addr, node("beta", 2, &[]));
    let mut c = client(addr).await;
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
    let addr = coordinator(Duration::from_secs(5)).await;
    let doomed = spawn_worker(addr, node("doomed", 2, &[]));
    let _survivor = spawn_worker(addr, node("survivor", 2, &[]));
    let mut c = client(addr).await;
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
    let (workers, _) = c.status().await.unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].info.name, "survivor");
}

#[tokio::test(flavor = "multi_thread")]
async fn silent_worker_is_evicted_by_heartbeat_timeout() {
    let addr = coordinator(Duration::from_millis(400)).await;

    // A "zombie" worker: completes the handshake, accepts assignments, then
    // never answers or heartbeats (like a machine that froze).
    let mut zombie = TcpStream::connect(addr).await.unwrap();
    write_msg(
        &mut zombie,
        &Msg::HelloWorker {
            version: PROTOCOL_VERSION,
            token: TOKEN.into(),
            info: node("zombie", 8, &[]),
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        read_msg(&mut zombie).await.unwrap(),
        Some(Msg::Welcome { .. })
    ));

    let mut c = client(addr).await;
    let (id, _) = c.submit(job("echo {i}", 4)).await.unwrap();
    // The zombie (the only worker) grabs every task. Skip coordinator pings.
    loop {
        match read_msg(&mut zombie).await.unwrap() {
            Some(Msg::Heartbeat { .. }) => continue,
            Some(Msg::Assign { .. }) => break,
            other => panic!("unexpected {other:?}"),
        }
    }

    let _real = spawn_worker(addr, node("real", 2, &[]));
    let (view, tasks) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!(view.succeeded, 4);
    assert!(tasks.iter().all(|t| t.worker.as_deref() == Some("real")));
    drop(zombie);
}

#[tokio::test(flavor = "multi_thread")]
async fn retries_flaky_tasks_and_fails_broken_ones() {
    let addr = coordinator(Duration::from_secs(5)).await;
    let _w = spawn_worker(addr, node("w", 4, &[]));
    let mut c = client(addr).await;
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
    let addr = coordinator(Duration::from_secs(5)).await;
    let _cpu = spawn_worker(addr, node("laptop", 8, &[]));
    let _gpu = spawn_worker(addr, node("tower", 2, &["gpu"]));
    let mut c = client(addr).await;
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
    let addr = coordinator(Duration::from_secs(5)).await;
    let _w = spawn_worker(addr, node("w", 1, &[]));
    let mut c = client(addr).await;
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
async fn rejects_wrong_token() {
    let addr = coordinator(Duration::from_secs(5)).await;
    let err = Client::connect(&addr.to_string(), "wrong")
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("invalid token"));

    let mut cfg = WorkerConfig::new(addr.to_string(), "wrong", node("intruder", 1, &[]));
    cfg.reconnect = true;
    let r = tokio::time::timeout(Duration::from_secs(5), worker::run(cfg)).await;
    let err = r
        .expect("rejected worker must stop, not retry forever")
        .unwrap_err();
    assert!(err.to_string().contains("invalid token"));
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_reconnects_after_coordinator_restart() {
    // Reserve a port, then start/stop/start a coordinator on it.
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);

    let first = Coordinator::bind(addr, CoordinatorConfig::new(TOKEN))
        .await
        .unwrap();
    let first = tokio::spawn(first.run());
    let _w = spawn_worker(addr, node("w", 1, &[]));
    let mut c = client(addr).await;
    wait_for_workers(&mut c, 1).await;
    first.abort();
    drop(c);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let second = Coordinator::bind(addr, CoordinatorConfig::new(TOKEN))
        .await
        .unwrap();
    tokio::spawn(second.run());
    let mut c = client(addr).await;
    wait_for_workers(&mut c, 1).await;
    let (id, _) = c.submit(job("echo back", 1)).await.unwrap();
    let (v, _) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!(v.succeeded, 1);
}
