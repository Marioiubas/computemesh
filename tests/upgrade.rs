//! Upgrade from a real 1.2.1 coordinator database (tests/fixtures/state-1.2.1,
//! written by the released binary with its older bundled SQLite): the
//! current version migrates it, keeps its jobs, resumes the pending one and
//! goes on numbering jobs after the old ones.

use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{JobId, JobSpec, JobView, NodeInfo};
use computemesh::worker::{self, WorkerConfig};

async fn wait_done(c: &mut Client, id: JobId) -> JobView {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let v = c.job(id).await.unwrap();
        if v.finished && v.durable {
            return v;
        }
        assert!(Instant::now() < deadline, "job {id} never finished: {v:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_1_2_1_database_is_migrated_kept_and_resumed() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/state-1.2.1/state.db"
    );
    std::fs::copy(fixture, tmp.path().join("state.db")).unwrap();
    let before: u32 = rusqlite::Connection::open(tmp.path().join("state.db"))
        .unwrap()
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(before, 3, "the fixture is a schema 3 (1.2.x) database");

    let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(tmp.path()))
        .await
        .unwrap();
    let (addr, fp, creds) = (
        c.local_addr().to_string(),
        c.fingerprint().to_string(),
        c.credentials().clone(),
    );
    tokio::spawn(c.run());
    let mut client = Client::connect(&addr, &fp, &creds.admin_token)
        .await
        .unwrap();

    let after: u32 = rusqlite::Connection::open(tmp.path().join("state.db"))
        .unwrap()
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(after, 5, "migrated to the current schema");

    // Persisted: the finished job and its results.
    let done = client.job(1).await.unwrap();
    assert_eq!(done.name, "done-in-1.2.1");
    assert!(done.finished && done.durable, "{done:?}");
    assert_eq!((done.total, done.succeeded), (3, 3));
    let (_, tasks, _) = client.job_tasks(1, false, true, None).await.unwrap();
    assert!(
        tasks.iter().any(|t| t
            .last
            .as_ref()
            .is_some_and(|r| r.stdout_tail.contains("from-1.2.1-"))),
        "stored output survived: {tasks:?}"
    );

    // Recovered: the pending job runs once a worker joins.
    let pending = client.job(2).await.unwrap();
    assert_eq!(pending.name, "pending-from-1.2.1");
    assert!(!pending.finished && pending.pending == 2, "{pending:?}");
    let info = NodeInfo {
        name: "upgraded".into(),
        os: "test".into(),
        arch: "test".into(),
        cpus: 2,
        slots: 2,
        mem_mb: 0,
        tags: vec![],
        features: vec![],
        gpus: vec![],
        cpu_model: None,
        broker: None,
        tiers: None,
    };
    let mut cfg = WorkerConfig::new(&addr, &fp, &creds.worker_token, info);
    cfg.heartbeat = Duration::from_millis(100);
    tokio::spawn(worker::run(cfg));
    let v = wait_done(&mut client, 2).await;
    assert_eq!(v.succeeded, 2, "{v:?}");

    // New jobs are numbered after the old ones.
    let j: JobSpec = serde_json::from_value(serde_json::json!({
        "name": "new-in-1.3", "command": "echo new", "start": 1, "end": 1
    }))
    .unwrap();
    let (id, _) = client.submit(j).await.unwrap();
    assert_eq!(id, 3);
    assert_eq!(wait_done(&mut client, id).await.succeeded, 1);
}
