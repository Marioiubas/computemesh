//! End-to-end tests of the 1.3 broker backend against a real Sandbox
//! `broker` (github.com/Marioiubas/sandbox): real coordinator, real worker,
//! real sandboxed processes. Set `CMESH_TEST_BROKER` to a built `broker`
//! binary (its `brokerd` and shim beside it) to run them; without it they
//! are skipped, unless `CMESH_REQUIRE_BROKER=1`, which makes a missing
//! broker a failure (acceptance runs set it: a skipped required test must
//! never count as a pass). `scripts/broker-acceptance.sh` does both.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::isolation::{BrokerGrants, Isolation};
use computemesh::protocol::{JobId, JobSpec, JobView, NodeInfo};
use computemesh::worker::{self, WorkerConfig};

/// The broker under test. Unset: the test is skipped, loudly (it proves
/// nothing then). Set to something that is not a file: the test fails, so a
/// CI job meant to exercise the broker cannot pass without one.
fn broker_bin() -> Option<PathBuf> {
    let Some(b) = std::env::var_os("CMESH_TEST_BROKER") else {
        assert!(
            !broker_required(),
            "CMESH_REQUIRE_BROKER is set but CMESH_TEST_BROKER is not: \
             a required broker test cannot be skipped"
        );
        eprintln!("SKIPPED: CMESH_TEST_BROKER is not set; no real broker was exercised");
        return None;
    };
    let b = PathBuf::from(b);
    assert!(
        b.is_file(),
        "CMESH_TEST_BROKER={} is not a file",
        b.display()
    );
    Some(b)
}

fn broker_required() -> bool {
    std::env::var("CMESH_REQUIRE_BROKER").is_ok_and(|v| !v.is_empty() && v != "0")
}

fn node() -> NodeInfo {
    NodeInfo {
        name: "sandboxed".into(),
        os: "test".into(),
        arch: "test".into(),
        cpus: 2,
        slots: 2,
        mem_mb: 4096,
        tags: vec![],
        features: vec![],
        gpus: vec![],
        cpu_model: None,
        broker: None,
    }
}

fn job(command: &str, digest: &str) -> JobSpec {
    let mut j: JobSpec = serde_json::from_value(serde_json::json!({
        "name": "brokered", "command": command, "start": 1, "end": 1, "max_attempts": 1,
        "timeout_secs": 60
    }))
    .unwrap();
    j.isolation = Isolation::Broker;
    j.broker = Some(BrokerGrants {
        policy_digest: digest.into(),
        ..Default::default()
    });
    j
}

async fn wait_done(c: &mut Client, id: JobId) -> JobView {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let v = c.job(id).await.unwrap();
        if v.finished {
            return v;
        }
        assert!(Instant::now() < deadline, "job never finished: {v:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn last_error(c: &mut Client, id: JobId) -> String {
    let (_, tasks, _) = c.job_tasks(id, false, false, None).await.unwrap();
    tasks[0]
        .last
        .as_ref()
        .and_then(|r| r.error.clone())
        .unwrap_or_default()
}

fn capabilities_digest(bin: &Path) -> String {
    let out = std::process::Command::new(bin)
        .args(["capabilities", "--json"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    v["policy_digest"].as_str().unwrap().to_string()
}

/// One test (the broker's home is process-wide): a broker job runs in its
/// workspace and its outputs are collected; it cannot write outside it;
/// its environment arrives through the request; a stale policy digest is
/// never placed; the timeout ends it.
#[tokio::test(flavor = "multi_thread")]
async fn broker_jobs_run_sandboxed_end_to_end() {
    let Some(bin) = broker_bin() else {
        return;
    };
    // The broker's state, short and outside the per-user temp dir.
    let home = tempfile::Builder::new()
        .prefix("cmb.")
        .tempdir_in("/tmp")
        .unwrap();
    std::fs::create_dir_all(home.path().join("config")).unwrap();
    std::fs::write(home.path().join("config/broker.toml"), "version = 1\n").unwrap();
    std::env::set_var("BROKER_HOME", home.path());
    std::env::set_var("BROKER_DAEMON_IDLE_SECS", "5");
    let digest = capabilities_digest(&bin);

    let ctmp = tempfile::tempdir().unwrap();
    let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(ctmp.path()))
        .await
        .unwrap();
    let (addr, fp, creds) = (
        c.local_addr().to_string(),
        c.fingerprint().to_string(),
        c.credentials().clone(),
    );
    tokio::spawn(c.run());
    let wtmp = tempfile::Builder::new()
        .prefix("cmw.")
        .tempdir_in("/tmp")
        .unwrap();
    let mut cfg = WorkerConfig::new(&addr, &fp, &creds.worker_token, node());
    cfg.heartbeat = Duration::from_millis(100);
    cfg.state_dir = Some(wtmp.path().to_path_buf());
    cfg.broker = Some(bin.clone());
    tokio::spawn(worker::run(cfg));
    let mut client = Client::connect(&addr, &fp, &creds.admin_token)
        .await
        .unwrap();

    // 1. Outputs are collected from the sandboxed workspace.
    let mut j = job("mkdir out && echo sandboxed > out/x", &digest);
    j.collect = vec!["out/*".into()];
    let (id, _) = client.submit(j).await.unwrap();
    let v = wait_done(&mut client, id).await;
    assert_eq!(v.succeeded, 1, "{}", last_error(&mut client, id).await);

    // 2. Writes outside the workspace are denied (the task still exits 0).
    let escape = format!("/tmp/cmesh-broker-escape-{}", std::process::id());
    let (id, _) = client
        .submit(job(&format!("touch {escape} 2>/dev/null; exit 0"), &digest))
        .await
        .unwrap();
    assert_eq!(wait_done(&mut client, id).await.succeeded, 1);
    assert!(
        !Path::new(&escape).exists(),
        "a broker task wrote outside its workspace"
    );

    // 3. The job's environment reaches the sandbox; the worker's own does not.
    let mut j = job(
        "test \"$GREETING\" = hello && test -z \"$CMESH_WORKER_TOKEN\"",
        &digest,
    );
    j.env = vec![("GREETING".into(), "hello".into())];
    let (id, _) = client.submit(j).await.unwrap();
    let v = wait_done(&mut client, id).await;
    assert_eq!(v.succeeded, 1, "{}", last_error(&mut client, id).await);

    // 4. A job authorised against another policy is never placed.
    let (id, _) = client
        .submit(job("true", &format!("sha256:{}", "0".repeat(64))))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let v = client.job(id).await.unwrap();
    assert!(!v.finished && v.running == 0, "{v:?}");
    assert!(
        v.blocked_reasons
            .iter()
            .any(|r| r.contains("broker isolation")),
        "{v:?}"
    );
    client.cancel(id).await.unwrap();

    // 5. The timeout ends the sandboxed task.
    let mut j = job("sleep 60", &digest);
    j.timeout_secs = Some(2);
    let t = Instant::now();
    let (id, _) = client.submit(j).await.unwrap();
    let v = wait_done(&mut client, id).await;
    assert_eq!(v.failed, 1);
    assert!(t.elapsed() < Duration::from_secs(30), "{:?}", t.elapsed());
}

/// A worker told to use a broker that is not there does not start: it never
/// falls back to running broker jobs (or any job) without the isolation the
/// operator asked for. Needs no real broker.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_whose_broker_is_missing_refuses_to_start() {
    let wtmp = tempfile::Builder::new()
        .prefix("cmw.")
        .tempdir_in("/tmp")
        .unwrap();
    let missing = wtmp.path().join("no-such-broker");
    // Nothing listens here: the worker must fail on the probe, before it
    // ever connects.
    let mut cfg = WorkerConfig::new("127.0.0.1:9", "0".repeat(64), "t".repeat(32), node());
    cfg.state_dir = Some(wtmp.path().join("state"));
    cfg.broker = Some(missing.clone());
    let r = tokio::time::timeout(Duration::from_secs(20), worker::run(cfg))
        .await
        .expect("the worker must refuse to start, not keep retrying");
    let e = format!(
        "{:#}",
        r.expect_err("a worker with a missing broker started")
    );
    assert!(e.contains("no-such-broker"), "{e}");
}
