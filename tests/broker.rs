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
    node_named("sandboxed")
}

fn node_named(name: &str) -> NodeInfo {
    NodeInfo {
        name: name.into(),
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

/// Processes whose command line contains `marker` (the sandboxed command,
/// its shell and the `broker exec` client all carry it).
fn procs(marker: &str) -> usize {
    let out = std::process::Command::new("pgrep")
        .args(["-f", marker])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).lines().count()
}

async fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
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

fn capabilities(bin: &Path) -> serde_json::Value {
    let out = std::process::Command::new(bin)
        .args(["capabilities", "--json"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    serde_json::from_slice(&out.stdout).unwrap()
}

fn capabilities_digest(bin: &Path) -> String {
    capabilities(bin)["policy_digest"]
        .as_str()
        .unwrap()
        .to_string()
}

fn advertises(bin: &Path, feature: &str) -> bool {
    capabilities(bin)["features"]
        .as_array()
        .is_some_and(|a| a.iter().any(|f| f.as_str() == Some(feature)))
}

/// One test (the broker's home is process-wide):
/// 0. with only a native worker, a broker job waits (never runs natively),
///    and runs on the broker worker once one joins;
/// 1. outputs are collected from the sandboxed workspace;
/// 2. it cannot write outside it;
/// 3. its environment arrives through the request;
/// 4. a job authorised against another policy is never placed;
/// 5. the timeout ends it, leaving no process behind;
/// 6. cancelling ends it and its whole process tree (a detached grandchild
///    included), and outputs it wrote before the cancel are never
///    published (the lease is over);
/// 7. a broker that breaks after its worker registered makes broker tasks
///    fail; they never run natively;
/// 8. (proposal, Sandbox ADR-071) with a broker that advertises
///    `leases/v1`, a task that runs longer than one lease keeps running:
///    the worker renews its lease while it hears from the coordinator.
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
    let mut client = Client::connect(&addr, &fp, &creds.admin_token)
        .await
        .unwrap();

    // 0. Isolation unavailable: only a native worker is connected. The
    //    broker job waits, with a reason, instead of running natively.
    let ntmp = tempfile::Builder::new()
        .prefix("cmn.")
        .tempdir_in("/tmp")
        .unwrap();
    let mut ncfg = WorkerConfig::new(&addr, &fp, &creds.worker_token, node_named("native-only"));
    ncfg.heartbeat = Duration::from_millis(100);
    ncfg.state_dir = Some(ntmp.path().to_path_buf());
    tokio::spawn(worker::run(ncfg));
    let mut waiting = None;
    for _ in 0..50 {
        let (workers, _, _) = client.status().await.unwrap();
        if !workers.is_empty() {
            let (id, _) = client.submit(job("true", &digest)).await.unwrap();
            waiting = Some(id);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let waiting = waiting.expect("the native worker never joined");
    tokio::time::sleep(Duration::from_millis(700)).await;
    let v = client.job(waiting).await.unwrap();
    assert!(!v.finished && v.running == 0, "ran without a broker: {v:?}");
    assert!(
        v.blocked_reasons
            .iter()
            .any(|r| r.contains("broker isolation")),
        "{v:?}"
    );

    let wtmp = tempfile::Builder::new()
        .prefix("cmw.")
        .tempdir_in("/tmp")
        .unwrap();
    let mut cfg = WorkerConfig::new(&addr, &fp, &creds.worker_token, node());
    cfg.heartbeat = Duration::from_millis(100);
    cfg.state_dir = Some(wtmp.path().to_path_buf());
    cfg.broker = Some(bin.clone());
    tokio::spawn(worker::run(cfg));
    let v = wait_done(&mut client, waiting).await;
    assert_eq!(v.succeeded, 1, "{}", last_error(&mut client, waiting).await);
    let (_, tasks, _) = client.job_tasks(waiting, false, false, None).await.unwrap();
    assert_eq!(tasks[0].worker.as_deref(), Some("sandboxed"));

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

    // 5. The timeout ends the sandboxed task, and nothing is left running.
    let marker = format!("sleep 66{}", std::process::id() % 1000 + 1000);
    let mut j = job(&marker, &digest);
    j.timeout_secs = Some(2);
    let t = Instant::now();
    let (id, _) = client.submit(j).await.unwrap();
    let v = wait_done(&mut client, id).await;
    assert_eq!(v.failed, 1);
    assert!(t.elapsed() < Duration::from_secs(30), "{:?}", t.elapsed());
    wait_until("no process outlives the timeout", || procs(&marker) == 0).await;

    // 6. Cancelling a running broker task ends it, leaves no process, and
    //    the outputs it wrote are never published.
    let marker = format!("sleep 77{}", std::process::id() % 1000 + 1000);
    // A tree: a detached grandchild (its parent subshell exits at once), a
    // background child and a foreground one.
    let mut j = job(
        &format!(
            "mkdir -p out && echo stale > out/r.txt && ({marker} &) ; {marker} & {marker}; wait"
        ),
        &digest,
    );
    j.collect = vec!["out/*".into()];
    j.timeout_secs = None;
    let (id, _) = client.submit(j).await.unwrap();
    // The three sleeps (plus the shell and broker client naming them).
    wait_until("the task tree is running in the sandbox", || {
        procs(&marker) >= 3
    })
    .await;
    client.cancel(id).await.unwrap();
    let v = wait_done(&mut client, id).await;
    assert_eq!(v.cancelled, 1, "{v:?}");
    wait_until("no process outlives the cancel", || procs(&marker) == 0).await;
    let (_, tasks, _) = client.job_tasks(id, false, false, None).await.unwrap();
    assert!(
        tasks[0]
            .last
            .as_ref()
            .and_then(|r| r.outputs.as_ref())
            .is_none(),
        "a cancelled lease published outputs: {:?}",
        tasks[0].last
    );

    // 8. A leased attempt outlives its first lease (8 s) because the worker
    //    renews it on each coordinator ping. Without renewals the broker
    //    would end it with `lease_expired`. Only with a broker that
    //    advertises leases; an older one gets no lease and is not tested
    //    (`says_when_step_8_is_not_exercised` prints that).
    if advertises(&bin, "leases/v1") {
        let marker = format!("sleep 13.{}", std::process::id() % 1000 + 1000);
        let (id, _) = client
            .submit(job(&format!("{marker} && echo done"), &digest))
            .await
            .unwrap();
        let v = wait_done(&mut client, id).await;
        assert_eq!(v.succeeded, 1, "{}", last_error(&mut client, id).await);
    }

    // 7. Isolation becomes unavailable after registration: a worker whose
    //    broker worked when it joined (it advertised the policy) loses it.
    //    Its broker tasks fail; none runs natively (a native run could
    //    create the marker outside any workspace).
    let fragile_dir = tempfile::Builder::new()
        .prefix("cmf.")
        .tempdir_in("/tmp")
        .unwrap();
    let real_dir = bin.parent().unwrap();
    for f in ["broker", "brokerd", "broker-sandbox-shim"] {
        std::os::unix::fs::symlink(real_dir.join(f), fragile_dir.path().join(f)).unwrap();
    }
    let fragile_bin = fragile_dir.path().join("broker");
    let ftmp = tempfile::Builder::new()
        .prefix("cmf.")
        .tempdir_in("/tmp")
        .unwrap();
    let mut fnode = node_named("fragile");
    fnode.tags = vec!["fragile".into()];
    let mut fcfg = WorkerConfig::new(&addr, &fp, &creds.worker_token, fnode);
    fcfg.heartbeat = Duration::from_millis(100);
    fcfg.state_dir = Some(ftmp.path().to_path_buf());
    fcfg.broker = Some(fragile_bin.clone());
    tokio::spawn(worker::run(fcfg));
    let mut joined = false;
    for _ in 0..100 {
        let (workers, _, _) = client.status().await.unwrap();
        if workers
            .iter()
            .any(|w| w.info.name == "fragile" && w.info.broker.is_some())
        {
            joined = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(joined, "the fragile worker never advertised its broker");
    // Now the broker breaks: the binary is replaced by one that fails.
    std::fs::remove_file(&fragile_bin).unwrap();
    std::fs::write(&fragile_bin, "#!/bin/sh\necho broken >&2\nexit 70\n").unwrap();
    std::fs::set_permissions(
        &fragile_bin,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let native_marker = format!("/tmp/cmesh-native-fallback-{}", std::process::id());
    let mut j = job(&format!("touch {native_marker}"), &digest);
    j.require_tags = vec!["fragile".into()];
    let (id, _) = client.submit(j).await.unwrap();
    let v = wait_done(&mut client, id).await;
    assert_eq!(v.failed, 1, "{v:?}");
    let (_, tasks, _) = client.job_tasks(id, false, false, None).await.unwrap();
    assert_eq!(tasks[0].worker.as_deref(), Some("fragile"));
    assert!(
        !Path::new(&native_marker).exists(),
        "a broker task ran natively after its broker broke"
    );
}

/// Says so when the broker is too old for step 8 above. A test of its own:
/// what a test prints lands in the middle of its "test ... ok" line, which
/// scripts/broker-acceptance.sh requires whole for the tests it names.
#[test]
fn says_when_step_8_is_not_exercised() {
    if broker_bin().is_some_and(|b| !advertises(&b, "leases/v1")) {
        eprintln!("NOTE: this broker does not advertise leases/v1; step 8 not exercised");
    }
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
