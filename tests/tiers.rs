//! Isolation tiers (proposal, ADR 0005), end to end through a real
//! coordinator and real workers, against a **stand-in** broker: a script
//! that prints a proposed fixture and pretends to run. It isolates nothing
//! and proves nothing about a sandbox; no released Sandbox offers `microvm`.
//! What it does prove is what ComputeMesh asks for, where, and what it does
//! with the answer.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::isolation::{BrokerGrants, Isolation, WorkspaceCopy};
use computemesh::protocol::{JobId, JobSpec, JobView};
use computemesh::worker::{self, WorkerConfig};

const DIGEST: &str = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/broker-exec-v1/proposed")
        .join(name)
}

/// `capabilities` prints `caps.json`; `exec` keeps the request, writes
/// `out.txt` into the workspace and reports success in the tier asked for,
/// listing `out.txt` only while `returns` exists. A file `ran` replaces the
/// tier named in the result; an empty one leaves `effective_policy` out.
fn stand_in(dir: &Path) -> PathBuf {
    let p = dir.join("broker");
    let script = r#"#!/bin/sh
D='@DIR@'
case "$1" in
capabilities) cat "$D/caps.json" ;;
exec)
  cp "$3" "$D/request.json"
  attempt=$(sed 's/.*"attempt_id":"\([^"]*\)".*/\1/' "$3")
  ws=$(sed 's/.*"workspace":"\([^"]*\)".*/\1/' "$3")
  tier=$(sed 's/.*"isolation":"\([^"]*\)".*/\1/' "$3")
  [ ! -e "$D/ran" ] || tier=$(cat "$D/ran")
  policy=
  [ -z "$tier" ] || policy=",\"effective_policy\":{\"isolation\":\"$tier\"}"
  outs='[]'
  if [ -e "$D/returns" ]; then
    echo from-the-copy > "$ws/out.txt"
    outs='[{"path":"out.txt","sha256":"0","size":14}]'
  fi
  echo "{\"version\":\"broker.exec/v1\",\"attempt_id\":\"$attempt\",\"state\":\"succeeded\",\"exit_code\":0,\"outputs\":$outs$policy}" > "$5"
  ;;
*) exit 2 ;;
esac
"#;
    std::fs::write(&p, script.replace("@DIR@", &dir.display().to_string())).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

fn job(command: &str, tier: Isolation) -> JobSpec {
    let mut j: JobSpec = serde_json::from_value(serde_json::json!({
        "name": "j", "command": command, "start": 1, "end": 1, "max_attempts": 1
    }))
    .unwrap();
    j.isolation = tier;
    j.broker = Some(BrokerGrants {
        policy_digest: DIGEST.into(),
        ..Default::default()
    });
    if tier == Isolation::Microvm {
        j.workspace_copy = Some(WorkspaceCopy::default());
    }
    j
}

async fn wait_for(c: &mut Client, id: JobId, what: &str, f: impl Fn(&JobView) -> bool) -> JobView {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let v = c.job(id).await.unwrap();
        if f(&v) {
            return v;
        }
        assert!(Instant::now() < deadline, "{what}: {v:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn error_of(c: &mut Client, id: JobId) -> String {
    let (_, tasks, _) = c.job_tasks(id, false, true, None).await.unwrap();
    tasks[0]
        .last
        .as_ref()
        .and_then(|r| r.error.clone())
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_microvm_job_runs_as_microvm_or_not_at_all() {
    // Not under a repository, which the worker refuses.
    let tmp = tempfile::Builder::new()
        .prefix("cmt.")
        .tempdir_in("/tmp")
        .unwrap();
    let c = Coordinator::bind(
        "127.0.0.1:0",
        CoordinatorConfig::new(tmp.path().join("coord")),
    )
    .await
    .unwrap();
    let (addr, fp, creds) = (
        c.local_addr().to_string(),
        c.fingerprint().to_string(),
        c.credentials().clone(),
    );
    tokio::spawn(c.run());
    let start = |name: &str, broker: Option<PathBuf>| {
        let info = worker::detect_node_info(Some(name.into()), Some(2), vec![]);
        let mut cfg = WorkerConfig::new(addr.clone(), fp.clone(), creds.worker_token.clone(), info);
        cfg.state_dir = Some(tmp.path().join(name));
        cfg.broker = broker;
        tokio::spawn(worker::run(cfg))
    };
    let mut client = Client::connect(&addr, &fp, &creds.admin_token)
        .await
        .unwrap();

    // 1. A native worker and a host without KVM: the job waits and says why.
    let nokvm = tmp.path().join("nokvm-broker");
    std::fs::create_dir(&nokvm).unwrap();
    std::fs::copy(fixture("capabilities-no-kvm.json"), nokvm.join("caps.json")).unwrap();
    start("native", None);
    start("nokvm", Some(stand_in(&nokvm)));
    let native_marker = tmp.path().join("ran-natively");
    let mut j = job(
        &format!("touch {}", native_marker.display()),
        Isolation::Microvm,
    );
    j.collect = vec!["out.txt".into()];
    let (id, _) = client.submit(j.clone()).await.unwrap();
    let v = wait_for(&mut client, id, "both causes", |v| {
        let r = v.blocked_reasons.join(" ");
        r.contains("KVM absent on 1 worker") && r.contains("no isolation tiers reported")
    })
    .await;
    assert_eq!((v.running, v.pending), (0, 1), "{v:?}");

    // 2. A host whose broker offers only microvm joins: it runs there, asked
    //    for by name, on a declared copy, and its output comes back.
    let vm = tmp.path().join("vm-broker");
    std::fs::create_dir(&vm).unwrap();
    std::fs::copy(
        fixture("capabilities-microvm-only.json"),
        vm.join("caps.json"),
    )
    .unwrap();
    std::fs::write(vm.join("returns"), "").unwrap();
    start("vm", Some(stand_in(&vm)));
    let v = wait_for(&mut client, id, "microvm job", |v| v.finished).await;
    assert_eq!(v.succeeded, 1, "{}", error_of(&mut client, id).await);
    let (_, tasks, _) = client.job_tasks(id, false, true, None).await.unwrap();
    assert_eq!(tasks[0].worker.as_deref(), Some("vm"));
    assert!(tasks[0].last.as_ref().unwrap().outputs.is_some());
    let req: serde_json::Value =
        serde_json::from_slice(&std::fs::read(vm.join("request.json")).unwrap()).unwrap();
    assert_eq!(req["isolation"], "microvm");
    assert_eq!(req["workspace_copy"], serde_json::json!({}));
    assert_eq!(req["outputs"], serde_json::json!([{ "path": "out.txt" }]));
    assert_eq!(req["fence"], tasks[0].last.as_ref().unwrap().lease);

    // 3. A broker job never goes to the microvm-only host.
    let (id, _) = client.submit(job("true", Isolation::Broker)).await.unwrap();
    wait_for(&mut client, id, "broker job", |v| v.finished).await;
    let (_, tasks, _) = client.job_tasks(id, false, true, None).await.unwrap();
    assert_eq!(tasks[0].worker.as_deref(), Some("nokvm"));

    // 4. A success that names another tier, or none, is a failure, and
    //    nothing it returned is published.
    for (named, want) in [
        ("broker", "in the \"broker\" tier, not in \"microvm\""),
        ("", "does not say which tier"),
    ] {
        std::fs::write(vm.join("ran"), named).unwrap();
        let (id, _) = client.submit(j.clone()).await.unwrap();
        let v = wait_for(&mut client, id, "wrong tier", |v| v.finished).await;
        assert_eq!((v.succeeded, v.failed), (0, 1), "{named:?}: {v:?}");
        let e = error_of(&mut client, id).await;
        assert!(e.contains(want), "{e}");
        let (_, tasks, _) = client.job_tasks(id, false, true, None).await.unwrap();
        assert!(tasks[0].last.as_ref().unwrap().outputs.is_none());
    }
    std::fs::remove_file(vm.join("ran")).unwrap();

    // 5. Success without the declared output is a failure.
    std::fs::remove_file(vm.join("returns")).unwrap();
    let (id, _) = client.submit(j.clone()).await.unwrap();
    let v = wait_for(&mut client, id, "lost output", |v| v.finished).await;
    assert_eq!(v.failed, 1, "{v:?}");
    let e = error_of(&mut client, id).await;
    assert!(e.contains("returned no out.txt"), "{e}");

    // 6. The host loses microvm after it registered: the task fails before
    //    any request is made, and nothing runs in another tier.
    std::fs::remove_file(vm.join("request.json")).unwrap();
    std::fs::copy(fixture("capabilities-no-kvm.json"), vm.join("caps.json")).unwrap();
    let (id, _) = client.submit(j).await.unwrap();
    let v = wait_for(&mut client, id, "lost tier", |v| v.finished).await;
    assert_eq!(v.failed, 1, "{v:?}");
    let e = error_of(&mut client, id).await;
    assert!(e.contains("does not run microvm now"), "{e}");
    assert!(!vm.join("request.json").exists(), "a request was made");
    assert!(!native_marker.exists(), "a microvm task ran natively");
}
