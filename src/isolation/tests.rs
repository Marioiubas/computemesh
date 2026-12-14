use super::*;
use crate::protocol::{features, JobSpec, NodeInfo};
use crate::scheduler::Scheduler;

const REQUEST: &str = include_str!("../../tests/fixtures/broker-exec-v1/request.json");
const OK: &str = include_str!("../../tests/fixtures/broker-exec-v1/result-succeeded.json");
const REFUSED: &str = include_str!("../../tests/fixtures/broker-exec-v1/result-refused.json");
const CAPS: &str = include_str!("../../tests/fixtures/broker-exec-v1/capabilities.json");
type Case = (Box<dyn Fn(&mut JobSpec)>, &'static str);

const DIGEST: &str = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn grants() -> BrokerGrants {
    BrokerGrants {
        policy_digest: DIGEST.into(),
        network: vec!["pypi".into()],
        ..Default::default()
    }
}

fn node(name: &str, broker: Option<&str>) -> NodeInfo {
    NodeInfo {
        name: name.into(),
        os: "test".into(),
        arch: "test".into(),
        cpus: 4,
        slots: 4,
        mem_mb: 0,
        tags: vec![],
        features: vec![features::ARTIFACTS.into()],
        gpus: vec![],
        broker: broker.map(|d| BrokerInfo {
            contract: BROKER_CONTRACT.into(),
            policy_digest: d.into(),
        }),
    }
}

fn job() -> JobSpec {
    let mut j: JobSpec = serde_json::from_value(serde_json::json!({
        "name": "j", "command": "echo {i}", "start": 1, "end": 2
    }))
    .unwrap();
    j.isolation = Isolation::Broker;
    j.broker = Some(grants());
    j
}

fn task() -> TaskSpec {
    let mut s = Scheduler::new();
    s.add_worker(1, node("w", Some(DIGEST)));
    s.submit(job()).unwrap();
    s.schedule().remove(0).task
}

/// A broker job goes only to a worker whose broker serves its policy
/// digest; it waits (with a reason) rather than run natively.
#[test]
fn broker_jobs_are_placed_only_where_the_policy_is_served() {
    let mut s = Scheduler::new();
    s.add_worker(1, node("native-only", None));
    s.add_worker(
        2,
        node("other-policy", Some(&format!("sha256:{}", "1".repeat(64)))),
    );
    let (id, _) = s.submit(job()).unwrap();
    assert!(
        s.schedule().is_empty(),
        "no worker serves the job's broker policy"
    );
    let reasons = s.job_blocked_reasons(id);
    assert!(
        reasons
            .iter()
            .any(|r| r.contains("broker isolation") && r.contains(DIGEST)),
        "{reasons:?}"
    );
    s.add_worker(3, node("served", Some(DIGEST)));
    let a = s.schedule();
    assert!(
        !a.is_empty() && a.iter().all(|a| a.worker == 3),
        "only the serving worker"
    );
    assert_eq!(a[0].task.isolation, Isolation::Broker);
    assert_eq!(a[0].task.broker.as_ref().unwrap().policy_digest, DIGEST);
}

/// Native jobs still run anywhere, including on broker workers.
#[test]
fn native_jobs_run_anywhere() {
    let mut s = Scheduler::new();
    s.add_worker(1, node("b", Some(DIGEST)));
    let mut j = job();
    j.isolation = Isolation::Native;
    j.broker = None;
    s.submit(j).unwrap();
    assert_eq!(s.schedule().len(), 2);
}

/// Submissions that would weaken or misdescribe isolation are refused.
#[test]
fn inconsistent_isolation_requests_are_refused() {
    let mut s = Scheduler::new();
    let cases: Vec<Case> = vec![
        (Box::new(|j| j.broker = None), "--broker-policy"),
        (
            Box::new(|j| j.isolation = Isolation::Native),
            "--isolation broker",
        ),
        (Box::new(|j| j.cwd = Some("/srv".into())), "--cwd"),
        (Box::new(|j| j.gpus = 1), "GPUs"),
        (
            Box::new(|j| j.broker.as_mut().unwrap().policy_digest = "e3b0".into()),
            "digest",
        ),
        (
            Box::new(|j| j.broker.as_mut().unwrap().network = vec!["a b".into()]),
            "network",
        ),
        (
            Box::new(|j| j.broker.as_mut().unwrap().credentials = vec!["k".into(), "k".into()]),
            "twice",
        ),
    ];
    for (i, (change, want)) in cases.into_iter().enumerate() {
        let mut j = job();
        change(&mut j);
        let e = s.submit(j).unwrap_err();
        assert!(e.contains(want), "case {i}: {e}");
    }
}

/// A worker's claim of a broker it cannot describe properly is dropped.
#[test]
fn unusable_broker_claims_are_dropped() {
    let mut n = node("w", Some("sha256:bad"));
    assert!(n.sanitize_claims(4).unwrap().contains("broker"));
    assert!(n.broker.is_none());
    let mut wrong = node("w", Some(DIGEST));
    wrong.broker.as_mut().unwrap().contract = "broker.exec/v0".into();
    wrong.sanitize_claims(4);
    assert!(wrong.broker.is_none());
}

/// The request this worker builds has the shape of the published
/// contract fixture: the same required keys, no key the fixture lacks,
/// the lease as attempt id, the task environment carried inside.
#[test]
fn the_request_matches_the_contract_fixture() {
    let t = task();
    let ws = std::path::Path::new("/var/cmesh/workspaces/job-1/task-0/lease-1");
    let req = request(&t, &grants(), ws, "worker one");
    let fixture: serde_json::Value = serde_json::from_str(REQUEST).unwrap();
    let keys = |v: &serde_json::Value| -> std::collections::BTreeSet<String> {
        v.as_object().unwrap().keys().cloned().collect()
    };
    let (ours, theirs) = (keys(&req), keys(&fixture));
    assert!(
        ours.is_subset(&theirs),
        "keys outside the contract: {:?}",
        ours.difference(&theirs).collect::<Vec<_>>()
    );
    for k in [
        "version",
        "workspace_id",
        "workload_id",
        "attempt_id",
        "argv",
        "workspace",
        "isolation",
        "policy_digest",
        "not_after",
    ] {
        assert!(ours.contains(k), "missing {k}");
    }
    assert_eq!(req["version"], fixture["version"]);
    assert_eq!(req["attempt_id"], format!("lease-{}", t.lease));
    assert_eq!(req["workspace_id"], "cmesh:worker-one");
    assert_eq!(req["env"]["CMESH_JOB"], t.job.to_string());
    assert_eq!(req["argv"][2], t.command);
    assert!(
        req.get("limits").is_none(),
        "no timeout, no wall clock limit"
    );
}

/// Results map onto task results; the broker's verdict wins.
#[test]
fn results_map_onto_task_results() {
    let dir = tempfile::tempdir().unwrap();
    let t = task();
    for (src, ok) in [(OK, true), (REFUSED, false)] {
        let f = dir.path().join("r.json");
        std::fs::write(&f, src).unwrap();
        let mut r = TaskResult::for_task(&t, "w".into());
        r.success = !ok;
        apply_result(&mut r, &f);
        assert_eq!(r.success, ok);
        if !ok {
            let e = r.error.unwrap();
            assert!(
                e.contains("refused") && e.contains("isolation_unavailable"),
                "{e}"
            );
        }
    }
    let mut r = TaskResult::for_task(&t, "w".into());
    r.success = true;
    apply_result(&mut r, &dir.path().join("missing.json"));
    assert!(!r.success && r.error.unwrap().contains("no result"));
}

/// The probe reads `broker capabilities --json` (here a stand-in printing
/// the published fixture) and refuses a broker that cannot run sandboxes.
#[cfg(unix)]
#[test]
fn the_probe_reads_capabilities_and_fails_closed() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let fake = |name: &str, body: &str| {
        let p = dir.path().join(name);
        let json = dir.path().join(format!("{name}.json"));
        std::fs::write(&json, body).unwrap();
        std::fs::write(&p, format!("#!/bin/sh\ncat '{}'\n", json.display())).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    };
    let info = probe(&fake("ok", CAPS)).unwrap();
    assert_eq!(info.policy_digest, DIGEST);
    let none = CAPS.replace("\"isolation\": [\"broker\"]", "\"isolation\": []");
    assert!(probe(&fake("missing-layer", &none))
        .unwrap_err()
        .to_string()
        .contains("cannot run"));
    let v2 = CAPS.replace("[\"broker.exec/v1\"]", "[\"broker.exec/v2\"]");
    assert!(probe(&fake("future", &v2)).is_err());
    assert!(probe(&dir.path().join("absent")).is_err());
}
