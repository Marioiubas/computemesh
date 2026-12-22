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
        cpu_model: None,
        broker: broker.map(|d| BrokerInfo {
            contract: BROKER_CONTRACT.into(),
            policy_digest: d.into(),
            features: BrokerFeatures::default(),
        }),
        tiers: None,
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
        (
            Box::new(|j| {
                j.service = Some(crate::protocol::ServiceSpec {
                    port: false,
                    health: None,
                    max_backoff_secs: 300,
                })
            }),
            "services cannot run under --isolation broker",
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
    let req = request(
        &t,
        &grants(),
        ws,
        "worker one",
        now(),
        Fencing::default(),
        &[],
    );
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

/// Proposal (Sandbox ADR-068/071): `fence` and `lease_expires_at` are
/// added only when decided by [`lease::fencing`], i.e. only when the broker
/// advertised them; an unfenced request is exactly the 1.3 shape.
#[test]
fn fence_and_lease_are_added_only_when_decided() {
    let t = task();
    let ws = std::path::Path::new("/var/cmesh/workspaces/job-1/task-0/lease-1");
    let now = 1_800_000_000;
    let plain = request(&t, &grants(), ws, "w", now, Fencing::default(), &[]);
    assert!(plain.get("fence").is_none() && plain.get("lease_expires_at").is_none());
    let both = BrokerFeatures {
        fencing: true,
        leases: true,
    };
    let (f, _) = lease::fencing(t.lease, both, now, not_after(&t, now), Some(8)).unwrap();
    let fenced = request(&t, &grants(), ws, "w", now, f, &[]);
    assert_eq!(fenced["fence"], t.lease);
    assert_eq!(fenced["lease_expires_at"], now + 8);
    assert_eq!(fenced["not_after"], now + UNTIMED_WINDOW_SECS as i64 + 300);
    let mut extra: Vec<_> = fenced
        .as_object()
        .unwrap()
        .keys()
        .filter(|k| plain.get(k.as_str()).is_none())
        .cloned()
        .collect();
    extra.sort();
    assert_eq!(extra, ["fence", "lease_expires_at"]);
}

/// The published success, which predates `effective_policy/v1`, with the tier
/// a current broker names in it.
fn ran(tier: &str) -> String {
    let mut v: serde_json::Value = serde_json::from_str(OK).unwrap();
    v["effective_policy"] = serde_json::json!({ "isolation": tier });
    v.to_string()
}

/// A success counts only if the result names the tier the task asked for:
/// every tier asked against every tier named, and no name at all.
#[test]
fn a_success_must_name_the_tier_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("r.json");
    let mut t = task();
    t.lease = 42;
    let apply = |tier: Isolation, body: &str| {
        std::fs::write(&f, body).unwrap();
        let mut r = TaskResult::for_task(&t, "w".into());
        r.success = true;
        apply_result(&mut r, tier, &f);
        // It ran, whatever the verdict: the attempt counts.
        assert_eq!(r.started, None);
        (r.success, r.error.unwrap_or_default())
    };
    let tiers = [Isolation::Broker, Isolation::Container, Isolation::Microvm];
    for asked in tiers {
        for named in ["native", "broker", "container", "microvm", "Microvm", ""] {
            let (ok, e) = apply(asked, &ran(named));
            assert_eq!(ok, named == asked.as_str(), "{asked:?}/{named}: {e}");
            assert!(ok || e.contains("as asked"), "{e}");
        }
        for missing in [
            OK.to_string(),
            OK.replace("\"signal\": null", "\"effective_policy\": null"),
            OK.replace("\"signal\": null", "\"effective_policy\": {}"),
            OK.replace("\"signal\": null", "\"effective_policy\": \"microvm\""),
            ran("x").replace("\"x\"", "7"),
            // Only the bound identity counts, not a stray field.
            OK.replace(
                "\"signal\": null",
                &format!("\"isolation\": \"{}\"", asked.as_str()),
            ),
        ] {
            let (ok, e) = apply(asked, &missing);
            assert!(!ok, "{asked:?} accepted {missing}");
            assert!(e.contains("does not say which tier"), "{e}");
        }
    }
}

/// Results map onto task results; the broker's verdict wins.
#[test]
fn results_map_onto_task_results() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = task();
    t.lease = 42; // the fixtures' attempt_id

    for (src, ok) in [(ran("broker"), true), (REFUSED.into(), false)] {
        let f = dir.path().join("r.json");
        std::fs::write(&f, src).unwrap();
        let mut r = TaskResult::for_task(&t, "w".into());
        r.success = !ok;
        apply_result(&mut r, Isolation::Broker, &f);
        assert_eq!(r.success, ok);
        // `refused` means nothing ran (CM13-06); a run keeps what it had.
        assert_eq!(r.started, if ok { None } else { Some(false) });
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
    apply_result(&mut r, Isolation::Broker, &dir.path().join("missing.json"));
    assert!(!r.success && r.error.unwrap().contains("no result"));
    // A result of another attempt (a stale file) or contract never counts.
    let f = dir.path().join("other.json");
    for other in [
        OK.replace("lease-42", "lease-41"),
        OK.replace("broker.exec/v1", "broker.exec/v2"),
    ] {
        std::fs::write(&f, other).unwrap();
        let mut r = TaskResult::for_task(&t, "w".into());
        apply_result(&mut r, Isolation::Broker, &f);
        assert!(
            !r.success && r.error.unwrap().contains("does not match this attempt"),
            "a mismatched result was accepted"
        );
    }
    // Proposal (ADR-071): a lapsed lease and a superseded attempt are not
    // successes, and say why.
    for (state, reason, want) in [
        ("expired", "lease_expired", "did not renew"),
        ("cancelled", "superseded", "newer attempt"),
        ("refused", "superseded", "newer attempt"),
    ] {
        std::fs::write(
            &f,
            OK.replace(
                "\"state\": \"succeeded\"",
                &format!("\"state\": \"{state}\""),
            )
            .replace(
                "\"failure\": null",
                &format!("\"failure\": {{\"reason\": \"{reason}\", \"message\": \"m\"}}"),
            ),
        )
        .unwrap();
        let mut r = TaskResult::for_task(&t, "w".into());
        r.success = true;
        apply_result(&mut r, Isolation::Broker, &f);
        let e = r.error.unwrap();
        assert!(!r.success, "{state}/{reason} counted as success");
        assert!(e.contains(reason) && e.contains(want), "{e}");
        assert!(!e.contains("24 hours"), "{e}");
        assert_eq!(r.started == Some(false), state == "refused");
    }
    // A workload killed by a signal says so.
    std::fs::write(
        &f,
        OK.replace("\"state\": \"succeeded\"", "\"state\": \"failed\"")
            .replace("\"signal\": null", "\"signal\": 9")
            .replace("\"exit_code\": 0", "\"exit_code\": null"),
    )
    .unwrap();
    let mut r = TaskResult::for_task(&t, "w".into());
    r.started = Some(true);
    apply_result(&mut r, Isolation::Broker, &f);
    assert_eq!(r.started, Some(true), "a failed run still ran");
    assert!(!r.success && r.error.unwrap().contains("signal 9"));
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
    let probe = |p: &std::path::Path| super::probe(p).map(|p| p.broker.expect("runs broker"));
    let info = probe(&fake("ok", CAPS)).unwrap();
    assert_eq!(info.policy_digest, DIGEST);
    // The published fixture advertises no features: nothing new is sent.
    assert_eq!(info.features, BrokerFeatures::default());
    let with = |features: &str| {
        CAPS.replace(
            "\"policy_digest\"",
            &format!("\"features\": [{features}],\n  \"policy_digest\""),
        )
    };
    let both = probe(&fake(
        "both",
        &with("\"console/v1\", \"fencing/v1\", \"leases/v1\""),
    ))
    .unwrap();
    assert_eq!(
        both.features,
        BrokerFeatures {
            fencing: true,
            leases: true
        }
    );
    let fence_only = probe(&fake("fence", &with("\"fencing/v1\""))).unwrap();
    assert!(fence_only.features.fencing && !fence_only.features.leases);
    let lease_only = probe(&fake("lease", &with("\"leases/v1\""))).unwrap();
    assert_eq!(
        lease_only.features,
        BrokerFeatures::default(),
        "a lease needs a fence"
    );
    // Features are local to the worker: never on the wire.
    let wire = serde_json::to_value(&both).unwrap();
    assert!(wire.get("features").is_none(), "{wire}");
    let none = CAPS.replace("\"isolation\": [\"broker\"]", "\"isolation\": []");
    assert!(probe(&fake("missing-layer", &none))
        .unwrap_err()
        .to_string()
        .contains("cannot run"));
    let v2 = CAPS.replace("[\"broker.exec/v1\"]", "[\"broker.exec/v2\"]");
    assert!(probe(&fake("future", &v2)).is_err());
    assert!(probe(&dir.path().join("absent")).is_err());
}

/// 1.3 review I3: what Sandbox's broker would refuse on every attempt is
/// refused at submit.
#[test]
fn requests_the_broker_would_refuse_are_refused_at_submit() {
    let env = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    assert!(check_request_bounds("echo hi", &env(&[("MODEL", "x")])).is_ok());
    assert!(check_request_bounds(&"x".repeat(4096), &[]).is_ok());
    assert!(check_request_bounds(&"x".repeat(4097), &[]).is_err());
    assert!(check_request_bounds("a\0b", &[]).is_err());
    let many: Vec<_> = (0..124).map(|i| (format!("V{i}"), "1".into())).collect();
    assert!(check_request_bounds("true", &many).is_ok());
    let too_many: Vec<_> = (0..125).map(|i| (format!("V{i}"), "1".into())).collect();
    assert!(check_request_bounds("true", &too_many).is_err());
    for bad in ["A-B", "", "A.B", "\u{e9}"] {
        assert!(
            check_request_bounds("true", &env(&[(bad, "1")])).is_err(),
            "{bad:?} accepted"
        );
    }
    assert!(check_request_bounds("true", &env(&[(&"A".repeat(129), "1")])).is_err());
    assert!(check_request_bounds("true", &env(&[("A", &"x".repeat(4097))])).is_err());
    // Sandbox's crude secret rule, MONKEY included.
    for secretish in ["API_KEY", "GH_TOKEN", "MONKEY", "authority", "SESSION_ID"] {
        let e = check_request_bounds("true", &env(&[(secretish, "1")])).unwrap_err();
        assert!(e.contains("--broker-credential"), "{e}");
    }
}

/// 1.3 review I2: a worker does not offer broker isolation from a place
/// where Sandbox would refuse every workspace.
#[cfg(unix)]
#[test]
fn workspace_roots_the_broker_would_refuse_are_caught_at_start() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    // tempdir() is outside any repository on CI and dev machines.
    let ok = dir.path().join("ok");
    std::fs::create_dir(&ok).unwrap();
    std::fs::set_permissions(&ok, std::fs::Permissions::from_mode(0o700)).unwrap();
    check_workspace_root(&ok).unwrap();

    let open = dir.path().join("open");
    std::fs::create_dir(&open).unwrap();
    std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o775)).unwrap();
    let e = check_workspace_root(&open).unwrap_err().to_string();
    assert!(e.contains("not be writable by group"), "{e}");

    let repo = dir.path().join("repo");
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    let inside = repo.join("state/workspaces");
    std::fs::create_dir_all(&inside).unwrap();
    std::fs::set_permissions(&inside, std::fs::Permissions::from_mode(0o700)).unwrap();
    let e = check_workspace_root(&inside).unwrap_err().to_string();
    assert!(e.contains("git repository"), "{e}");
}
