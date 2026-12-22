//! Tiers beyond `broker` (proposal, ADR 0005). The capabilities here are
//! hand-written fixtures: no released Sandbox offers these tiers.

use super::tiers::{self, HostTiers, WorkspaceCopy};
use super::*;
use crate::protocol::{features, JobSpec, NodeInfo};
use crate::scheduler::Scheduler;

const MICROVM_ONLY: &str =
    include_str!("../../tests/fixtures/broker-exec-v1/proposed/capabilities-microvm-only.json");
const NO_KVM: &str =
    include_str!("../../tests/fixtures/broker-exec-v1/proposed/capabilities-no-kvm.json");
const REQUEST: &str =
    include_str!("../../tests/fixtures/broker-exec-v1/proposed/request-microvm.json");
const PUBLISHED: &str = include_str!("../../tests/fixtures/broker-exec-v1/capabilities.json");
const DIGEST: &str = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const OTHER: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";

#[cfg(unix)]
fn parse(caps: &str) -> anyhow::Result<Probed> {
    use std::os::unix::process::ExitStatusExt;
    parse_capabilities(
        Path::new("broker"),
        &std::process::Output {
            status: std::process::ExitStatus::from_raw(0),
            stdout: caps.as_bytes().to_vec(),
            stderr: vec![],
        },
    )
}

fn plain_node(name: &str) -> NodeInfo {
    let mut n = crate::worker::detect_node_info(Some(name.into()), Some(4), vec![]);
    n.features = vec![features::ARTIFACTS.into(), features::ISOLATION_TIERS.into()];
    n
}

fn tiers_of(offered: &[&str]) -> HostTiers {
    HostTiers {
        contract: BROKER_CONTRACT.into(),
        policy_digest: DIGEST.into(),
        offered: offered.iter().map(|s| s.to_string()).collect(),
        unavailable: vec![],
        kvm: None,
        features: BrokerFeatures::default(),
    }
}

/// A worker as `worker::run` would report this host.
fn node(name: &str, offered: &[&str]) -> NodeInfo {
    let mut n = plain_node(name);
    let t = tiers_of(offered);
    n.broker = t.offers(Isolation::Broker).then(|| BrokerInfo {
        contract: t.contract.clone(),
        policy_digest: t.policy_digest.clone(),
        features: t.features,
    });
    n.tiers = Some(t);
    n
}

fn job(tier: Isolation) -> JobSpec {
    let mut j: JobSpec = serde_json::from_value(serde_json::json!({
        "name": "j", "command": "true", "start": 1, "end": 1
    }))
    .unwrap();
    j.isolation = tier;
    if !tier.is_native() {
        j.broker = Some(BrokerGrants {
            policy_digest: DIGEST.into(),
            ..Default::default()
        });
    }
    if tier == Isolation::Microvm {
        j.workspace_copy = Some(WorkspaceCopy::default());
    }
    j
}

/// Every pair of tier asked for and tier offered: placed if and only if
/// they are the same. Neither weaker nor stronger stands in.
#[test]
fn a_job_is_placed_only_on_exactly_its_tier() {
    for want in tiers::BROKERED {
        for have in tiers::BROKERED {
            let mut s = Scheduler::new();
            s.add_worker(1, node("w", &[have.as_str()]));
            s.add_worker(2, plain_node("native-only"));
            let (id, _) = s.submit(job(want)).unwrap();
            let placed = s.schedule();
            if want == have {
                assert_eq!(placed.len(), 1, "{want:?}");
                assert_eq!((placed[0].worker, placed[0].task.isolation), (1, want));
                assert_eq!(
                    placed[0].task.workspace_copy.is_some(),
                    want == Isolation::Microvm
                );
            } else {
                assert!(placed.is_empty(), "{want:?} ran on {have:?}");
                assert!(!s.job_blocked_reasons(id).is_empty());
            }
        }
    }
}

/// Another policy, no `isolation_tiers` feature, or no workspaces: waits.
#[test]
fn an_incomplete_offer_is_not_an_offer() {
    let cases: [fn(&mut NodeInfo); 4] = [
        |n| n.tiers.as_mut().unwrap().policy_digest = OTHER.into(),
        |n| n.features.retain(|f| f != features::ISOLATION_TIERS),
        |n| n.features.retain(|f| f != features::ARTIFACTS),
        |n| n.tiers = None,
    ];
    for (i, change) in cases.iter().enumerate() {
        let mut n = node("w", &["broker", "container", "microvm"]);
        change(&mut n);
        for tier in [Isolation::Container, Isolation::Microvm] {
            let mut s = Scheduler::new();
            s.add_worker(1, n.clone());
            s.submit(job(tier)).unwrap();
            assert!(s.schedule().is_empty(), "case {i}, {tier:?}");
        }
    }
}

#[test]
fn a_waiting_job_says_why_per_cause() {
    let with_kvm = |name: &str, kvm: &str| {
        let mut n = node(name, &["broker"]);
        n.tiers.as_mut().unwrap().kvm = Some(kvm.into());
        n
    };
    let mut usable = with_kvm("e", "usable");
    usable.tiers.as_mut().unwrap().unavailable = vec![tiers::TierUnavailable {
        tier: "microvm".into(),
        reason: "firecracker is not installed".into(),
    }];
    let mut other = node("f", &["microvm"]);
    other.tiers.as_mut().unwrap().policy_digest = OTHER.into();
    let nodes = [
        with_kvm("a", "absent"),
        with_kvm("b", "absent"),
        with_kvm("c", "no_access"),
        usable,
    ];
    let mut s = Scheduler::new();
    for (i, n) in nodes.iter().enumerate() {
        s.add_worker(i as u64 + 1, n.clone());
    }
    let (id, _) = s.submit(job(Isolation::Microvm)).unwrap();
    assert!(s.schedule().is_empty());
    let r = s.job_blocked_reasons(id).join("\n");
    for want in [
        "needs microvm isolation",
        "never run in another tier",
        "KVM absent on 2 workers",
        "no access to /dev/kvm on 1 worker",
        "unavailable (firecracker is not installed) on 1 worker",
    ] {
        assert!(r.contains(want), "{want:?} not in {r}");
    }
    let plain = plain_node("g");
    let r = tiers::why_not(Isolation::Microvm, DIGEST, &[&other, &plain]);
    assert!(r.contains("another broker policy on 1 worker"), "{r}");
    assert!(r.contains("no isolation tiers reported"), "{r}");
    // KVM says nothing about `container`.
    let r = tiers::why_not(Isolation::Container, DIGEST, &[&nodes[0]]);
    assert!(!r.contains("KVM"), "{r}");
}

/// `isolation` decides; `tiers` and `virtualization` only explain.
#[cfg(unix)]
#[test]
fn the_probe_trusts_only_the_isolation_list() {
    let p = parse(MICROVM_ONLY).unwrap();
    assert!(
        p.broker.is_none(),
        "a 1.3 coordinator would place broker jobs"
    );
    assert_eq!(p.tiers.offered, ["microvm"]);
    assert_eq!(p.tiers.kvm.as_deref(), Some("usable"));
    assert!(p.tiers.features.fencing && p.tiers.features.leases);

    let p = parse(NO_KVM).unwrap();
    assert!(p.broker.is_some() && !p.tiers.offers(Isolation::Microvm));
    assert_eq!(p.tiers.kvm.as_deref(), Some("absent"));
    assert!(p
        .tiers
        .unavailable
        .iter()
        .any(|u| u.tier == "microvm" && u.reason.contains("/dev/kvm")));

    // `tiers` claiming more than `isolation` changes nothing.
    let mut v: serde_json::Value = serde_json::from_str(MICROVM_ONLY).unwrap();
    v["isolation"] = serde_json::json!(["broker"]);
    let p = parse(&v.to_string()).unwrap();
    assert_eq!(p.tiers.offered, ["broker"]);
    v["isolation"] = serde_json::json!([]);
    let e = parse(&v.to_string()).unwrap_err().to_string();
    assert!(e.contains("cannot run") && e.contains("bubblewrap"), "{e}");

    // microvm without workspace_copy/v1 could never be asked for.
    v["isolation"] = serde_json::json!(["microvm"]);
    v["features"] = serde_json::json!(["fencing/v1"]);
    let e = parse(&v.to_string()).unwrap_err().to_string();
    assert!(e.contains("workspace_copy/v1"), "{e}");

    // Tiers this build does not know, and `native`, are never offers.
    v["isolation"] = serde_json::json!(["native", "enclave"]);
    assert!(parse(&v.to_string()).is_err());

    // The published (pre-tiers) broker still offers exactly `broker`.
    let p = parse(PUBLISHED).unwrap();
    assert!(p.broker.is_some());
    assert_eq!(
        (p.tiers.offered, p.tiers.kvm),
        (vec!["broker".into()], None)
    );
}

/// The 1.3 shapes, as an old peer decodes them.
mod v1_3 {
    use serde::Deserialize;

    #[derive(Debug, Default, PartialEq, Deserialize)]
    #[serde(rename_all = "lowercase")]
    pub enum Isolation {
        #[default]
        Native,
        Broker,
    }
    #[derive(Debug, Deserialize)]
    pub struct Spec {
        #[serde(default)]
        pub isolation: Isolation,
    }
    #[derive(Debug, Deserialize)]
    pub struct Node {
        #[serde(default)]
        pub broker: Option<serde_json::Value>,
    }
}

/// An older coordinator or worker that is handed a new tier anyway cannot
/// read it: an error, never `native` or `broker`.
#[cfg(unix)]
#[test]
fn older_peers_fail_closed() {
    for tier in [Isolation::Container, Isolation::Microvm] {
        let spec = serde_json::to_string(&job(tier)).unwrap();
        assert!(serde_json::from_str::<v1_3::Spec>(&spec).is_err());
        let mut s = Scheduler::new();
        s.add_worker(1, node("w", &[tier.as_str()]));
        s.submit(job(tier)).unwrap();
        let task = serde_json::to_string(&s.schedule()[0].task).unwrap();
        assert!(serde_json::from_str::<v1_3::Spec>(&task).is_err());
    }
    // Control: what 1.3 does know still decodes, unchanged on the wire.
    let spec = serde_json::to_string(&job(Isolation::Broker)).unwrap();
    assert!(!spec.contains("workspace_copy"));
    assert_eq!(
        serde_json::from_str::<v1_3::Spec>(&spec).unwrap().isolation,
        v1_3::Isolation::Broker
    );
    // A microvm-only host looks like a native-only one to a 1.3 coordinator.
    let mut n = plain_node("w");
    let p = parse(MICROVM_ONLY).unwrap();
    (n.broker, n.tiers) = (p.broker, Some(p.tiers));
    let wire = serde_json::to_string(&n).unwrap();
    assert!(serde_json::from_str::<v1_3::Node>(&wire)
        .unwrap()
        .broker
        .is_none());
    assert!(!wire.contains("fencing"), "features are local: {wire}");
    // And a 1.3 worker's NodeInfo reads here as offering no tier.
    let old: NodeInfo = serde_json::from_str(
        r#"{"name":"n","os":"o","arch":"a","cpus":1,"slots":1,"mem_mb":0,"tags":[]}"#,
    )
    .unwrap();
    assert!(old.tiers.is_none());
}

/// A worker's claims are bounded before anyone sees them.
#[test]
fn tier_claims_are_sanitized() {
    let mut n = node("w", &["microvm", "microvm", "native", "enclave"]);
    let t = n.tiers.as_mut().unwrap();
    t.kvm = Some("\u{1b}[31mperfect".into());
    t.unavailable = vec![
        tiers::TierUnavailable {
            tier: "container".into(),
            reason: format!("\u{1b}[2J{}", "é".repeat(1000)),
        },
        tiers::TierUnavailable {
            tier: "microvm".into(),
            reason: "contradiction".into(),
        },
        tiers::TierUnavailable {
            tier: "enclave".into(),
            reason: "unknown".into(),
        },
    ];
    n.sanitize_claims(4);
    let t = n.tiers.as_ref().unwrap();
    assert_eq!(t.offered, ["microvm"]);
    assert_eq!(t.kvm, None);
    assert_eq!(t.unavailable.len(), 1);
    let r = &t.unavailable[0].reason;
    assert!(r.len() <= 256 && !r.chars().any(char::is_control), "{r:?}");
    n.tiers.as_mut().unwrap().policy_digest = "sha256:bad".into();
    assert!(n.sanitize_claims(4).unwrap().contains("isolation tiers"));
    assert!(n.tiers.is_none());
}

/// What a copied workspace would lose is refused at submit.
#[test]
fn undeclarable_outputs_are_refused_at_submit() {
    let submit = |tier: Isolation, collect: &[&str]| {
        let mut j = job(tier);
        j.collect = collect.iter().map(|s| s.to_string()).collect();
        Scheduler::new().submit(j).map(|_| ())
    };
    for ok in [&["out/count.txt"][..], &["a", "b/c.tar", "a"], &[]] {
        submit(Isolation::Microvm, ok).unwrap();
    }
    for (bad, want) in [
        (&["out/*.png"][..], "glob"),
        (&["**"], "glob"),
        (&["o?t"], "glob"),
        (&["[a]"], "glob"),
        (&["fine", "x/**"], "glob"),
        (&["out/"], "directory"),
        (&["out", "out/a"], "directory"),
        (&["../x"], "valid path"),
        (&["/etc/x"], "valid path"),
        (&["out/{i}.txt"], "placeholder"),
        (&["{job}.txt"], "placeholder"),
    ] {
        let e = submit(Isolation::Microvm, bad).unwrap_err();
        assert!(e.contains(want), "{bad:?}: {e}");
    }
    // The live tiers keep their patterns.
    for tier in [Isolation::Broker, Isolation::Container] {
        submit(tier, &["out/*.png"]).unwrap();
    }
}

#[test]
fn inconsistent_tier_requests_are_refused() {
    type Case = (Isolation, fn(&mut JobSpec), &'static str);
    let cases: [Case; 14] = [
        (
            Isolation::Microvm,
            |j| j.workspace_copy = None,
            "must say so",
        ),
        (Isolation::Microvm, |j| j.broker = None, "--broker-policy"),
        (Isolation::Container, |j| j.broker = None, "--broker-policy"),
        (Isolation::Microvm, |j| j.gpus = 1, "GPUs"),
        (Isolation::Container, |j| j.gpus = 1, "GPUs"),
        (Isolation::Microvm, |j| j.cwd = Some("/x".into()), "--cwd"),
        (
            Isolation::Microvm,
            |j| j.broker.as_mut().unwrap().mcp_servers = vec!["m".into()],
            "MCP",
        ),
        (
            Isolation::Native,
            |j| j.workspace_copy = Some(WorkspaceCopy::default()),
            "needs --isolation microvm",
        ),
        (
            Isolation::Broker,
            |j| j.workspace_copy = Some(WorkspaceCopy::default()),
            "needs --isolation microvm",
        ),
        (
            Isolation::Container,
            |j| j.workspace_copy = Some(WorkspaceCopy::default()),
            "needs --isolation microvm",
        ),
        (
            Isolation::Microvm,
            |j| j.workspace_copy.as_mut().unwrap().scratch_bytes = Some((16 << 20) - 1),
            "scratch",
        ),
        (
            Isolation::Microvm,
            |j| j.workspace_copy.as_mut().unwrap().scratch_bytes = Some((64 << 30) + 1),
            "scratch",
        ),
        (
            Isolation::Microvm,
            |j| j.workspace_copy.as_mut().unwrap().max_bytes = Some(0),
            "largest workspace",
        ),
        (
            Isolation::Microvm,
            |j| {
                j.service = Some(crate::protocol::ServiceSpec {
                    port: false,
                    health: None,
                    max_backoff_secs: 300,
                })
            },
            "services cannot run under --isolation microvm",
        ),
    ];
    for (i, (tier, change, want)) in cases.into_iter().enumerate() {
        let mut j = job(tier);
        change(&mut j);
        let e = Scheduler::new().submit(j).unwrap_err();
        assert!(e.contains(want), "case {i}: {e}");
    }
    let mut j = job(Isolation::Microvm);
    j.workspace_copy = Some(WorkspaceCopy {
        scratch_bytes: Some(16 << 20),
        max_bytes: Some(64 << 30),
    });
    Scheduler::new().submit(j).unwrap();
}

/// The microvm request has exactly the keys of the proposed fixture, and
/// the other tiers declare neither a copy nor outputs.
#[test]
fn the_request_names_the_tier_and_what_comes_back() {
    let ws = Path::new("/var/cmesh/workspaces/job-1/task-0/lease-1");
    let build = |tier: Isolation| {
        let mut s = Scheduler::new();
        s.add_worker(1, node("w", &[tier.as_str()]));
        let mut j = job(tier);
        j.timeout_secs = Some(600);
        j.collect = vec!["out/count.txt".into()];
        s.submit(j).unwrap();
        let t = s.schedule().remove(0).task;
        let outputs = match tier {
            Isolation::Microvm => tiers::declared_outputs(&t.collect).unwrap(),
            _ => vec![],
        };
        let f = Fencing {
            fence: Some(t.lease),
            lease_expires_at: Some(9),
        };
        request(&t, t.broker.as_ref().unwrap(), ws, "w", 1, f, &outputs)
    };
    let fixture: serde_json::Value = serde_json::from_str(REQUEST).unwrap();
    let keys = |v: &serde_json::Value| -> Vec<String> {
        let mut k: Vec<_> = v.as_object().unwrap().keys().cloned().collect();
        k.sort();
        k
    };
    let r = build(Isolation::Microvm);
    assert_eq!(keys(&r), keys(&fixture));
    assert_eq!(r["isolation"], "microvm");
    assert_eq!(r["outputs"], fixture["outputs"]);
    assert_eq!(r["workspace_copy"], serde_json::json!({}));
    for tier in [Isolation::Broker, Isolation::Container] {
        let r = build(tier);
        assert_eq!(r["isolation"], tier.as_str());
        assert!(r.get("workspace_copy").is_none() && r.get("outputs").is_none());
    }
}
