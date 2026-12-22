//! Isolation tiers beyond `broker` (proposal, ADR 0005): what a host offers,
//! why it does not offer the rest, and the copied workspace of `microvm`.
//!
//! One rule decides everything here: the broker's `isolation` list is the
//! only authority on what a host runs. Its `tiers` and `virtualization`
//! fields explain that list to people (a job's blocked reason, `cmesh
//! status`). They never make a worker eligible.

use super::{digest_ok, BrokerFeatures, Isolation, BROKER_CONTRACT};
use crate::artifacts::{GlobPattern, RelPath};
use crate::protocol::{features, NodeInfo};
use serde::{Deserialize, Serialize};

/// Every tier a broker can run. `native` is not one of them.
pub const BROKERED: [Isolation; 3] = [Isolation::Broker, Isolation::Container, Isolation::Microvm];

/// Longest reason kept from a worker, in bytes.
const REASON_MAX: usize = 256;

/// The broker feature without which a `microvm` request cannot be made.
pub(super) const WORKSPACE_COPY_FEATURE: &str = "workspace_copy/v1";

/// What a worker's broker runs now, and why it does not run the rest
/// (`NodeInfo.tiers`). Names are strings, so that a tier this build does not
/// know never makes a whole `NodeInfo` unreadable; [`HostTiers::sanitize`]
/// drops what it does not know.
///
/// It is not part of `NodeInfo.broker`: a coordinator from before tiers
/// reads that field as "runs `broker` jobs", which a host with only
/// `microvm` does not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostTiers {
    pub contract: String,
    pub policy_digest: String,
    /// The tiers the broker lists in `isolation`.
    #[serde(default)]
    pub offered: Vec<String>,
    /// Informational: the other tiers and the broker's reason for each.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable: Vec<TierUnavailable>,
    /// Informational: `usable`, `no_access`, `absent` or `unsupported_os`,
    /// as the broker reports `/dev/kvm`. Absent from an older broker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kvm: Option<String>,
    /// Local to the worker: never sent.
    #[serde(skip)]
    pub features: BrokerFeatures,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierUnavailable {
    pub tier: String,
    pub reason: String,
}

/// Worker text that ends up in terminals: no control characters, bounded.
fn clean(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars().filter(|c| !c.is_control()) {
        if out.len() + c.len_utf8() > REASON_MAX {
            break;
        }
        out.push(c);
    }
    out
}

fn known(name: &str) -> bool {
    BROKERED.iter().any(|t| t.as_str() == name)
}

impl HostTiers {
    /// Reads `broker capabilities --json`. A tier counts as offered only if
    /// `isolation` lists it and, for `microvm`, the broker can also be told
    /// about the copied workspace; without that it refuses every request.
    pub(super) fn from_capabilities(v: &serde_json::Value, features: BrokerFeatures) -> Self {
        let text = |p: &str| v.pointer(p).and_then(|s| s.as_str());
        let lists = |key: &str, want: &str| {
            v.get(key)
                .and_then(|a| a.as_array())
                .is_some_and(|a| a.iter().any(|x| x.as_str() == Some(want)))
        };
        let copy = lists("features", WORKSPACE_COPY_FEATURE);
        let (mut offered, mut unavailable) = (Vec::new(), Vec::new());
        for t in BROKERED {
            let name = t.as_str();
            let listed = lists("isolation", name);
            if listed && (t != Isolation::Microvm || copy) {
                offered.push(name.to_string());
                continue;
            }
            let reason = if listed {
                Some(format!("the broker lacks {WORKSPACE_COPY_FEATURE}"))
            } else {
                v.get("tiers")
                    .and_then(|a| a.as_array())
                    .into_iter()
                    .flatten()
                    .find(|e| e.get("tier").and_then(|n| n.as_str()) == Some(name))
                    .and_then(|e| e.get("reason"))
                    .and_then(|r| r.as_str())
                    .map(str::to_string)
            };
            if let Some(reason) = reason {
                unavailable.push(TierUnavailable {
                    tier: name.into(),
                    reason,
                });
            }
        }
        let mut t = HostTiers {
            contract: BROKER_CONTRACT.into(),
            policy_digest: text("/policy_digest").unwrap_or_default().into(),
            offered,
            unavailable,
            kvm: text("/virtualization/kvm").map(str::to_string),
            features,
        };
        t.sanitize();
        t
    }

    /// Keeps only what this build understands, bounded and printable.
    pub fn sanitize(&mut self) {
        let mut seen = std::collections::HashSet::new();
        self.offered.retain(|t| known(t) && seen.insert(t.clone()));
        // A tier is offered or unavailable, never both.
        self.unavailable
            .retain(|u| known(&u.tier) && seen.insert(u.tier.clone()));
        for u in &mut self.unavailable {
            u.reason = clean(&u.reason);
        }
        self.kvm = self.kvm.take().filter(|k| kvm_text(k).is_some());
    }

    /// A claim the scheduler can match on (as [`super::BrokerInfo::usable`]).
    pub fn usable(&self) -> bool {
        self.contract == BROKER_CONTRACT && digest_ok(&self.policy_digest)
    }

    /// Does the host run exactly `tier` now? Never true for `native`.
    pub fn offers(&self, tier: Isolation) -> bool {
        !tier.is_native() && self.usable() && self.offered.iter().any(|t| t == tier.as_str())
    }

    fn reason(&self, tier: Isolation) -> Option<&str> {
        self.unavailable
            .iter()
            .find(|u| u.tier == tier.as_str())
            .map(|u| u.reason.as_str())
            .filter(|r| !r.is_empty())
    }
}

fn kvm_text(kvm: &str) -> Option<&'static str> {
    Some(match kvm {
        "usable" => "KVM usable",
        "no_access" => "no access to /dev/kvm",
        "absent" => "KVM absent",
        "unsupported_os" => "no KVM on this OS",
        _ => return None,
    })
}

/// What a `microvm` job says about its copied workspace. The tier shares no
/// directory with the host: tasks run on a copy, and only the declared
/// outputs of a task that exited 0 come back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceCopy {
    /// Room for what a task adds to its copy (the broker's default: 512 MiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scratch_bytes: Option<u64>,
    /// Largest workspace to copy (the broker's default: 1 GiB). A larger one
    /// is refused, never copied in part.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

const SCRATCH_MIN: u64 = 16 << 20;
const COPY_LIMIT: u64 = 64 << 30;

impl WorkspaceCopy {
    pub fn validate(&self) -> Result<(), String> {
        if self
            .scratch_bytes
            .is_some_and(|b| !(SCRATCH_MIN..=COPY_LIMIT).contains(&b))
        {
            return Err(
                "the microvm scratch space (--workspace-scratch) is 16 MiB to 64 GiB".into(),
            );
        }
        if self
            .max_bytes
            .is_some_and(|b| !(1..=COPY_LIMIT).contains(&b))
        {
            return Err(
                "the largest workspace to copy (--workspace-max) is 1 byte to 64 GiB".into(),
            );
        }
        Ok(())
    }
}

/// The output paths of a `microvm` job, or why its `--collect` patterns
/// cannot be declared to the broker. Everything not declared is discarded
/// with the copy, so a pattern that could match more than one named file is
/// refused at submit instead of losing files.
pub fn declared_outputs(collect: &[String]) -> Result<Vec<String>, String> {
    let mut out: Vec<RelPath> = Vec::new();
    for p in collect {
        let refuse = |why: &str| {
            Err(format!(
                "--isolation microvm returns only files named in advance; --collect {p:?} {why}. \
                 Name each file, or have the task pack its results into one (e.g. out.tar)"
            ))
        };
        if p.contains("{i}") || p.contains("{job}") {
            return refuse("has a placeholder, and --collect fills in none");
        }
        if p.ends_with('/') {
            return refuse("is a directory");
        }
        let Ok(g) = GlobPattern::parse(p) else {
            return refuse("is not a valid path");
        };
        if !g.is_literal() {
            return refuse("is a glob");
        }
        let Ok(path) = RelPath::parse(p) else {
            return refuse("is not a valid path");
        };
        if !out.contains(&path) {
            out.push(path);
        }
    }
    for a in &out {
        if let Some(b) = out.iter().find(|b| a.is_ancestor_of(b)) {
            return Err(format!(
                "--collect names both {a} and {b}: {a} would be a directory, and --isolation \
                 microvm returns files only"
            ));
        }
    }
    Ok(out.iter().map(|p| p.to_string()).collect())
}

/// Checks a new job's tier-specific fields.
pub fn check_submit(
    tier: Isolation,
    copy: Option<&WorkspaceCopy>,
    collect: &[String],
    mcp_servers: &[String],
) -> Result<(), String> {
    match (tier, copy) {
        (Isolation::Microvm, None) => {
            return Err(
                "--isolation microvm runs on a copy of the workspace and returns only declared \
                 outputs: the job must say so (workspace_copy)"
                    .into(),
            )
        }
        (Isolation::Microvm, Some(c)) => c.validate()?,
        (_, None) => return Ok(()),
        (t, Some(_)) => {
            return Err(format!(
                "a copied workspace (--workspace-scratch, --workspace-max) needs --isolation \
                 microvm, not {}",
                t.as_str()
            ))
        }
    }
    if !mcp_servers.is_empty() {
        return Err("--isolation microvm cannot use MCP servers (--broker-mcp) yet".into());
    }
    declared_outputs(collect).map(|_| ())
}

/// Can `n` run jobs of `tier` (not `native`) under this policy? Exactly that
/// tier: a host with a stronger or a weaker one does not count.
pub fn served(n: &NodeInfo, tier: Isolation, policy_digest: &str) -> bool {
    n.has_feature(features::ARTIFACTS)
        && n.has_feature(features::ISOLATION_TIERS)
        && n.tiers
            .as_ref()
            .is_some_and(|t| t.offers(tier) && t.policy_digest == policy_digest)
}

/// Why none of `workers` runs `tier`, counted by cause, e.g. `KVM absent on
/// 2 workers; 1 worker reports no isolation tiers`.
pub fn why_not(tier: Isolation, policy_digest: &str, workers: &[&NodeInfo]) -> String {
    let mut causes: Vec<(String, usize)> = Vec::new();
    for n in workers {
        let tiers = n
            .tiers
            .as_ref()
            .filter(|t| t.usable() && n.has_feature(features::ISOLATION_TIERS));
        let kvm = |t: &HostTiers| {
            (tier == Isolation::Microvm)
                .then_some(t.kvm.as_deref())
                .flatten()
                .filter(|k| *k != "usable")
                .and_then(kvm_text)
        };
        let cause = match tiers {
            None => "no isolation tiers reported (no --broker, or an older cmesh) on".into(),
            Some(t) if t.offers(tier) && t.policy_digest != policy_digest => {
                "offered under another broker policy on".into()
            }
            Some(t) if t.offers(tier) => "offered without task workspaces on".into(),
            Some(t) => match (kvm(t), t.reason(tier)) {
                (Some(k), _) => format!("{k} on"),
                (None, Some(r)) => format!("unavailable ({r}) on"),
                (None, None) => "not offered by the broker on".into(),
            },
        };
        match causes.iter_mut().find(|(c, _)| *c == cause) {
            Some((_, n)) => *n += 1,
            None => causes.push((cause, 1)),
        }
    }
    const SHOWN: usize = 4;
    let more = causes.len().saturating_sub(SHOWN);
    let mut parts: Vec<String> = causes
        .iter()
        .take(SHOWN)
        .map(|(c, n)| format!("{c} {n} worker{}", if *n == 1 { "" } else { "s" }))
        .collect();
    if more > 0 {
        parts.push(format!("{more} other causes"));
    }
    parts.join("; ")
}

/// One line for `cmesh status`: `isolation: broker, microvm; KVM usable`.
pub fn describe(t: &HostTiers) -> String {
    let mut line = format!(
        "isolation: {}",
        if t.offered.is_empty() {
            "none".into()
        } else {
            t.offered.join(", ")
        }
    );
    if let Some(k) = t.kvm.as_deref().and_then(kvm_text) {
        line.push_str(&format!("; {k}"));
    }
    line
}
