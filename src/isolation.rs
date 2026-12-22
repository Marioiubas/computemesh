//! Execution backends (1.3): where a task's command runs.
//!
//! `native` (the default) runs it as a process of the worker's user. That
//! suits workloads the operator trusts and nothing more: a fresh workspace,
//! a filtered environment and resource reservations are not isolation.
//!
//! `broker` runs it through Sandbox's `broker exec` (contract
//! `broker.exec/v1`): an OS sandbox whose only way out is the broker's
//! proxy, with credentials injected by the broker, under the worker host's
//! broker policy. A broker job names that policy by digest and the egress
//! entries, credentials and MCP servers of it that its tasks may use; it can
//! only narrow the policy, and the broker refuses anything else.
//!
//! A job that asks for an isolation tier is placed only on a worker that
//! reported it (with the same policy digest), waits while none is
//! connected, and is never run in a weaker tier: a worker given a broker
//! task without a working broker fails it.
//!
//! The process sandbox shares the host kernel. It does not make hostile
//! multi-tenant code safe, and it does not isolate GPUs: broker jobs cannot
//! reserve them.
//!
//! `container` and `microvm` (proposal, ADR 0005) are further tiers of the
//! same broker. A job gets exactly the tier it names or waits; see [`tiers`].
//! No released Sandbox offers either.

use crate::protocol::{Lease, TaskResult, TaskSpec};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub mod lease;
pub use lease::{BrokerFeatures, Fencing, LeaseBook};
pub mod tiers;
pub use tiers::{HostTiers, WorkspaceCopy};

/// The broker contract this build speaks.
pub const BROKER_CONTRACT: &str = "broker.exec/v1";

/// How long a broker task without a timeout may run. A broker request
/// always carries an expiry (`not_after`), so "no timeout" means this.
pub const UNTIMED_WINDOW_SECS: u64 = 24 * 3600;

const NAME_MAX: usize = 128;
const REFS_MAX: usize = 256;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Isolation {
    /// A process of the worker's user (trusted workloads only).
    #[default]
    Native,
    /// Sandbox's `broker exec`: an OS process sandbox.
    Broker,
    /// `broker exec` in a container with its own user-space kernel
    /// (proposal, ADR 0005).
    Container,
    /// `broker exec` in a virtual machine, on a copy of the workspace
    /// (proposal, ADR 0005).
    Microvm,
}

impl Isolation {
    pub fn is_native(&self) -> bool {
        *self == Isolation::Native
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Isolation::Native => "native",
            Isolation::Broker => "broker",
            Isolation::Container => "container",
            Isolation::Microvm => "microvm",
        }
    }
    /// A tier only a coordinator and worker with the `isolation_tiers`
    /// feature know.
    pub fn needs_tiers(self) -> bool {
        match self {
            Isolation::Native | Isolation::Broker => false,
            Isolation::Container | Isolation::Microvm => true,
        }
    }
}

/// What a broker job's tasks may use: names in the worker host's broker
/// policy, never a credential.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerGrants {
    /// `sha256:<hex>` of the broker policy the job was authorised against.
    pub policy_digest: String,
    /// Ids of egress entries in that policy.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub network: Vec<String>,
    /// Names of the credentials those entries use.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub credentials: Vec<String>,
    /// Names of pinned MCP servers in that policy.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mcp_servers: Vec<String>,
}

fn name_ok(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= NAME_MAX
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// `sha256:` and 64 lowercase hex digits.
pub fn digest_ok(s: &str) -> bool {
    s.strip_prefix("sha256:")
        .is_some_and(|h| h.len() == 64 && h.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
}

impl BrokerGrants {
    pub fn validate(&self) -> Result<(), String> {
        if !digest_ok(&self.policy_digest) {
            return Err("the broker policy digest must be sha256:<64 lowercase hex> (from `broker capabilities`)".into());
        }
        for (what, list) in [
            ("network", &self.network),
            ("credential", &self.credentials),
            ("mcp server", &self.mcp_servers),
        ] {
            if list.len() > REFS_MAX {
                return Err(format!("at most {REFS_MAX} broker {what} names"));
            }
            let mut seen = std::collections::HashSet::new();
            for n in list {
                if !name_ok(n) {
                    return Err(format!(
                        "broker {what} name {n:?}: 1-128 of [A-Za-z0-9._:-]"
                    ));
                }
                if !seen.insert(n) {
                    return Err(format!("broker {what} name {n:?} is given twice"));
                }
            }
        }
        Ok(())
    }
}

/// What a worker reports about the broker on its host (`NodeInfo.broker`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerInfo {
    pub contract: String,
    pub policy_digest: String,
    /// What else the broker advertised (`features` of `broker capabilities`)
    /// that this worker uses. Local to the worker: never sent.
    #[serde(skip)]
    pub features: BrokerFeatures,
}

impl BrokerInfo {
    /// A claim the scheduler can match on: this build's contract and a
    /// well-formed digest; anything else is dropped (the worker then runs
    /// no broker jobs).
    pub fn usable(&self) -> bool {
        self.contract == BROKER_CONTRACT && digest_ok(&self.policy_digest)
    }

    /// Can this worker run tasks with `grants`?
    pub fn serves(&self, grants: &BrokerGrants) -> bool {
        self.usable() && self.policy_digest == grants.policy_digest
    }
}

/// What a broker said it runs, in the two shapes a worker reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probed {
    /// `NodeInfo.broker`: only if the `broker` tier itself runs here, which
    /// is what a coordinator of any age takes this field to mean.
    pub broker: Option<BrokerInfo>,
    /// `NodeInfo.tiers`.
    pub tiers: HostTiers,
}

/// Ask the broker at `bin` what it can run (`broker capabilities --json`):
/// it must speak this contract and run at least one tier now.
pub fn probe(bin: &Path) -> anyhow::Result<Probed> {
    let out = capabilities_command(bin)
        .output()
        .map_err(|e| anyhow::anyhow!("cannot run {}: {e}", bin.display()))?;
    parse_capabilities(bin, &out)
}

/// Longest the check before a task may take.
#[cfg(unix)]
const RECHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

/// Asks the broker again, just before a `tier` task starts, whether it still
/// runs exactly that tier under that policy: what the worker reported when
/// it connected may be hours old (a lost `/dev/kvm`, an edited policy).
#[cfg(unix)]
async fn recheck(bin: &Path, tier: Isolation, policy_digest: &str) -> anyhow::Result<()> {
    let mut cmd = tokio::process::Command::from(capabilities_command(bin));
    cmd.kill_on_drop(true);
    let out = tokio::time::timeout(RECHECK_TIMEOUT, cmd.output())
        .await
        .map_err(|_| anyhow::anyhow!("{} capabilities did not answer", bin.display()))?
        .map_err(|e| anyhow::anyhow!("cannot run {}: {e}", bin.display()))?;
    let now = parse_capabilities(bin, &out)?.tiers;
    if !now.offers(tier) {
        anyhow::bail!(
            "this worker's broker does not run {} now ({})",
            tier.as_str(),
            tiers::describe(&now)
        );
    }
    if now.policy_digest != policy_digest {
        anyhow::bail!(
            "this worker's broker policy is now {}, not the job's {policy_digest}",
            now.policy_digest
        );
    }
    Ok(())
}

fn capabilities_command(bin: &Path) -> std::process::Command {
    let mut cmd = std::process::Command::new(bin);
    cmd.args(["capabilities", "--json"])
        .stdin(std::process::Stdio::null());
    // `broker capabilities` may start brokerd, which then keeps this
    // environment: never hand it ComputeMesh's tokens.
    for (k, _) in std::env::vars_os() {
        if crate::protocol::is_reserved_env(&k.to_string_lossy()) {
            cmd.env_remove(&k);
        }
    }
    cmd
}

fn parse_capabilities(bin: &Path, out: &std::process::Output) -> anyhow::Result<Probed> {
    if !out.status.success() {
        anyhow::bail!(
            "{} capabilities failed ({}): {}",
            bin.display(),
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let v: serde_json::Value = serde_json::from_slice(&out.stdout)
        .map_err(|e| anyhow::anyhow!("{} capabilities: not JSON: {e}", bin.display()))?;
    let has = |key: &str, want: &str| {
        v.get(key)
            .and_then(|a| a.as_array())
            .is_some_and(|a| a.iter().any(|x| x.as_str() == Some(want)))
    };
    if !has("contract_versions", BROKER_CONTRACT) {
        anyhow::bail!(
            "the broker at {} does not speak {BROKER_CONTRACT}",
            bin.display()
        );
    }
    let fencing = has("features", "fencing/v1");
    let features = BrokerFeatures {
        fencing,
        // A lease needs a fence.
        leases: fencing && has("features", "leases/v1"),
    };
    let tiers = HostTiers::from_capabilities(&v, features);
    if tiers.offered.is_empty() {
        let why: Vec<String> = tiers
            .unavailable
            .iter()
            .map(|u| format!("{}: {}", u.tier, u.reason))
            .collect();
        anyhow::bail!(
            "the broker at {} cannot run sandboxed workloads now ({}: see `broker doctor`)",
            bin.display(),
            if why.is_empty() {
                "a required layer is missing".into()
            } else {
                why.join("; ")
            }
        );
    }
    if !tiers.usable() {
        anyhow::bail!("the broker at {} reported no policy digest", bin.display());
    }
    Ok(Probed {
        broker: tiers.offers(Isolation::Broker).then(|| BrokerInfo {
            contract: tiers.contract.clone(),
            policy_digest: tiers.policy_digest.clone(),
            features,
        }),
        tiers,
    })
}

/// Bounds of a `broker.exec/v1` request (Sandbox's `execspec::bounds`).
const ARG_LEN: usize = 4096;
const ENV_MAX: usize = 128;
const ENV_NAME_LEN: usize = 128;
/// The variables the worker adds to every broker task's environment.
const ADDED_ENV: usize = 4;

/// Sandbox's rule for environment names that look like secrets: the broker
/// refuses them (secrets reach a sandbox only as brokered credentials).
/// Deliberately the same crude substring test, so a job is refused at
/// submit rather than on every attempt.
fn secret_like(name: &str) -> bool {
    let n = name.to_ascii_uppercase();
    [
        "KEY",
        "TOKEN",
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "CREDENTIAL",
        "AUTH",
        "COOKIE",
        "SESSION",
    ]
    .iter()
    .any(|w| n.contains(w))
}

/// Refuses, at submit, a broker job whose request Sandbox's broker would
/// refuse on every attempt: a command over 4096 bytes, more than 124
/// environment variables (the worker adds 4), names outside
/// `[A-Za-z0-9_]` or over 128 bytes, values over 4096 bytes, NUL bytes, or
/// names that look like secrets.
pub fn check_request_bounds(command: &str, env: &[(String, String)]) -> Result<(), String> {
    if command.len() > ARG_LEN || command.contains('\0') {
        return Err(format!(
            "a broker task's command must be at most {ARG_LEN} bytes without NUL \
             (ship a script with --input instead)"
        ));
    }
    if env.len() + ADDED_ENV > ENV_MAX {
        return Err(format!(
            "a broker job can set at most {} environment variables",
            ENV_MAX - ADDED_ENV
        ));
    }
    for (k, v) in env {
        if k.is_empty()
            || k.len() > ENV_NAME_LEN
            || !k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(format!(
                "broker job environment name {k:?}: 1-{ENV_NAME_LEN} of [A-Za-z0-9_]"
            ));
        }
        if v.len() > ARG_LEN || v.contains('\0') {
            return Err(format!(
                "broker job environment value of {k}: at most {ARG_LEN} bytes without NUL"
            ));
        }
        if secret_like(k) {
            return Err(format!(
                "{k} looks like a secret, and the broker refuses secrets in a sandbox's \
                 environment: name a broker credential with --broker-credential instead"
            ));
        }
    }
    Ok(())
}

/// Checks that Sandbox's broker can accept workspaces under `root` (the
/// worker's `workspaces` directory): it refuses a workspace that is not the
/// user's own, that group or others can write, or that lies inside a git
/// repository (whose root would become writable). Workspaces are created
/// private (0700); this catches the rest at start-up instead of failing
/// every broker task.
#[cfg(unix)]
pub fn check_workspace_root(root: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let root = root
        .canonicalize()
        .map_err(|e| anyhow::anyhow!("{}: {e}", root.display()))?;
    let m = std::fs::metadata(&root)?;
    // SAFETY: getuid has no preconditions and cannot fail.
    let uid = unsafe { libc::getuid() };
    if m.uid() != uid || m.mode() & 0o022 != 0 {
        anyhow::bail!(
            "--broker: the workspaces directory {} must belong to this user and not be \
             writable by group or others (Sandbox refuses such workspaces)",
            root.display()
        );
    }
    if let Some(repo) = root
        .ancestors()
        .find(|a| std::fs::symlink_metadata(a.join(".git")).is_ok())
    {
        anyhow::bail!(
            "--broker: the workspaces directory {} is inside the git repository {}; \
             Sandbox refuses workspaces there. Use a --state-dir outside any repository",
            root.display(),
            repo.display()
        );
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn check_workspace_root(_root: &Path) -> anyhow::Result<()> {
    anyhow::bail!("--broker: broker isolation is not available on this OS")
}

pub(crate) fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// When a broker request issued at `now` expires (`not_after`): the task's
/// timeout, or [`UNTIMED_WINDOW_SECS`], plus 5 minutes.
pub fn not_after(task: &TaskSpec, now: i64) -> i64 {
    now + task.timeout_secs.unwrap_or(UNTIMED_WINDOW_SECS) as i64 + 300
}

/// The `broker.exec/v1` request for one assignment, issued at `now`.
/// Workload and attempt come from the job, task index and lease, so the
/// broker's audit rows and the coordinator's records correlate; the task's
/// environment goes to the sandbox through the request, never through the
/// broker CLI's own. `fencing` adds `fence` and `lease_expires_at` (only
/// those the broker advertised, see [`lease::fencing`]). `outputs` are the
/// files a copied workspace gives back ([`tiers::declared_outputs`]); the
/// other tiers run in the workspace itself and declare none.
pub fn request(
    task: &TaskSpec,
    grants: &BrokerGrants,
    ws: &Path,
    worker: &str,
    now: i64,
    fencing: Fencing,
    outputs: &[String],
) -> serde_json::Value {
    let mut env: serde_json::Map<String, serde_json::Value> = task
        .env
        .iter()
        .filter(|(k, _)| !crate::protocol::is_reserved_env(k))
        .map(|(k, v)| (k.clone(), v.clone().into()))
        .collect();
    for (k, v) in [
        ("CMESH_JOB", task.job.to_string()),
        ("CMESH_TASK_INDEX", task.index.to_string()),
        ("CMESH_ATTEMPT", task.attempt.to_string()),
        ("CMESH_CPUS", task.cpus.to_string()),
    ] {
        env.insert(k.into(), v.into());
    }
    let mut req = serde_json::json!({
        "version": BROKER_CONTRACT,
        "workspace_id": workspace_id(worker),
        "workload_id": workload_id(task),
        "attempt_id": lease_id(task.lease),
        "argv": ["sh", "-c", task.command],
        "env": env,
        "workspace": ws.display().to_string(),
        "network": grants.network,
        "credentials": grants.credentials,
        "mcp_servers": grants.mcp_servers,
        "isolation": task.isolation.as_str(),
        "policy_digest": grants.policy_digest,
        "not_after": not_after(task, now),
    });
    if let Some(t) = task.timeout_secs {
        req["limits"] = serde_json::json!({ "wall_secs": t });
    }
    if let Some(c) = &task.workspace_copy {
        req["workspace_copy"] = serde_json::json!(c);
        req["outputs"] = outputs
            .iter()
            .map(|p| serde_json::json!({ "path": p }))
            .collect();
    }
    if let Some(f) = fencing.fence {
        req["fence"] = f.into();
    }
    if let Some(at) = fencing.lease_expires_at {
        req["lease_expires_at"] = at.into();
    }
    req
}

fn workload_id(task: &TaskSpec) -> String {
    format!("job-{}.task-{}", task.job, task.index)
}

/// The broker contract's id rules ([A-Za-z0-9._:-], at most 128).
fn workspace_id(worker: &str) -> String {
    let w: String = worker
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .take(100)
        .collect();
    format!("cmesh:{}", if w.is_empty() { "worker".into() } else { w })
}

fn lease_id(lease: Lease) -> String {
    format!("lease-{lease}")
}

/// Where the request and result of an assignment live: beside its
/// workspace, never inside it (the workload cannot touch them, and they are
/// not collected as outputs).
pub fn control_dir(ws: &Path) -> PathBuf {
    let mut name = ws.file_name().unwrap_or_default().to_os_string();
    name.push(".broker");
    ws.with_file_name(name)
}

/// Fold the broker's result into the task result: the broker's verdict
/// wins over the CLI's exit code; a missing result, or one of another
/// contract or another attempt, is a failure. So is a success that does not
/// say it ran in `tier`, the one the task named ([`ran_in`]).
pub fn apply_result(r: &mut TaskResult, tier: Isolation, result_file: &Path) {
    let parsed = std::fs::read(result_file)
        .ok()
        .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok());
    let Some(v) = parsed else {
        if r.error.is_none() {
            r.error = Some("broker exec reported no result".into());
        }
        r.success = false;
        return;
    };
    let version = v.get("version").and_then(|s| s.as_str());
    let attempt = v.get("attempt_id").and_then(|s| s.as_str());
    if version != Some(BROKER_CONTRACT) || attempt != Some(lease_id(r.lease).as_str()) {
        r.success = false;
        r.error = Some(format!(
            "broker result does not match this attempt (version {version:?}, attempt {attempt:?}, \
             expected {BROKER_CONTRACT} and {})",
            lease_id(r.lease)
        ));
        return;
    }
    let state = v.get("state").and_then(|s| s.as_str()).unwrap_or("error");
    r.success = state == "succeeded";
    // `refused` is the broker's "nothing ran" (execution/v1). Every other
    // state, `error` included, may have run something, so it counts.
    if state == "refused" {
        r.started = Some(false);
    }
    r.exit_code = v
        .get("exit_code")
        .and_then(|c| c.as_i64())
        .map(|c| c as i32);
    if !r.success {
        let reason = v
            .pointer("/failure/reason")
            .and_then(|s| s.as_str())
            .unwrap_or("unknown");
        let msg = v
            .pointer("/failure/message")
            .and_then(|s| s.as_str())
            .unwrap_or("");
        let signal = v
            .get("signal")
            .and_then(|s| s.as_i64())
            .map(|s| format!(" (signal {s})"))
            .unwrap_or_default();
        let session = v
            .get("session_id")
            .and_then(|s| s.as_str())
            .map(|s| format!(" (broker session {s})"))
            .unwrap_or_default();
        let hint = if reason == "lease_expired" {
            " (the worker did not renew this attempt's lease in time, normally because it \
             stopped hearing from the coordinator; the task may be running elsewhere)"
                .to_string()
        } else if reason == "superseded" {
            " (a newer attempt of this task holds the broker's fence)".to_string()
        } else if reason == "workspace_too_large" {
            " (the task's inputs exceed the largest workspace the job allows to be copied: \
             submit with a larger --workspace-max)"
                .to_string()
        } else if state == "expired" {
            format!(
                " (a broker task without --timeout is ended after {} hours)",
                UNTIMED_WINDOW_SECS / 3600
            )
        } else {
            String::new()
        };
        r.error = Some(format!(
            "broker: {state}: {reason}: {msg}{signal}{session}{hint}"
        ));
    } else if let Err(e) = ran_in(&v, tier) {
        r.success = false;
        r.error = Some(e);
    }
}

/// The tier a result says it ran in is `effective_policy.isolation`
/// (Sandbox's `effective_policy/v1`). A result without one, or with another
/// tier, is no evidence that the task ran where its owner asked.
fn ran_in(result: &serde_json::Value, tier: Isolation) -> Result<(), String> {
    let want = tier.as_str();
    match result
        .pointer("/effective_policy/isolation")
        .and_then(|s| s.as_str())
    {
        Some(got) if got == want => Ok(()),
        Some(got) => Err(format!(
            "the broker ran this task in the {got:?} tier, not in {want:?} as asked: \
             not counted as a success"
        )),
        None => Err(format!(
            "the broker's result does not say which tier it ran ({want:?} was asked for): \
             not counted as a success (this needs a Sandbox with effective_policy/v1)"
        )),
    }
}

/// A copied workspace is only worth its declared outputs: a success that
/// does not list every one of them is a failure, whatever is in the
/// directory (an input of the same name would otherwise be collected in its
/// place).
#[cfg(unix)]
fn require_outputs(r: &mut TaskResult, result_file: &Path, outputs: &[String]) {
    if !r.success {
        return;
    }
    let v = std::fs::read(result_file)
        .ok()
        .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
        .unwrap_or_default();
    let returned = |p: &str| {
        v.get("outputs")
            .and_then(|o| o.as_array())
            .is_some_and(|a| {
                a.iter()
                    .any(|e| e.get("path").and_then(|x| x.as_str()) == Some(p))
            })
    };
    let missing: Vec<&str> = outputs
        .iter()
        .map(String::as_str)
        .filter(|p| !returned(p))
        .collect();
    if !missing.is_empty() {
        r.success = false;
        r.error = Some(format!(
            "the broker returned no {} from the copied workspace (named by --collect)",
            missing.join(", ")
        ));
    }
}

/// Run one assignment through `broker exec` in `ws`, killing the CLI (and
/// with it, through the broker, the whole session) at `deadline`.
#[cfg(unix)]
pub async fn run(
    task: &TaskSpec,
    worker: String,
    ws: &Path,
    deadline: Option<std::time::Instant>,
    bin: &Path,
    leases: &std::sync::Arc<LeaseBook>,
) -> TaskResult {
    let fail = |msg: String| {
        let mut r = TaskResult::for_task(task, worker.clone()).not_started();
        r.error = Some(msg);
        r
    };
    let Some(grants) = &task.broker else {
        return fail("failed to start: a broker task without broker grants".into());
    };
    // The coordinator checked both at submit; a worker never sends a request
    // whose lost files nobody was told about.
    if let Err(e) = tiers::check_submit(
        task.isolation,
        task.workspace_copy.as_ref(),
        &task.collect,
        &grants.mcp_servers,
    ) {
        return fail(format!("failed to start: {e}"));
    }
    let outputs = match task.isolation {
        Isolation::Microvm => match tiers::declared_outputs(&task.collect) {
            Ok(o) => o,
            Err(e) => return fail(format!("failed to start: {e}")),
        },
        _ => Vec::new(),
    };
    if task.isolation.needs_tiers() {
        // Exactly the tier asked for, or nothing.
        if let Err(e) = recheck(bin, task.isolation, &grants.policy_digest).await {
            return fail(format!("failed to start: {e:#}"));
        }
    }
    let dir = control_dir(ws);
    let made = {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(&dir)
    };
    if let Err(e) = made {
        return fail(format!(
            "failed to start: cannot create {}: {e}",
            dir.display()
        ));
    }
    let ws = ws.canonicalize().unwrap_or_else(|_| ws.to_path_buf());
    let (req_file, res_file) = (dir.join("request.json"), dir.join("result.json"));
    // Fence and lease (proposal, Sandbox ADR-068/071): the lease is anchored
    // at the worker's last contact with the coordinator, and renewed by the
    // session loop on each new contact while this attempt runs.
    let issued = now();
    let start = leases.start(std::time::Instant::now());
    let fenced = lease::fencing(
        task.lease,
        leases.features(),
        issued,
        not_after(task, issued),
        start.map(|(_, left)| left),
    );
    let fencing = match fenced {
        Ok((f, note)) => {
            if let Some(note) = note {
                tracing::warn!(
                    job = task.job,
                    index = task.index,
                    lease = task.lease,
                    "{note}"
                );
            }
            f
        }
        Err(e) => {
            let _ = std::fs::remove_dir_all(&dir);
            return fail(e);
        }
    };
    let _hold = match (fencing.fence, fencing.lease_expires_at, start) {
        (Some(fence), Some(_), Some((anchor, _))) => {
            Some(leases.hold(fence, workspace_id(&worker), workload_id(task), anchor))
        }
        _ => None,
    };
    let body = serde_json::to_vec(&request(
        task, grants, &ws, &worker, issued, fencing, &outputs,
    ))
    .unwrap_or_default();
    if let Err(e) = std::fs::write(&req_file, body) {
        let _ = std::fs::remove_dir_all(&dir);
        return fail(format!(
            "failed to start: cannot write the broker request: {e}"
        ));
    }
    let mut cmd = tokio::process::Command::new(bin);
    cmd.arg("exec")
        .arg("--request")
        .arg(&req_file)
        .arg("--result")
        .arg(&res_file)
        .current_dir(&dir);
    // The broker CLI gets the worker's environment minus ComputeMesh's own
    // (tokens): the task's environment travels in the request.
    for (k, _) in std::env::vars_os() {
        if crate::protocol::is_reserved_env(&k.to_string_lossy()) {
            cmd.env_remove(&k);
        }
    }
    let mut r = crate::worker::run_command(cmd, task, worker.clone(), deadline, None).await;
    if r.error
        .as_deref()
        .is_some_and(|e| e.starts_with("timed out"))
    {
        // The worker's own deadline (the broker's is the same wall clock).
        r.success = false;
    } else {
        apply_result(&mut r, task.isolation, &res_file);
        require_outputs(&mut r, &res_file, &outputs);
    }
    let _ = std::fs::remove_dir_all(&dir);
    r
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tiers_tests;
