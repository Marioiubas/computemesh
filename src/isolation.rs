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

use crate::protocol::{Lease, TaskResult, TaskSpec};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// The broker contract this build speaks.
pub const BROKER_CONTRACT: &str = "broker.exec/v1";

const NAME_MAX: usize = 128;
const REFS_MAX: usize = 256;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Isolation {
    /// A process of the worker's user (trusted workloads only).
    #[default]
    Native,
    /// Sandbox's `broker exec`.
    Broker,
}

impl Isolation {
    pub fn is_native(&self) -> bool {
        *self == Isolation::Native
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Isolation::Native => "native",
            Isolation::Broker => "broker",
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

/// Ask the broker at `bin` what it can run (`broker capabilities --json`):
/// it must speak this contract and run the `broker` tier now.
pub fn probe(bin: &Path) -> anyhow::Result<BrokerInfo> {
    let out = std::process::Command::new(bin)
        .args(["capabilities", "--json"])
        .stdin(std::process::Stdio::null())
        .output()
        .map_err(|e| anyhow::anyhow!("cannot run {}: {e}", bin.display()))?;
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
    if !has("isolation", "broker") {
        anyhow::bail!(
            "the broker at {} cannot run sandboxed workloads now (a required layer is missing: see `broker doctor`)",
            bin.display()
        );
    }
    let info = BrokerInfo {
        contract: BROKER_CONTRACT.into(),
        policy_digest: v
            .get("policy_digest")
            .and_then(|d| d.as_str())
            .unwrap_or_default()
            .to_string(),
    };
    if !info.usable() {
        anyhow::bail!("the broker at {} reported no policy digest", bin.display());
    }
    Ok(info)
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// The `broker.exec/v1` request for one assignment. Workload and attempt
/// come from the job, task index and lease, so the broker's audit rows and
/// the coordinator's records correlate; the task's environment goes to
/// the sandbox through the request, never through the broker CLI's own.
pub fn request(
    task: &TaskSpec,
    grants: &BrokerGrants,
    ws: &Path,
    worker: &str,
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
    let window = task.timeout_secs.unwrap_or(24 * 3600);
    let mut req = serde_json::json!({
        "version": BROKER_CONTRACT,
        "workspace_id": workspace_id(worker),
        "workload_id": format!("job-{}.task-{}", task.job, task.index),
        "attempt_id": lease_id(task.lease),
        "argv": ["sh", "-c", task.command],
        "env": env,
        "workspace": ws.display().to_string(),
        "network": grants.network,
        "credentials": grants.credentials,
        "mcp_servers": grants.mcp_servers,
        "isolation": "broker",
        "policy_digest": grants.policy_digest,
        "not_after": now() + window as i64 + 300,
    });
    if let Some(t) = task.timeout_secs {
        req["limits"] = serde_json::json!({ "wall_secs": t });
    }
    req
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
/// wins over the CLI's exit code; a missing result is a failure.
pub fn apply_result(r: &mut TaskResult, result_file: &Path) {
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
    let state = v.get("state").and_then(|s| s.as_str()).unwrap_or("error");
    r.success = state == "succeeded";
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
        let session = v
            .get("session_id")
            .and_then(|s| s.as_str())
            .map(|s| format!(" (broker session {s})"))
            .unwrap_or_default();
        r.error = Some(format!("broker: {state}: {reason}: {msg}{session}"));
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
) -> TaskResult {
    let fail = |msg: String| {
        let mut r = TaskResult::for_task(task, worker.clone());
        r.error = Some(msg);
        r
    };
    let Some(grants) = &task.broker else {
        return fail("failed to start: a broker task without broker grants".into());
    };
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
    let body = serde_json::to_vec(&request(task, grants, &ws, &worker)).unwrap_or_default();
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
    let mut r = crate::worker::run_command(cmd, task, worker.clone(), deadline).await;
    if r.error
        .as_deref()
        .is_some_and(|e| e.starts_with("timed out"))
    {
        // The worker's own deadline (the broker's is the same wall clock).
        r.success = false;
    } else {
        apply_result(&mut r, &res_file);
    }
    let _ = std::fs::remove_dir_all(&dir);
    r
}

#[cfg(test)]
mod tests;
