//! Machine-readable output of the `cmesh` CLI (`--json`), schema
//! `computemesh.cli/v1`.
//!
//! These types are the contract for tools that drive `cmesh` (IntelligenceOS,
//! adapters, scripts). They are deliberately separate from the wire protocol
//! in [`crate::protocol`]: the protocol may grow or reshape fields between
//! releases, while this schema only changes compatibly within `v1`:
//!
//! - new fields may be added; consumers must ignore fields they don't know;
//! - existing fields keep their name, type and meaning;
//! - optional values are always present, as `null` when unknown;
//! - a breaking change gets a new schema id (`computemesh.cli/v2`).
//!
//! Every document is one JSON object on stdout with `schema` and `kind`
//! first; `kind` says which of the shapes below follows. Failures print a
//! `kind: "error"` document and exit non-zero. See `docs/json-output.md`.

use serde::Serialize;

use crate::protocol::{GpuInfo, JobView, ReplicaState, TaskStatus, TaskView, WorkerView};

/// Schema id carried by every document.
pub const SCHEMA: &str = "computemesh.cli/v1";

/// One output document: `{"schema": …, "kind": …, <body fields>}`.
#[derive(Debug, Serialize)]
pub struct Envelope<T: Serialize> {
    pub schema: &'static str,
    pub kind: &'static str,
    #[serde(flatten)]
    pub body: T,
}

impl<T: Serialize> Envelope<T> {
    pub fn new(kind: &'static str, body: T) -> Self {
        Self {
            schema: SCHEMA,
            kind,
            body,
        }
    }

    /// The document as one line of JSON.
    pub fn to_line(&self) -> String {
        // Serializing these plain structs cannot fail.
        serde_json::to_string(self).expect("CLI JSON output serializes")
    }
}

/// `kind: "error"`.
#[derive(Debug, Serialize)]
pub struct ErrorOut {
    pub error: String,
}

/// `kind: "status"` (`cmesh status --json`).
#[derive(Debug, Serialize)]
pub struct StatusOut {
    pub workers: Vec<Worker>,
    pub jobs: Vec<Job>,
    /// Older finished jobs the coordinator left out of `jobs`.
    pub jobs_omitted: usize,
}

/// `kind: "job"` (`cmesh job --json`, `cmesh wait --json`).
#[derive(Debug, Serialize)]
pub struct JobOut {
    pub job: Job,
    /// The tasks asked for; empty for `cmesh wait`.
    pub tasks: Vec<Task>,
    /// More tasks matched than were returned (see `--limit`).
    pub tasks_truncated: bool,
}

/// `kind: "submitted"` (`cmesh submit --json`, `cmesh service run --json`).
#[derive(Debug, Serialize)]
pub struct SubmittedOut {
    pub job_id: u64,
    pub tasks: usize,
    /// The finished job with `--wait`, else `null`.
    pub job: Option<Job>,
}

/// `kind: "services"` (`cmesh service list --json`).
#[derive(Debug, Serialize)]
pub struct ServicesOut {
    pub services: Vec<Service>,
}

/// `kind: "cancelled"` (`cmesh cancel --json`, `cmesh service stop --json`).
#[derive(Debug, Serialize)]
pub struct CancelledOut {
    pub job_id: u64,
}

#[derive(Debug, Serialize)]
pub struct Worker {
    pub id: u64,
    pub name: String,
    pub os: String,
    pub arch: String,
    pub cpus: u32,
    pub cpu_model: Option<String>,
    pub slots: u32,
    pub busy_slots: u32,
    /// Total memory; `0` when the worker could not detect it.
    pub mem_mb: u64,
    /// Memory reserved by running tasks (bookkeeping, not a limit).
    pub reserved_mem_mb: u64,
    pub tags: Vec<String>,
    pub gpus: Vec<Gpu>,
    pub running: usize,
    pub completed: u64,
    pub failed: u64,
    pub connected_secs: u64,
    /// The per-worker token it connected with; `null` for the shared token.
    pub token: Option<TokenOut>,
    /// 1.3: the Sandbox broker this worker offers (`--isolation broker`
    /// jobs whose policy digest matches can run on it); `null`: native
    /// execution only.
    pub broker: Option<BrokerOut>,
}

#[derive(Debug, Serialize)]
pub struct BrokerOut {
    pub contract: String,
    pub policy_digest: String,
}

#[derive(Debug, Serialize)]
pub struct TokenOut {
    pub id: String,
    pub name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Gpu {
    pub index: u32,
    pub name: String,
    /// `cuda`, `metal`, or another kind; may be empty from old workers.
    pub kind: String,
    pub vram_mb: u64,
    /// Reserved by a running task.
    pub busy: bool,
    pub uuid: Option<String>,
    pub driver: Option<String>,
    pub compute_capability: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Job {
    pub id: u64,
    pub name: String,
    /// `pending`, `blocked`, `running`, `succeeded`, `failed` or
    /// `cancelled`; see [`job_state`].
    pub state: &'static str,
    pub finished: bool,
    /// The outcome is committed to the coordinator's database.
    pub durable: bool,
    pub service: bool,
    pub total: usize,
    pub pending: usize,
    pub running: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub cancelled: usize,
    pub elapsed_ms: u64,
    /// Why an unfinished job cannot be placed right now.
    pub blocked_reasons: Vec<String>,
    pub wait_reasons: Vec<String>,
    pub depends_on: Vec<u64>,
    /// Set when the coordinator cancelled the job itself.
    pub cancel_reason: Option<String>,
    /// Services: `host:port` of each ready replica.
    pub endpoints: Vec<String>,
    /// Services: replica restarts so far, counted when due (exits, lost
    /// workers, coordinator restarts). At least the real restarts, and one
    /// ahead while a replica waits to start again; see
    /// docs/failure-semantics.md.
    pub restarts: u32,
    /// 1.4: `native` or `broker`, as the job asked for (it is never
    /// run in a weaker one); `null` when the coordinator is too old to say.
    pub isolation: Option<String>,
    /// 1.4: a broker job's policy digest, else `null`.
    pub broker_policy: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Task {
    pub slot: usize,
    pub index: i64,
    /// `pending`, `running`, `succeeded`, `failed` or `cancelled`.
    pub status: &'static str,
    /// Failed attempts so far.
    pub attempts: u32,
    pub worker: Option<String>,
    /// Of the last finished attempt.
    pub exit_code: Option<i32>,
    pub duration_ms: Option<u64>,
    /// What it used, as its worker measured it.
    pub cpu_ms: Option<u64>,
    pub peak_mem_mb: Option<u64>,
    /// Why the last attempt could not run (spawn failure, timeout, …).
    pub error: Option<String>,
    /// Output tails; `null` unless asked for (`--output`).
    pub stdout_tail: Option<String>,
    pub stderr_tail: Option<String>,
    /// Services: `starting`, `ready` or `unhealthy` while running.
    pub replica: Option<&'static str>,
    pub endpoint: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Service {
    pub id: u64,
    pub name: String,
    /// `pending`, `blocked` or `running` (see [`job_state`]).
    pub state: &'static str,
    pub replicas: usize,
    /// Replicas whose health check passes.
    pub ready: usize,
    pub restarts: u32,
    pub endpoints: Vec<String>,
    pub blocked_reasons: Vec<String>,
    pub wait_reasons: Vec<String>,
}

/// One word for where a job stands. A finished job is `failed` if any task
/// failed, else `cancelled` if any was cancelled, else `succeeded`. An
/// unfinished one is `running` if a task runs, `blocked` if the coordinator
/// reports a reason it cannot be placed, else `pending`.
pub fn job_state(j: &JobView) -> &'static str {
    if j.finished {
        if j.failed > 0 {
            "failed"
        } else if j.cancelled > 0 || j.cancel_reason.is_some() {
            "cancelled"
        } else {
            "succeeded"
        }
    } else if j.running > 0 {
        "running"
    } else if !j.blocked_reasons.is_empty() || j.no_eligible_worker {
        "blocked"
    } else {
        "pending"
    }
}

fn blocked_reasons(j: &JobView) -> Vec<String> {
    if j.blocked_reasons.is_empty() && j.no_eligible_worker && !j.finished {
        // A 1.0.0 coordinator only reports the flag.
        vec!["no connected worker meets this job's requirements".into()]
    } else {
        j.blocked_reasons.clone()
    }
}

impl From<&JobView> for Job {
    fn from(j: &JobView) -> Self {
        Self {
            id: j.id,
            name: j.name.clone(),
            state: job_state(j),
            finished: j.finished,
            durable: j.durable,
            service: j.service,
            total: j.total,
            pending: j.pending,
            running: j.running,
            succeeded: j.succeeded,
            failed: j.failed,
            cancelled: j.cancelled,
            elapsed_ms: j.elapsed_ms,
            blocked_reasons: blocked_reasons(j),
            wait_reasons: j.wait_reasons.clone(),
            depends_on: j.depends_on.clone(),
            cancel_reason: j.cancel_reason.clone(),
            endpoints: j.endpoints.clone(),
            restarts: j.restarts,
            isolation: j.isolation.clone(),
            broker_policy: j.broker_policy.clone(),
        }
    }
}

impl From<&JobView> for Service {
    fn from(j: &JobView) -> Self {
        Self {
            id: j.id,
            name: j.name.clone(),
            state: job_state(j),
            replicas: j.total,
            ready: j.ready_replicas(),
            restarts: j.restarts,
            endpoints: j.endpoints.clone(),
            blocked_reasons: blocked_reasons(j),
            wait_reasons: j.wait_reasons.clone(),
        }
    }
}

fn task_status(s: TaskStatus) -> &'static str {
    match s {
        TaskStatus::Pending => "pending",
        TaskStatus::Running => "running",
        TaskStatus::Succeeded => "succeeded",
        TaskStatus::Failed => "failed",
        TaskStatus::Cancelled => "cancelled",
    }
}

fn replica_state(s: ReplicaState) -> &'static str {
    match s {
        ReplicaState::Starting => "starting",
        ReplicaState::Ready => "ready",
        ReplicaState::Unhealthy => "unhealthy",
    }
}

impl Task {
    /// `with_output` includes the stdout/stderr tails.
    pub fn from_view(t: &TaskView, with_output: bool) -> Self {
        let last = t.last.as_ref();
        let usage = last.and_then(|r| r.usage);
        Self {
            slot: t.slot,
            index: t.index,
            status: task_status(t.status),
            attempts: t.attempts,
            worker: t.worker.clone(),
            exit_code: last.and_then(|r| r.exit_code),
            duration_ms: last.map(|r| r.duration_ms),
            cpu_ms: usage.and_then(|u| u.cpu_ms),
            peak_mem_mb: usage.and_then(|u| u.peak_mem_mb),
            error: last.and_then(|r| r.error.clone()),
            stdout_tail: last.filter(|_| with_output).map(|r| r.stdout_tail.clone()),
            stderr_tail: last.filter(|_| with_output).map(|r| r.stderr_tail.clone()),
            replica: t.replica.map(replica_state),
            endpoint: t.endpoint.clone(),
        }
    }
}

fn gpu(g: &GpuInfo, busy: &[u32]) -> Gpu {
    Gpu {
        index: g.index,
        name: g.name.clone(),
        kind: g.kind.clone(),
        vram_mb: g.vram_mb,
        busy: busy.contains(&g.index),
        uuid: g.uuid.clone(),
        driver: g.driver.clone(),
        compute_capability: g.compute_capability.clone(),
    }
}

impl From<&WorkerView> for Worker {
    fn from(w: &WorkerView) -> Self {
        Self {
            id: w.id,
            name: w.info.name.clone(),
            os: w.info.os.clone(),
            arch: w.info.arch.clone(),
            cpus: w.info.cpus,
            cpu_model: w.info.cpu_model.clone(),
            slots: w.info.slots,
            busy_slots: w.busy_slots,
            mem_mb: w.info.mem_mb,
            reserved_mem_mb: w.reserved_mem_mb,
            tags: w.info.tags.clone(),
            gpus: w.info.gpus.iter().map(|g| gpu(g, &w.busy_gpus)).collect(),
            running: w.running,
            completed: w.completed,
            failed: w.failed,
            connected_secs: w.connected_secs,
            broker: w.info.broker.as_ref().map(|b| BrokerOut {
                contract: b.contract.clone(),
                policy_digest: b.policy_digest.clone(),
            }),
            token: w.token.as_ref().map(|t| TokenOut {
                id: t.id.clone(),
                name: t.name.clone(),
            }),
        }
    }
}

impl StatusOut {
    pub fn new(workers: &[WorkerView], jobs: &[JobView], jobs_omitted: usize) -> Self {
        Self {
            workers: workers.iter().map(Worker::from).collect(),
            jobs: jobs.iter().map(Job::from).collect(),
            jobs_omitted,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{NodeInfo, TaskResult};
    use serde_json::Value;

    fn job_view() -> JobView {
        JobView {
            id: 7,
            name: "render".into(),
            total: 4,
            pending: 1,
            running: 0,
            succeeded: 3,
            failed: 0,
            cancelled: 0,
            elapsed_ms: 1500,
            finished: false,
            no_eligible_worker: false,
            durable: false,
            blocked_reasons: vec![],
            wait_reasons: vec![],
            depends_on: vec![],
            cancel_reason: None,
            service: false,
            endpoints: vec![],
            ready: 0,
            restarts: 0,
            isolation: Some("native".into()),
            broker_policy: None,
        }
    }

    #[test]
    fn job_isolation_is_shown_and_never_guessed() {
        let mut j = job_view();
        let v = serde_json::to_value(Job::from(&j)).unwrap();
        assert_eq!(v["isolation"], "native");
        assert!(v.as_object().unwrap().contains_key("broker_policy"));
        assert!(v["broker_policy"].is_null());
        j.isolation = Some("broker".into());
        j.broker_policy = Some("sha256:ab".into());
        let v = serde_json::to_value(Job::from(&j)).unwrap();
        assert_eq!(v["isolation"], "broker");
        assert_eq!(v["broker_policy"], "sha256:ab");

        // A 1.3.0 coordinator sends neither field: null, not "native".
        let mut wire = serde_json::to_value(&j).unwrap();
        let o = wire.as_object_mut().unwrap();
        assert!(o.remove("isolation").is_some() && o.remove("broker_policy").is_some());
        let old: JobView = serde_json::from_value(wire).unwrap();
        let v = serde_json::to_value(Job::from(&old)).unwrap();
        assert!(v.as_object().unwrap().contains_key("isolation"));
        assert!(v["isolation"].is_null());
    }

    #[test]
    fn job_states() {
        let mut j = job_view();
        assert_eq!(job_state(&j), "pending");
        // Waiting for a busy worker is not being blocked.
        j.wait_reasons = vec!["every slot it could use is busy".into()];
        assert_eq!(job_state(&j), "pending");
        assert_eq!(Job::from(&j).wait_reasons.len(), 1);
        j.blocked_reasons = vec!["requires tag gpu: no connected worker has it".into()];
        assert_eq!(job_state(&j), "blocked");
        j.running = 1;
        assert_eq!(job_state(&j), "running");
        j.running = 0;
        j.finished = true;
        j.blocked_reasons.clear();
        assert_eq!(job_state(&j), "succeeded");
        j.cancelled = 1;
        assert_eq!(job_state(&j), "cancelled");
        j.failed = 1;
        assert_eq!(job_state(&j), "failed");
        let mut old = job_view();
        old.no_eligible_worker = true;
        assert_eq!(job_state(&old), "blocked");
        assert_eq!(Job::from(&old).blocked_reasons.len(), 1);
    }

    #[test]
    fn envelope_has_schema_kind_and_explicit_nulls() {
        let doc = Envelope::new(
            "submitted",
            SubmittedOut {
                job_id: 3,
                tasks: 10,
                job: None,
            },
        );
        let v: Value = serde_json::from_str(&doc.to_line()).unwrap();
        assert_eq!(v["schema"], SCHEMA);
        assert_eq!(v["kind"], "submitted");
        assert_eq!(v["job_id"], 3);
        // Optional fields are present as null, never missing.
        assert!(v.as_object().unwrap().contains_key("job"));
        assert!(v["job"].is_null());
        let line = doc.to_line();
        assert!(!line.contains('\n'));
        assert!(line.starts_with(r#"{"schema":"computemesh.cli/v1","kind":"submitted""#));
    }

    #[test]
    fn worker_and_task_shapes() {
        let w = WorkerView {
            id: 1,
            info: NodeInfo {
                name: "llmbox".into(),
                os: "linux".into(),
                arch: "x86_64".into(),
                cpus: 16,
                slots: 4,
                mem_mb: 65536,
                tags: vec!["cuda".into(), "llama.cpp".into()],
                features: vec![],
                broker: None,
                gpus: vec![GpuInfo {
                    index: 0,
                    name: "RTX 4090".into(),
                    vram_mb: 24564,
                    kind: "cuda".into(),
                    ..Default::default()
                }],
                cpu_model: None,
            },
            addr: "10.0.0.2:5000".into(),
            busy_slots: 1,
            reserved_mem_mb: 0,
            running: 1,
            completed: 5,
            failed: 0,
            connected_secs: 60,
            busy_gpus: vec![0],
            token: None,
        };
        let v = serde_json::to_value(Worker::from(&w)).unwrap();
        assert_eq!(v["gpus"][0]["busy"], true);
        assert!(v["gpus"][0]["uuid"].is_null());
        assert!(v["cpu_model"].is_null());
        assert!(v["token"].is_null());
        assert_eq!(v["tags"][1], "llama.cpp");
        // The worker's network address is not part of the schema.
        assert!(v.get("addr").is_none());

        let t = TaskView {
            slot: 0,
            index: 1,
            status: TaskStatus::Failed,
            attempts: 1,
            worker: Some("llmbox".into()),
            last: Some(TaskResult {
                job: 7,
                slot: 0,
                index: 1,
                attempt: 1,
                lease: 9,
                worker: "llmbox".into(),
                success: false,
                exit_code: Some(3),
                duration_ms: 20,
                stdout_tail: "out".into(),
                stderr_tail: "err".into(),
                error: None,
                outputs: None,
                started: None,
                usage: None,
            }),
            replica: Some(ReplicaState::Ready),
            endpoint: None,
        };
        let without = serde_json::to_value(Task::from_view(&t, false)).unwrap();
        assert_eq!(without["status"], "failed");
        assert_eq!(without["exit_code"], 3);
        assert_eq!(without["replica"], "ready");
        assert!(without["stdout_tail"].is_null());
        let with = serde_json::to_value(Task::from_view(&t, true)).unwrap();
        assert_eq!(with["stderr_tail"], "err");
    }
}
