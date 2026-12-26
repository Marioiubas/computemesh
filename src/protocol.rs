//! Wire protocol: length-prefixed JSON frames over TCP.
//!
//! Every frame is a big-endian `u32` byte length followed by a JSON-encoded
//! [`Msg`]. JSON keeps the protocol debuggable (`tcpdump` shows readable
//! traffic) and the frame cap stops a peer from making us allocate unbounded
//! memory.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub use crate::artifacts::Digest;

/// Bumped whenever a message changes incompatibly.
///
/// v2: `TaskSpec`/`TaskResult` carry an execution `lease` that the worker must
/// echo back; results from a v1 worker would never be accepted.
pub const PROTOCOL_VERSION: u32 = 2;

/// Largest frame we accept (16 MiB).
pub const MAX_FRAME: usize = 16 * 1024 * 1024;

/// Largest frame accepted before a peer has authenticated.
pub const MAX_HELLO_FRAME: usize = 64 * 1024;

/// Upper bound on tasks per job.
pub const MAX_TASKS_PER_JOB: u64 = 1_000_000;

/// Longest accepted [`Msg::Submit`] `request_id`, in bytes.
pub const MAX_REQUEST_ID: usize = 128;

/// Prefix of the environment variables reserved for ComputeMesh. Workers
/// strip every inherited variable with this prefix from task environments
/// (so `CMESH_WORKER_TOKEN` or `CMESH_ADMIN_TOKEN` never reach a task), and
/// the coordinator rejects job `env` entries that use it.
pub const RESERVED_ENV_PREFIX: &str = "CMESH_";

/// Is `key` a variable name reserved for ComputeMesh (`CMESH_*`)? ASCII case
/// is ignored because Windows environment names are case-insensitive.
pub fn is_reserved_env(key: &str) -> bool {
    let p = RESERVED_ENV_PREFIX.as_bytes();
    key.len() >= p.len() && key.as_bytes()[..p.len()].eq_ignore_ascii_case(p)
}

/// Optional capabilities a coordinator announces in `Welcome.features`. A
/// 1.0.0 coordinator sends none (the field is absent), so a client must fall
/// back to 1.0 behaviour when a feature is missing.
pub mod features {
    /// `JobView.durable` is maintained: it becomes true once the job's
    /// finish mark is committed to storage.
    pub const DURABLE_COMPLETION: &str = "durable_completion";
    /// `Submit.request_id` is honoured: a repeated id returns the job that
    /// was already committed instead of creating a duplicate.
    pub const IDEMPOTENT_SUBMIT: &str = "idempotent_submit";
    /// `JobView.blocked_reasons` is filled in.
    pub const BLOCKED_REASONS: &str = "blocked_reasons";
    /// 1.1 portable workloads. From a coordinator (`Welcome.features`): it
    /// hosts an artifact store, accepts `HelloData` data connections and the
    /// artifact fields of `JobSpec` / `TaskResult`, and answers
    /// `ArtifactStatus` / `ArtifactGc`. From a worker (`NodeInfo.features`):
    /// it can stage inputs and collect outputs, so artifact jobs may be
    /// placed on it.
    pub const ARTIFACTS: &str = "artifacts";
    /// 1.2 GPU reservations. From a coordinator (`Welcome.features`): it
    /// honours `JobSpec.gpus` / `JobSpec.vram_mb` and assigns specific
    /// devices (`TaskSpec.gpus`); an older coordinator would ignore those
    /// fields and run the task anywhere, so clients refuse GPU jobs then.
    /// From a worker (`NodeInfo.features`): it reports its inventory in
    /// `NodeInfo.gpus` and exposes the assigned devices to the task. A
    /// worker without it is treated as having no GPUs.
    pub const GPUS: &str = "gpus";
    /// Per-worker credentials: the coordinator accepts `cmw_…` worker
    /// tokens, answers `TokenCreate` / `TokenList` / `TokenRevoke`, and
    /// fills in `WorkerView.token`.
    pub const WORKER_TOKENS: &str = "worker_tokens";
    /// Job dependencies: `JobSpec.after` / `JobSpec.inputs_from` are
    /// honoured (a job waits for its dependencies to succeed) and
    /// `JobView.depends_on` / `JobView.cancel_reason` are filled in. A
    /// coordinator without it would ignore those fields and run the job at
    /// once, so clients must refuse to send them to it.
    pub const DEPENDENCIES: &str = "dependencies";
    /// 1.3 services. From a coordinator: it honours `JobSpec.service`
    /// (replicas are restarted instead of finishing) and accepts
    /// `ReplicaStatus`; an older one would run a service as a one-shot
    /// job, so clients refuse to send services to it. From a worker: it
    /// allocates ports, runs health checks and reports `ReplicaStatus`, so
    /// replicas may be placed on it.
    pub const SERVICES: &str = "services";
    /// 1.3 execution backends: `JobSpec.isolation` / `JobSpec.broker` are
    /// honoured (a broker job is placed only on a worker whose
    /// `NodeInfo.broker` serves its policy). A coordinator without it would
    /// drop the fields and run the job natively, so clients refuse to send
    /// them to it.
    pub const ISOLATION: &str = "isolation";

    /// Everything this build's coordinator supports.
    pub const ALL: &[&str] = &[
        DURABLE_COMPLETION,
        IDEMPOTENT_SUBMIT,
        BLOCKED_REASONS,
        ARTIFACTS,
        GPUS,
        WORKER_TOKENS,
        DEPENDENCIES,
        SERVICES,
        ISOLATION,
    ];
}

/// Most GPUs a worker may advertise (and a task may request). Inventory
/// beyond it is ignored by the coordinator.
pub const MAX_GPUS: usize = 64;

/// Longest GPU name kept by the coordinator, in bytes.
pub const MAX_GPU_NAME: usize = 128;

/// Longest GPU uuid, driver or compute capability kept, in bytes (1.3).
pub const MAX_GPU_DETAIL: usize = 64;

/// Longest CPU model name kept, in bytes (1.3).
pub const MAX_CPU_MODEL: usize = 128;

/// Most task slots a worker may claim, whatever it reports (1.2.1). The
/// coordinator can lower it with `--max-worker-slots`.
pub const MAX_WORKER_SLOTS: u32 = 1024;
/// Most logical CPUs a worker may report.
pub const MAX_WORKER_CPUS: u32 = 4096;
/// Most memory a worker may claim, in MiB (64 TiB).
pub const MAX_WORKER_MEM_MB: u64 = 64 * 1024 * 1024;
/// Most tags a worker may advertise; tags beyond it are ignored.
pub const MAX_WORKER_TAGS: usize = 64;
/// Longest tag kept, in bytes; longer tags are ignored.
pub const MAX_WORKER_TAG: usize = 64;
/// Longest worker name kept, in bytes.
pub const MAX_WORKER_NAME: usize = 128;

/// Largest raw chunk of a data stream (see [`write_chunk`]).
pub const MAX_CHUNK: usize = 1024 * 1024;

/// Most digests in one `Missing` request.
pub const MAX_MISSING_DIGESTS: usize = 100_000;

/// Most `collect` patterns per job.
pub const MAX_COLLECT_PATTERNS: usize = 64;

/// Most distinct dependencies (`after` plus `inputs_from`) per job.
pub const MAX_DEPENDENCIES: usize = 64;

/// Most raw entries in `after` plus `inputs_from`, repeats included (a job
/// may name each dependency in both lists). Checked before anything is
/// sorted, so a submit cannot make the coordinator chew on a huge list.
pub const MAX_DEPENDENCY_ENTRIES: usize = 2 * MAX_DEPENDENCIES;

/// Workspace directory under which `inputs_from` outputs are staged:
/// `deps/<job id>/<task index>/<path>`.
pub const DEPS_DIR: &str = "deps";

pub type JobId = u64;
pub type WorkerId = u64;
/// Fencing token identifying one assignment of one task. Unique for the
/// lifetime of a coordinator (and across restarts when the scheduler is
/// seeded from storage). `0` is never handed out.
pub type Lease = u64;

/// Hardware a worker advertises when it joins.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NodeInfo {
    pub name: String,
    pub os: String,
    pub arch: String,
    /// Logical CPUs on the machine.
    pub cpus: u32,
    /// Concurrent task slots this worker offers (defaults to `cpus`).
    pub slots: u32,
    /// Total physical memory in MiB (0 if unknown).
    pub mem_mb: u64,
    /// Free-form capability labels, e.g. `gpu`, `blender`, `macos`.
    pub tags: Vec<String>,
    /// Protocol capabilities of the worker software (1.1+), e.g.
    /// [`features::ARTIFACTS`]. Absent from 1.0 workers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<String>,
    /// 1.2: GPU inventory (only meaningful with the [`features::GPUS`]
    /// feature). Each device is reserved whole by at most one task.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpus: Vec<GpuInfo>,
    /// 1.3, informational: the CPU's model name, e.g. `Apple M2 Pro`.
    /// Absent when unknown and from older workers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_model: Option<String>,
    /// 1.3: the Sandbox broker on this host, as the worker probed it
    /// (`broker capabilities`). Absent: the worker runs no broker jobs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker: Option<crate::isolation::BrokerInfo>,
}

impl NodeInfo {
    pub fn has_feature(&self, f: &str) -> bool {
        self.features.iter().any(|x| x == f)
    }

    /// GPUs the scheduler may hand out: none unless the worker announced
    /// the [`features::GPUS`] feature (an older worker could not expose an
    /// assigned device to its task).
    pub fn usable_gpus(&self) -> &[GpuInfo] {
        if self.has_feature(features::GPUS) {
            &self.gpus
        } else {
            &[]
        }
    }

    /// Bounds what a worker claims about itself (1.2.1). A worker reports its
    /// own capacity, so without this a single worker token could claim
    /// billions of slots and be handed every queued task. Slots are clamped
    /// to `1..=max_slots` (itself at most [`MAX_WORKER_SLOTS`]), CPUs and
    /// memory to their maxima, the name is truncated, and duplicate,
    /// empty or over-long tags, and tags beyond [`MAX_WORKER_TAGS`], are
    /// dropped. Returns a description of what was changed, if anything.
    pub fn sanitize_claims(&mut self, max_slots: u32) -> Option<String> {
        let max_slots = max_slots.clamp(1, MAX_WORKER_SLOTS);
        let mut changed = Vec::new();
        let slots = self.slots.clamp(1, max_slots);
        if slots != self.slots {
            changed.push(format!("slots {} -> {slots}", self.slots));
            self.slots = slots;
        }
        if self.cpus > MAX_WORKER_CPUS {
            changed.push(format!("cpus {} -> {MAX_WORKER_CPUS}", self.cpus));
            self.cpus = MAX_WORKER_CPUS;
        }
        if self.mem_mb > MAX_WORKER_MEM_MB {
            changed.push(format!(
                "memory {} MiB -> {MAX_WORKER_MEM_MB} MiB",
                self.mem_mb
            ));
            self.mem_mb = MAX_WORKER_MEM_MB;
        }
        if self.name.len() > MAX_WORKER_NAME {
            let mut end = MAX_WORKER_NAME;
            while !self.name.is_char_boundary(end) {
                end -= 1;
            }
            self.name.truncate(end);
            changed.push("name truncated".into());
        }
        let before = self.tags.len();
        let mut seen = std::collections::HashSet::new();
        self.tags
            .retain(|t| !t.is_empty() && t.len() <= MAX_WORKER_TAG && seen.insert(t.clone()));
        self.tags.truncate(MAX_WORKER_TAGS);
        if self.tags.len() != before {
            changed.push(format!("{} tags dropped", before - self.tags.len()));
        }
        if let Some(m) = &mut self.cpu_model {
            truncate_in_place(m, MAX_CPU_MODEL);
        }
        if self.broker.as_ref().is_some_and(|b| !b.usable()) {
            self.broker = None;
            changed.push("unusable broker claim dropped".into());
        }
        (!changed.is_empty()).then(|| changed.join(", "))
    }

    /// Makes a worker-supplied inventory safe to schedule on: dropped
    /// entirely without the `gpus` feature; otherwise the first device per
    /// index is kept, at most [`MAX_GPUS`] devices, names truncated to
    /// [`MAX_GPU_NAME`] bytes.
    pub fn sanitize_gpus(&mut self) {
        if !self.has_feature(features::GPUS) {
            self.gpus.clear();
            return;
        }
        let mut seen = std::collections::HashSet::new();
        self.gpus.retain(|g| seen.insert(g.index));
        self.gpus.truncate(MAX_GPUS);
        for g in &mut self.gpus {
            truncate_in_place(&mut g.name, MAX_GPU_NAME);
            for v in [&mut g.uuid, &mut g.driver, &mut g.compute_capability]
                .into_iter()
                .flatten()
            {
                truncate_in_place(v, MAX_GPU_DETAIL);
            }
        }
    }
}

/// Cuts `s` to at most `max` bytes on a character boundary.
fn truncate_in_place(s: &mut String, max: usize) {
    if s.len() > max {
        let mut end = max;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s.truncate(end);
    }
}

/// One GPU of a worker.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct GpuInfo {
    /// Device index as the vendor tool numbers it (the `nvidia-smi` index,
    /// i.e. PCI bus order). Tasks receive these in `CUDA_VISIBLE_DEVICES`.
    pub index: u32,
    /// Model name, e.g. `NVIDIA GeForce RTX 4090` or `Apple M2 Pro`.
    pub name: String,
    /// Dedicated memory in MiB; 0 when unknown or shared with the CPU
    /// (Apple Silicon's unified memory is reported as 0).
    #[serde(default)]
    pub vram_mb: u64,
    /// `cuda` (NVIDIA), `metal` (Apple) or `generic` (declared by hand).
    #[serde(default)]
    pub kind: String,
    /// 1.3, informational: the vendor's stable device id (NVIDIA
    /// `GPU-…`). Absent when unknown and from older workers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uuid: Option<String>,
    /// 1.3, informational: driver version, e.g. `550.54.15`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    /// 1.3, informational: CUDA compute capability, e.g. `8.9`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_capability: Option<String>,
}

/// What a client asks the mesh to run.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JobSpec {
    pub name: String,
    /// Shell command template. `{i}` is replaced with the task index,
    /// `{job}` with the job id.
    pub command: String,
    /// Inclusive range of task indices.
    pub start: i64,
    pub end: i64,
    #[serde(default = "one")]
    pub step: i64,
    /// Slots each task occupies on a worker.
    #[serde(default = "one_u32")]
    pub cpus: u32,
    /// Minimum *total* worker memory in MiB. A machine-eligibility check
    /// only; nothing is reserved by it.
    #[serde(default)]
    pub min_mem_mb: u64,
    /// Memory in MiB reserved on the worker for each running task of this
    /// job. This is scheduler bookkeeping (it stops the coordinator from
    /// overcommitting a machine), not an OS-enforced limit: a task that uses
    /// more is not stopped. Workers reporting unknown memory (`mem_mb == 0`)
    /// only receive tasks with `mem_mb == 0`.
    #[serde(default)]
    pub mem_mb: u64,
    /// Tags a worker must have to receive tasks of this job.
    #[serde(default)]
    pub require_tags: Vec<String>,
    /// Attempts per task that may end in a non-zero exit before it fails.
    #[serde(default = "three")]
    pub max_attempts: u32,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: Vec<(String, String)>,
    /// 1.1: digest of the input manifest in the coordinator's artifact
    /// store. Each task runs in a fresh workspace holding these files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inputs: Option<Digest>,
    /// 1.1: glob patterns (relative to the task workspace) of files to bring
    /// back as the task's outputs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collect: Vec<String>,
    /// 1.1: most bytes of outputs one task may produce.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_bytes: Option<u64>,
    /// Jobs that must all finish successfully (every task succeeded) before
    /// any task of this job is scheduled. Needs the `dependencies` feature.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<JobId>,
    /// Jobs whose collected outputs are staged into every task's workspace
    /// under `deps/<job id>/<task index>/<path>`. Implies `after`. Needs the
    /// `dependencies` feature.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs_from: Vec<JobId>,
    /// 1.2: whole GPUs each task reserves on its worker. Only workers with
    /// the `gpus` feature and enough (big enough) devices are eligible.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub gpus: u32,
    /// 1.2: minimum VRAM in MiB of every GPU assigned to a task. An
    /// eligibility filter, nothing is reserved by it; requires `gpus > 0`.
    /// Devices with unknown VRAM (0, e.g. Apple Silicon) never satisfy it.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub vram_mb: u64,
    /// 1.3: this job is a service. Its tasks are replicas: long-running
    /// processes that are started again whenever they exit, until the job
    /// is cancelled (`cmesh service stop`). Needs the `services` feature.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<ServiceSpec>,
    /// 1.3: where tasks run (default `native`). Needs the `isolation`
    /// feature for anything else.
    #[serde(
        default,
        skip_serializing_if = "crate::isolation::Isolation::is_native"
    )]
    pub isolation: crate::isolation::Isolation,
    /// 1.3: what a `broker` job's tasks may use from the worker host's
    /// broker policy (required for `broker`, refused otherwise).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker: Option<crate::isolation::BrokerGrants>,
}

/// Most replicas one service may have.
pub const MAX_REPLICAS: usize = 64;
/// Longest health-check path or command, in bytes.
pub const MAX_PROBE_LEN: usize = 1024;

/// How a service's replicas are run (1.3).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ServiceSpec {
    /// Give each replica a free TCP port on its worker: `{port}` in the
    /// command and `PORT` / `CMESH_PORT` in its environment. The replica
    /// should listen on it on all addresses; its endpoint is the worker's
    /// address and this port.
    #[serde(default)]
    pub port: bool,
    /// How the worker checks that a replica is up. Without one a replica
    /// counts as ready as soon as it starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health: Option<HealthCheck>,
    /// Longest wait between restarts of a replica that keeps exiting, in
    /// seconds. Waits double from 1 s up to this.
    #[serde(default = "default_max_backoff")]
    pub max_backoff_secs: u64,
}

fn default_max_backoff() -> u64 {
    300
}

/// A replica health check, run by its worker (1.3).
///
/// Before the first success the replica is `starting`, and failures only
/// count once `start_period_secs` have passed (model servers can take
/// minutes to load). After that, `failure_threshold` failures in a row kill
/// the replica, and it is started again. One failure takes a ready replica
/// out of its service's endpoints until a check passes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HealthCheck {
    pub probe: Probe,
    #[serde(default = "default_interval")]
    pub interval_secs: u64,
    #[serde(default = "default_probe_timeout")]
    pub timeout_secs: u64,
    #[serde(default = "default_threshold")]
    pub failure_threshold: u32,
    #[serde(default = "default_start_period")]
    pub start_period_secs: u64,
}

fn default_interval() -> u64 {
    5
}
fn default_probe_timeout() -> u64 {
    3
}
fn default_threshold() -> u32 {
    3
}
fn default_start_period() -> u64 {
    60
}

/// What a health check tries.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Probe {
    /// `GET <path>` on the replica's port (127.0.0.1) answers 2xx or 3xx.
    Http { path: String },
    /// A TCP connection to the replica's port (127.0.0.1) succeeds.
    Tcp,
    /// A shell command, run with the replica's environment, exits 0.
    Exec { command: String },
}

impl HealthCheck {
    /// Parses the CLI form: `http:/path`, `tcp` or `exec:<command>`.
    pub fn parse_probe(s: &str) -> Result<Probe, String> {
        if let Some(path) = s.strip_prefix("http:") {
            if !path.starts_with('/') {
                return Err(format!("health path must start with '/': {s}"));
            }
            Ok(Probe::Http { path: path.into() })
        } else if s == "tcp" {
            Ok(Probe::Tcp)
        } else if let Some(command) = s.strip_prefix("exec:") {
            Ok(Probe::Exec {
                command: command.into(),
            })
        } else {
            Err(format!(
                "unknown health check {s:?}: use http:/path, tcp or exec:<command>"
            ))
        }
    }
}

/// A replica's state as its worker last reported it (1.3).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaState {
    /// Started; no health check has passed yet.
    Starting,
    /// Serving: listed in its service's endpoints.
    Ready,
    /// Was ready, and its last health check failed.
    Unhealthy,
}

impl ReplicaState {
    pub fn as_str(self) -> &'static str {
        match self {
            ReplicaState::Starting => "starting",
            ReplicaState::Ready => "ready",
            ReplicaState::Unhealthy => "unhealthy",
        }
    }
}

fn is_zero_u32(n: &u32) -> bool {
    *n == 0
}
fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

fn one() -> i64 {
    1
}
fn one_u32() -> u32 {
    1
}
fn three() -> u32 {
    3
}

impl JobSpec {
    /// Number of tasks, computed without materialising the range (so an
    /// absurd `--range` can't allocate gigabytes or overflow).
    pub fn task_count(&self) -> u64 {
        if self.step <= 0 || self.end < self.start {
            return 0;
        }
        let span = self.end as i128 - self.start as i128;
        u64::try_from(span / self.step as i128 + 1).unwrap_or(u64::MAX)
    }

    /// Task indices. Callers must check [`Self::task_count`] first.
    pub fn indices(&self) -> Vec<i64> {
        if self.step <= 0 || self.end < self.start {
            return Vec::new();
        }
        (self.start..=self.end)
            .step_by(self.step as usize)
            .collect()
    }

    pub fn render(&self, job: JobId, index: i64) -> String {
        self.command
            .replace("{i}", &index.to_string())
            .replace("{job}", &job.to_string())
    }

    /// Does this job need a worker with artifact support (1.1+)?
    pub fn uses_artifacts(&self) -> bool {
        self.inputs.is_some() || !self.collect.is_empty() || !self.inputs_from.is_empty()
    }

    /// Sorts `after` and `inputs_from` and drops repeats, so the stored
    /// spec is canonical. Neither order nor repeats mean anything.
    pub fn normalize_dependencies(&mut self) {
        for v in [&mut self.after, &mut self.inputs_from] {
            v.sort_unstable();
            v.dedup();
        }
    }

    /// Every job this one waits for (`after` and `inputs_from`), sorted and
    /// without duplicates.
    pub fn dependencies(&self) -> Vec<JobId> {
        let mut v: Vec<JobId> = self
            .after
            .iter()
            .chain(&self.inputs_from)
            .copied()
            .collect();
        v.sort_unstable();
        v.dedup();
        v
    }
}

/// One unit of work sent to a worker.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskSpec {
    pub job: JobId,
    /// Position of the task inside the job (0-based).
    pub slot: usize,
    /// User-facing index (the `{i}` value).
    pub index: i64,
    pub attempt: u32,
    /// Execution lease of this assignment. The worker must copy it into the
    /// [`TaskResult`]; a result carrying any other lease is rejected as stale.
    #[serde(default)]
    pub lease: Lease,
    pub command: String,
    pub cpus: u32,
    pub timeout_secs: Option<u64>,
    pub cwd: Option<String>,
    pub env: Vec<(String, String)>,
    /// 1.1: input manifest to stage into the task's workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inputs: Option<Digest>,
    /// 1.1: output patterns to collect from the workspace.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collect: Vec<String>,
    /// 1.1: output size limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_bytes: Option<u64>,
    /// 1.2: indices ([`GpuInfo::index`]) of the worker GPUs reserved for
    /// this assignment. The worker exposes exactly these to the task.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpus: Vec<u32>,
    /// 1.3: this assignment is a replica of a service.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<ServiceSpec>,
    /// 1.3: the job's execution backend.
    #[serde(
        default,
        skip_serializing_if = "crate::isolation::Isolation::is_native"
    )]
    pub isolation: crate::isolation::Isolation,
    /// 1.3: the job's broker grants (for `broker`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker: Option<crate::isolation::BrokerGrants>,
}

impl TaskSpec {
    /// Does this task run in its own workspace (it has inputs or outputs,
    /// or runs under the broker, which needs a directory of its own)?
    pub fn uses_workspace(&self) -> bool {
        self.inputs.is_some() || !self.collect.is_empty() || !self.isolation.is_native()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskResult {
    pub job: JobId,
    pub slot: usize,
    pub index: i64,
    pub attempt: u32,
    /// Lease of the assignment this result belongs to (from [`TaskSpec`]).
    #[serde(default)]
    pub lease: Lease,
    pub worker: String,
    pub success: bool,
    pub exit_code: Option<i32>,
    pub duration_ms: u64,
    pub stdout_tail: String,
    pub stderr_tail: String,
    /// Set when the task could not run at all (spawn failure, timeout, …).
    pub error: Option<String>,
    /// 1.1: manifest digest of the collected outputs. Only meaningful in an
    /// accepted, successful result; the coordinator verifies the manifest
    /// and its blobs are in its artifact store before accepting it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outputs: Option<Digest>,
    /// 1.3 (CM13-06): whether the task's process was started. `Some(false)`
    /// only when the worker knows nothing ran (no port, workspace or inputs,
    /// a failed spawn, a broker refusal), so a service replica's attempt
    /// that never ran is not counted as a restart. `None` (unknown, and what
    /// workers before 1.3.0-rc.7 send) counts as started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<bool>,
    /// 1.6: what the task's processes used, as its worker measured it.
    /// `None` from older workers and coordinators, for broker tasks, and when
    /// unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TaskUsage>,
}

/// What a task used. Both are lower bounds on Unix: see
/// `docs/platforms.md#what-a-task-used`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskUsage {
    /// CPU time of all its processes, in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_ms: Option<u64>,
    /// The most memory all its processes used at one time, in MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_mem_mb: Option<u64>,
}

impl TaskResult {
    /// An empty (unsuccessful) result for `task`, to be filled in.
    pub fn for_task(task: &TaskSpec, worker: String) -> Self {
        Self {
            job: task.job,
            slot: task.slot,
            index: task.index,
            attempt: task.attempt,
            lease: task.lease,
            worker,
            success: false,
            exit_code: None,
            duration_ms: 0,
            stdout_tail: String::new(),
            stderr_tail: String::new(),
            error: None,
            outputs: None,
            started: None,
            usage: None,
        }
    }

    /// Marks the result as an attempt whose process never started.
    pub fn not_started(mut self) -> Self {
        self.started = Some(false);
        self
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TaskStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    /// The job was cancelled before this task finished. Terminal.
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerView {
    pub id: WorkerId,
    pub info: NodeInfo,
    pub addr: String,
    pub busy_slots: u32,
    #[serde(default)]
    pub reserved_mem_mb: u64,
    pub running: usize,
    pub completed: u64,
    pub failed: u64,
    pub connected_secs: u64,
    /// 1.2: indices of this worker's GPUs reserved by running tasks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub busy_gpus: Vec<u32>,
    /// The per-worker token this worker connected with; `None` for the
    /// shared worker token (and from coordinators without `worker_tokens`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<crate::tokens::TokenRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobView {
    pub id: JobId,
    pub name: String,
    pub total: usize,
    pub pending: usize,
    pub running: usize,
    pub succeeded: usize,
    pub failed: usize,
    #[serde(default)]
    pub cancelled: usize,
    pub elapsed_ms: u64,
    pub finished: bool,
    /// Workers are connected but none of them meets this job's requirements
    /// (cpus, memory, tags), so it cannot make progress until one joins.
    #[serde(default)]
    pub no_eligible_worker: bool,
    /// The job is finished **and** its finish mark has been committed to the
    /// coordinator's database (after every result of the job that was
    /// written), so the recorded outcome survives a coordinator crash.
    /// Always false from a 1.0.0 coordinator, which lacks the
    /// `durable_completion` feature.
    #[serde(default)]
    pub durable: bool,
    /// Why this unfinished job cannot be placed right now, one readable
    /// reason each (e.g. `no workers connected`, `requires tag gpu: no
    /// connected worker has it`). Empty when nothing blocks it, and always
    /// empty from a 1.0.0 coordinator.
    #[serde(default)]
    pub blocked_reasons: Vec<String>,
    /// 1.6: why queued tasks are not running yet although a connected
    /// worker could run them (busy machines, older jobs first, …), as text
    /// for people. Such a job is not blocked: it runs without anyone doing
    /// anything, except behind services. Also set while other tasks of the
    /// job run. Empty from an older coordinator.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_reasons: Vec<String>,
    /// Jobs this one waits for (`after` and `inputs_from`). Empty from a
    /// coordinator without the `dependencies` feature.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<JobId>,
    /// Why the coordinator cancelled this job on its own (a job it depends
    /// on did not succeed). `None` for jobs cancelled by a user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
    /// 1.3: the job is a service.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub service: bool,
    /// 1.3: endpoints of a service's ready replicas.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub endpoints: Vec<String>,
    /// 1.3.0-rc.10: a service's ready replicas, with or without an
    /// endpoint (a service without `--port` has none). Older coordinators
    /// omit it; clients then fall back to the number of endpoints.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub ready: u32,
    /// 1.3: replica restarts so far, counted when due: a replica's exits,
    /// lost workers and coordinator restarts (docs/failure-semantics.md).
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub restarts: u32,
    /// 1.4: the isolation the job asked for, `native` or `broker`.
    /// It is never run in a weaker one. `None` from an older coordinator:
    /// unknown, not native. Text, so that a client can show a tier it does
    /// not know.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolation: Option<String>,
    /// 1.4: the broker policy digest a broker job is authorised
    /// against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker_policy: Option<String>,
}

impl JobView {
    /// A service's ready replicas. A coordinator older than 1.3.0-rc.10
    /// sends no `ready`; its endpoints are then the best count there is.
    pub fn ready_replicas(&self) -> usize {
        (self.ready as usize).max(self.endpoints.len())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskView {
    pub slot: usize,
    pub index: i64,
    pub status: TaskStatus,
    pub attempts: u32,
    pub worker: Option<String>,
    pub last: Option<TaskResult>,
    /// 1.3: a running replica's health, as its worker last reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica: Option<ReplicaState>,
    /// 1.3: where a running replica listens (`host:port`), once its worker
    /// reported a port.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

/// What a data connection ([`Msg::HelloData`]) acts for.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DataPurpose {
    /// An admin client (`cmesh submit` uploading inputs, `cmesh fetch`).
    /// Requires the admin token.
    Admin,
    /// A worker acting for one execution lease it currently holds. Requires
    /// the worker token, the worker id from that worker's `Welcome`, and
    /// the `session` secret sent in that same `Welcome`.
    Worker {
        worker_id: WorkerId,
        session: String,
        lease: Lease,
    },
}

/// Hub artifact-store statistics (`cmesh artifacts status`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ArtifactStats {
    pub blob_count: u64,
    pub total_bytes: u64,
    pub max_total_bytes: u64,
    pub reserved_bytes: u64,
    pub active_uploads: usize,
    /// Payload bytes received in `PutBlob`/`PutManifest` streams since the
    /// coordinator started (dedup hits transfer nothing and count nothing).
    pub uploaded_bytes: u64,
    /// Blobs newly stored from uploads since start.
    pub uploaded_blobs: u64,
    /// Payload bytes sent in `GetBlob`/`GetManifest` streams since start.
    pub downloaded_bytes: u64,
    /// Data connections open right now.
    pub data_connections: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Msg {
    // ---- handshake -------------------------------------------------------
    HelloWorker {
        version: u32,
        token: String,
        info: NodeInfo,
    },
    HelloClient {
        version: u32,
        token: String,
    },
    Welcome {
        id: u64,
        /// Optional coordinator capabilities (see [`features`]). Absent from
        /// a 1.0.0 coordinator; ignored by 1.0.0 peers.
        #[serde(default)]
        features: Vec<String>,
        /// 1.1, worker connections only: secret proving, on a data
        /// connection, that the peer is the worker this `Welcome` was sent
        /// to. Absent otherwise.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
    },
    Rejected {
        reason: String,
    },

    // ---- coordinator <-> worker -----------------------------------------
    Assign {
        task: TaskSpec,
    },
    Heartbeat {
        running: u32,
    },
    TaskDone {
        result: TaskResult,
    },
    /// Coordinator -> worker: kill the process running this assignment (its
    /// job was cancelled). Matched on `lease`, so an abort that arrives late
    /// can never kill a newer run of the same task.
    Abort {
        job: JobId,
        slot: usize,
        lease: Lease,
    },
    /// 1.3, worker -> coordinator: a replica's health changed. Matched on
    /// `lease` like a result. `port` is set once the replica has one.
    ReplicaStatus {
        job: JobId,
        slot: usize,
        lease: Lease,
        state: ReplicaState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        port: Option<u16>,
    },

    // ---- client <-> coordinator -----------------------------------------
    Submit {
        job: JobSpec,
        /// Idempotency key, at most [`MAX_REQUEST_ID`] bytes. If a job with
        /// this key was already committed, the coordinator answers with that
        /// job's `Submitted` instead of creating another one. Ignored by a
        /// 1.0.0 coordinator (check for the `idempotent_submit` feature).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
    },
    Submitted {
        id: JobId,
        tasks: usize,
    },
    Status,
    StatusReport {
        workers: Vec<WorkerView>,
        /// Unfinished jobs first, then the most recent finished ones; capped
        /// so the reply always fits in one frame.
        jobs: Vec<JobView>,
        /// Jobs left out because of the cap.
        #[serde(default)]
        jobs_omitted: usize,
    },
    /// Job summary, plus (optionally) a page of its tasks. Task lists are
    /// capped server-side so a report always fits in one frame.
    JobQuery {
        id: JobId,
        #[serde(default)]
        tasks: bool,
        #[serde(default)]
        failed_only: bool,
        /// Include captured stdout/stderr tails.
        #[serde(default)]
        output: bool,
        #[serde(default)]
        limit: Option<usize>,
        /// 1.1: skip this many matching tasks (paging). Ignored by older
        /// coordinators, so only use it with `artifacts`.
        #[serde(default, skip_serializing_if = "is_zero")]
        offset: usize,
    },
    JobReport {
        job: JobView,
        tasks: Vec<TaskView>,
        /// More tasks matched than were returned.
        #[serde(default)]
        truncated: bool,
    },
    CancelJob {
        id: JobId,
    },
    Ok,
    Error {
        message: String,
    },

    // ---- 1.1 artifacts: admin control requests ---------------------------
    // Only sent to a coordinator that announced `artifacts`.
    /// A -> C: hub store statistics.
    ArtifactStatus,
    ArtifactStatusReport {
        stats: ArtifactStats,
    },
    /// A -> C: delete every unpinned blob idle for at least `min_idle_secs`.
    ArtifactGc {
        min_idle_secs: u64,
    },
    ArtifactGcReport {
        deleted: usize,
        freed_bytes: u64,
        remaining_bytes: u64,
    },

    // ---- per-worker tokens: admin requests ------------------------------
    // Only sent to a coordinator that announced `worker_tokens`.
    /// A -> C: issue a worker token. -> `TokenCreated` once committed.
    TokenCreate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// Lifetime in seconds from now; `None` never expires.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expires_secs: Option<u64>,
    },
    /// The token itself is sent exactly once, here; only its hash is kept.
    TokenCreated {
        token: String,
        info: crate::tokens::WorkerTokenInfo,
    },
    /// A -> C: list worker tokens (never their secrets).
    TokenList,
    TokenListReport {
        tokens: Vec<crate::tokens::WorkerTokenInfo>,
        /// Whether the shared worker token is accepted.
        shared_token_enabled: bool,
        /// Workers connected with the shared worker token right now.
        #[serde(default)]
        shared_token_workers: Vec<crate::tokens::WorkerRef>,
    },
    /// A -> C: revoke a token by id or name; its live sessions are
    /// disconnected. -> `TokenRevoked` once committed.
    TokenRevoke {
        token: String,
    },
    TokenRevoked {
        info: crate::tokens::WorkerTokenInfo,
        /// Worker sessions disconnected by this revocation.
        disconnected: usize,
    },

    // ---- 1.1 artifacts: data connections (docs/TRANSFER_PROTOCOL.md) -----
    /// First frame of a data connection. Answered with `Welcome` (no
    /// session) or `Rejected`.
    HelloData {
        version: u32,
        token: String,
        purpose: DataPurpose,
    },
    /// Which of these blobs does the hub lack? -> `MissingReply`.
    Missing {
        digests: Vec<Digest>,
    },
    MissingReply {
        missing: Vec<Digest>,
    },
    /// Upload a blob of `size` bytes. -> `Stored` (already present) or
    /// `UploadOffset`, after which the sender streams chunks from that
    /// offset and a zero-length chunk, and the hub answers `Stored` or
    /// `Error`.
    PutBlob {
        digest: Digest,
        size: u64,
    },
    /// As `PutBlob`, and the bytes must be a canonical manifest.
    PutManifest {
        digest: Digest,
        size: u64,
    },
    UploadOffset {
        offset: u64,
    },
    Stored {
        digest: Digest,
        size: u64,
    },
    /// Download a blob from `offset`. -> `Sending` followed by chunks and a
    /// zero-length chunk, or `Error`.
    GetBlob {
        digest: Digest,
        #[serde(default)]
        offset: u64,
    },
    /// As `GetBlob` for a manifest.
    GetManifest {
        digest: Digest,
        #[serde(default)]
        offset: u64,
    },
    Sending {
        /// Size of the whole blob.
        size: u64,
        offset: u64,
    },
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// Writes one raw data chunk: a big-endian `u32` length and the bytes. A
/// zero-length chunk ends a stream. Bounded by [`WRITE_TIMEOUT`].
pub async fn write_chunk<W: AsyncWrite + Unpin>(w: &mut W, data: &[u8]) -> Result<()> {
    if data.len() > MAX_CHUNK {
        bail!("chunk too large: {} bytes", data.len());
    }
    let fut = async {
        w.write_u32(data.len() as u32).await?;
        w.write_all(data).await?;
        // Flush every chunk, not just the final empty one: otherwise the
        // tail of a chunk can sit in the TLS buffer while the sender's
        // source stalls, so the receiver neither sees progress nor can
        // resume from it after a drop. Chunks are up to 1 MiB, so the cost
        // is negligible.
        w.flush().await?;
        anyhow::Ok(())
    };
    match tokio::time::timeout(WRITE_TIMEOUT, fut).await {
        Ok(r) => r,
        Err(_) => bail!("write timed out after {WRITE_TIMEOUT:?}; peer is not reading"),
    }
}

/// Reads one raw data chunk into `buf` (cleared first). Returns false for
/// the zero-length end-of-stream chunk. Fails on EOF or a chunk larger than
/// [`MAX_CHUNK`].
pub async fn read_chunk<R: AsyncRead + Unpin>(r: &mut R, buf: &mut Vec<u8>) -> Result<bool> {
    let len = r.read_u32().await.context("reading chunk header")? as usize;
    if len > MAX_CHUNK {
        bail!("peer sent oversized chunk ({len} bytes)");
    }
    buf.clear();
    buf.resize(len, 0);
    r.read_exact(buf).await.context("reading chunk")?;
    Ok(len > 0)
}

pub async fn write_msg<W: AsyncWrite + Unpin>(w: &mut W, msg: &Msg) -> Result<()> {
    let body = serde_json::to_vec(msg)?;
    if body.len() > MAX_FRAME {
        bail!("frame too large: {} bytes", body.len());
    }
    w.write_u32(body.len() as u32).await?;
    w.write_all(&body).await?;
    w.flush().await?;
    Ok(())
}

/// How long a single frame write may take before the peer is considered
/// stuck (e.g. it stopped reading and its receive window filled up).
pub const WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// [`write_msg`] with [`WRITE_TIMEOUT`]: a peer that stops reading can block
/// a writer, but never forever.
pub async fn send_msg<W: AsyncWrite + Unpin>(w: &mut W, msg: &Msg) -> Result<()> {
    match tokio::time::timeout(WRITE_TIMEOUT, write_msg(w, msg)).await {
        Ok(r) => r,
        Err(_) => bail!("write timed out after {WRITE_TIMEOUT:?}; peer is not reading"),
    }
}

/// Reads one frame. Returns `Ok(None)` on a clean EOF between frames.
pub async fn read_msg<R: AsyncRead + Unpin>(r: &mut R) -> Result<Option<Msg>> {
    read_msg_max(r, MAX_FRAME).await
}

/// Like [`read_msg`] with a custom size limit (used for the unauthenticated
/// handshake, so strangers can't make us allocate 16 MiB each).
pub async fn read_msg_max<R: AsyncRead + Unpin>(r: &mut R, max: usize) -> Result<Option<Msg>> {
    let len = match r.read_u32().await {
        Ok(n) => n as usize,
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if len > max {
        bail!("peer sent oversized frame ({len} bytes)");
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    let msg = serde_json::from_slice(&buf).context("malformed frame")?;
    Ok(Some(msg))
}

/// Constant-time comparison so the token can't be guessed byte by byte from
/// response timing.
pub fn token_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// 128-bit random hex token.
pub fn generate_token() -> String {
    let mut buf = [0u8; 16];
    getrandom::getrandom(&mut buf).expect("OS random source unavailable");
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {

    /// CM13-06: `started` is optional on the wire both ways. A result from
    /// an older worker (no field) reads as unknown, and an unknown or
    /// started result is sent exactly as before, so older coordinators see
    /// no change. Only `started: false` adds the field.
    #[test]
    fn task_result_started_is_compatible_both_ways() {
        let r = TaskResult {
            job: 1,
            slot: 0,
            index: 0,
            attempt: 1,
            lease: 7,
            worker: "w".into(),
            success: false,
            exit_code: None,
            duration_ms: 0,
            stdout_tail: String::new(),
            stderr_tail: String::new(),
            error: Some("failed to start: x".into()),
            outputs: None,
            started: None,
            usage: None,
        };
        let old = serde_json::to_value(&r).unwrap();
        assert!(old.get("started").is_none(), "{old}");
        let back: TaskResult = serde_json::from_value(old).unwrap();
        assert_eq!(back.started, None);
        let ns = serde_json::to_value(r.clone().not_started()).unwrap();
        assert_eq!(ns["started"], serde_json::json!(false));
        let back: TaskResult = serde_json::from_value(ns).unwrap();
        assert_eq!(back.started, Some(false));
    }

    /// 1.2.1: a worker cannot claim unbounded capacity.
    #[test]
    fn worker_claims_are_bounded() {
        let mut n = NodeInfo {
            name: "x".repeat(500),
            os: "linux".into(),
            arch: "x86_64".into(),
            cpus: u32::MAX,
            slots: 4_000_000_000,
            mem_mb: u64::MAX,
            tags: (0..100)
                .map(|i| format!("t{i}"))
                .chain(["".into(), "t1".into(), "y".repeat(65)])
                .collect(),
            features: vec![],
            gpus: vec![],
            cpu_model: None,
            broker: None,
        };
        let what = n.sanitize_claims(32).expect("changes reported");
        assert!(what.contains("slots"), "{what}");
        assert_eq!(n.slots, 32);
        assert_eq!(n.cpus, MAX_WORKER_CPUS);
        assert_eq!(n.mem_mb, MAX_WORKER_MEM_MB);
        assert_eq!(n.name.len(), MAX_WORKER_NAME);
        assert_eq!(n.tags.len(), MAX_WORKER_TAGS);
        assert!(n
            .tags
            .iter()
            .all(|t| !t.is_empty() && t.len() <= MAX_WORKER_TAG));
        // The coordinator's limit can never exceed the hard cap.
        n.slots = 5000;
        n.sanitize_claims(u32::MAX);
        assert_eq!(n.slots, MAX_WORKER_SLOTS);
        // An honest worker is left alone, and 0 slots become 1.
        let mut ok = NodeInfo {
            slots: 8,
            tags: vec!["gpu".into()],
            name: "w".into(),
            cpus: 8,
            mem_mb: 16000,
            ..n.clone()
        };
        assert_eq!(ok.sanitize_claims(MAX_WORKER_SLOTS), None);
        ok.slots = 0;
        ok.sanitize_claims(MAX_WORKER_SLOTS);
        assert_eq!(ok.slots, 1);
    }

    use super::*;

    fn spec(start: i64, end: i64, step: i64) -> JobSpec {
        JobSpec {
            name: "t".into(),
            command: "echo {i} of {job}".into(),
            start,
            end,
            step,
            cpus: 1,
            min_mem_mb: 0,
            mem_mb: 0,
            require_tags: vec![],
            max_attempts: 3,
            timeout_secs: None,
            cwd: None,
            env: vec![],
            inputs: None,
            collect: vec![],
            max_output_bytes: None,
            gpus: 0,
            vram_mb: 0,
            after: vec![],
            inputs_from: vec![],
            service: None,
            isolation: Default::default(),
            broker: None,
        }
    }

    #[test]
    fn indices_respect_range_and_step() {
        assert_eq!(spec(1, 5, 1).indices(), vec![1, 2, 3, 4, 5]);
        assert_eq!(spec(0, 10, 4).indices(), vec![0, 4, 8]);
        assert!(spec(5, 1, 1).indices().is_empty());
        assert!(spec(1, 5, 0).indices().is_empty());
        assert_eq!(spec(0, 10, 4).task_count(), 3);
        assert_eq!(spec(5, 1, 1).task_count(), 0);
        assert_eq!(spec(i64::MIN, i64::MAX, 1).task_count(), u64::MAX);
    }

    #[test]
    fn new_fields_default_and_abort_roundtrips() {
        let j: JobSpec =
            serde_json::from_str(r#"{"name":"n","command":"c","start":1,"end":2}"#).unwrap();
        assert_eq!((j.mem_mb, j.min_mem_mb, j.cpus), (0, 0, 1));
        let m = serde_json::to_string(&Msg::Abort {
            job: 1,
            slot: 2,
            lease: 3,
        })
        .unwrap();
        assert!(m.contains(r#""type":"abort""#));
        match serde_json::from_str::<Msg>(&m).unwrap() {
            Msg::Abort { job, slot, lease } => assert_eq!((job, slot, lease), (1, 2, 3)),
            other => panic!("unexpected {other:?}"),
        }
    }

    /// The 1.0.0 shapes of the messages that gained optional fields in 1.0.1.
    #[derive(Debug, Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    #[allow(clippy::large_enum_variant)]
    enum V100 {
        Welcome { id: u64 },
        Submit { job: JobSpec },
    }

    #[derive(Debug, Deserialize)]
    struct V100JobView {
        id: JobId,
        finished: bool,
        #[serde(default)]
        no_eligible_worker: bool,
    }

    #[test]
    fn new_optional_fields_interoperate_with_1_0_0() {
        // 1.0.0 coordinator -> 1.0.1 client: missing fields default.
        match serde_json::from_str::<Msg>(r#"{"type":"welcome","id":3}"#).unwrap() {
            Msg::Welcome { id, features, .. } => assert_eq!((id, features.len()), (3, 0)),
            other => panic!("unexpected {other:?}"),
        }
        let v: JobView = serde_json::from_str(
            r#"{"id":1,"name":"n","total":1,"pending":0,"running":0,"succeeded":1,
                "failed":0,"elapsed_ms":5,"finished":true}"#,
        )
        .unwrap();
        assert!(!v.durable && v.blocked_reasons.is_empty() && v.wait_reasons.is_empty());

        // 1.0.1 coordinator -> 1.0.0 peer: unknown fields are ignored.
        let welcome = serde_json::to_string(&Msg::Welcome {
            id: 9,
            features: features::ALL.iter().map(|s| s.to_string()).collect(),
            session: Some("s".into()),
        })
        .unwrap();
        assert!(matches!(
            serde_json::from_str::<V100>(&welcome).unwrap(),
            V100::Welcome { id: 9 }
        ));
        let submit = serde_json::to_string(&Msg::Submit {
            job: spec(1, 2, 1),
            request_id: Some("r-1".into()),
        })
        .unwrap();
        match serde_json::from_str::<V100>(&submit).unwrap() {
            V100::Submit { job } => assert_eq!(job, spec(1, 2, 1)),
            other => panic!("unexpected {other:?}"),
        }
        let mut view: JobView = serde_json::from_str(
            r#"{"id":1,"name":"n","total":1,"pending":1,"running":0,"succeeded":0,
                "failed":0,"elapsed_ms":5,"finished":false}"#,
        )
        .unwrap();
        view.blocked_reasons = vec!["no workers connected".into()];
        view.wait_reasons = vec!["every slot it could use is busy".into()];
        view.durable = true;
        let old: V100JobView =
            serde_json::from_str(&serde_json::to_string(&view).unwrap()).unwrap();
        assert_eq!(
            (old.id, old.finished, old.no_eligible_worker),
            (1, false, false)
        );

        // A submit without a request id serialises exactly as 1.0.0 did.
        let plain = serde_json::to_string(&Msg::Submit {
            job: spec(1, 2, 1),
            request_id: None,
        })
        .unwrap();
        assert!(!plain.contains("request_id"));
    }

    #[test]
    fn artifact_fields_interoperate_with_1_0() {
        // A 1.1 job without artifacts serialises exactly as 1.0 did, so a
        // 1.0 coordinator (and the stored spec) see no difference.
        let plain = serde_json::to_string(&spec(1, 2, 1)).unwrap();
        for k in [
            "inputs",
            "collect",
            "max_output_bytes",
            "after",
            "inputs_from",
        ] {
            assert!(!plain.contains(k), "{plain}");
        }
        // 1.0 JSON (no artifact fields) decodes with defaults.
        let r: TaskResult = serde_json::from_str(
            r#"{"job":1,"slot":0,"index":1,"attempt":1,"worker":"w","success":true,
                "exit_code":0,"duration_ms":1,"stdout_tail":"","stderr_tail":"","error":null}"#,
        )
        .unwrap();
        assert_eq!(r.outputs, None);
        let n: NodeInfo = serde_json::from_str(
            r#"{"name":"n","os":"o","arch":"a","cpus":1,"slots":1,"mem_mb":0,"tags":[]}"#,
        )
        .unwrap();
        assert!(n.features.is_empty() && !n.has_feature(features::ARTIFACTS));
        // Artifact fields round-trip.
        let mut j = spec(1, 2, 1);
        j.inputs = Some(Digest::of_bytes(b"m"));
        j.collect = vec!["out/*.png".into()];
        j.max_output_bytes = Some(10);
        let back: JobSpec = serde_json::from_str(&serde_json::to_string(&j).unwrap()).unwrap();
        assert_eq!(back, j);
        assert!(back.uses_artifacts());
        // The data hello has a stable shape.
        let h = serde_json::to_value(Msg::HelloData {
            version: PROTOCOL_VERSION,
            token: "t".into(),
            purpose: DataPurpose::Worker {
                worker_id: 3,
                session: "s".into(),
                lease: 9,
            },
        })
        .unwrap();
        assert_eq!(h["type"], "hello_data");
        assert_eq!(h["purpose"]["kind"], "worker");
        assert_eq!(h["purpose"]["lease"], 9);
    }

    #[test]
    fn hardware_details_are_optional_and_bounded() {
        // A 1.2 worker's NodeInfo (no cpu_model, GPUs without details).
        let mut n: NodeInfo = serde_json::from_value(serde_json::json!({
            "name": "n", "os": "linux", "arch": "x86_64", "cpus": 8, "slots": 8,
            "mem_mb": 0, "tags": [], "features": ["gpus"],
            "gpus": [{"index": 0, "name": "Tesla T4", "vram_mb": 15360, "kind": "cuda"}]
        }))
        .unwrap();
        assert_eq!(n.cpu_model, None);
        assert_eq!(n.gpus[0].driver, None);
        // Absent details are not sent, so the JSON stays as 1.2 sent it.
        let j = serde_json::to_string(&n).unwrap();
        assert!(
            !j.contains("cpu_model") && !j.contains("driver") && !j.contains("uuid"),
            "{j}"
        );
        // Claims from a 1.3 worker are bounded by the coordinator.
        n.cpu_model = Some("x".repeat(1000));
        n.gpus[0].driver = Some("é".repeat(100));
        n.sanitize_claims(8);
        n.sanitize_gpus();
        assert_eq!(n.cpu_model.as_ref().unwrap().len(), MAX_CPU_MODEL);
        let d = n.gpus[0].driver.as_ref().unwrap();
        assert!(d.len() <= MAX_GPU_DETAIL && d.chars().all(|c| c == 'é'));
    }

    #[test]
    fn gpu_fields_interoperate_with_1_1() {
        // A job without GPUs serialises exactly as 1.1 did.
        let plain = serde_json::to_string(&spec(1, 2, 1)).unwrap();
        assert!(
            !plain.contains("gpus") && !plain.contains("vram"),
            "{plain}"
        );
        let mut j = spec(1, 2, 1);
        j.gpus = 2;
        j.vram_mb = 16000;
        let back: JobSpec = serde_json::from_str(&serde_json::to_string(&j).unwrap()).unwrap();
        assert_eq!(back, j);
        // 1.1 JSON has no inventory and no assigned devices.
        let n: NodeInfo = serde_json::from_str(
            r#"{"name":"n","os":"o","arch":"a","cpus":1,"slots":1,"mem_mb":0,"tags":[]}"#,
        )
        .unwrap();
        assert!(n.gpus.is_empty());
        let v: WorkerView = serde_json::from_str(&format!(
            r#"{{"id":1,"info":{},"addr":"","busy_slots":0,"running":0,"completed":0,
                "failed":0,"connected_secs":0}}"#,
            serde_json::to_string(&n).unwrap()
        ))
        .unwrap();
        assert!(v.busy_gpus.is_empty());
    }

    #[test]
    fn gpu_inventory_is_sanitized() {
        let g = |index, name: &str| GpuInfo {
            index,
            name: name.into(),
            vram_mb: 1,
            kind: "cuda".into(),
            ..Default::default()
        };
        let mut n: NodeInfo = serde_json::from_str(
            r#"{"name":"n","os":"o","arch":"a","cpus":1,"slots":1,"mem_mb":0,"tags":[]}"#,
        )
        .unwrap();
        n.gpus = vec![g(0, "a"), g(1, "b")];
        // Without the feature the worker cannot expose a device to a task.
        assert!(n.usable_gpus().is_empty());
        n.sanitize_gpus();
        assert!(n.gpus.is_empty());

        n.features = vec![features::GPUS.into()];
        n.gpus = vec![g(0, "a"), g(0, "dup"), g(1, &"é".repeat(200))];
        n.gpus.extend((2..200).map(|i| g(i, "x")));
        n.sanitize_gpus();
        assert_eq!(n.gpus.len(), MAX_GPUS);
        assert_eq!(n.gpus[0].name, "a");
        assert_eq!(n.gpus[1].index, 1);
        assert!(n.gpus[1].name.len() <= MAX_GPU_NAME);
        assert_eq!(n.usable_gpus().len(), MAX_GPUS);
    }

    #[test]
    fn dependency_fields_roundtrip_and_default() {
        let mut j = spec(1, 2, 1);
        j.after = vec![5, 3];
        j.inputs_from = vec![3, 4];
        assert_eq!(j.dependencies(), vec![3, 4, 5]);
        assert!(j.uses_artifacts(), "inputs_from needs artifact workers");
        let back: JobSpec = serde_json::from_str(&serde_json::to_string(&j).unwrap()).unwrap();
        assert_eq!(back, j);
        // A stored 1.1 spec and a 1.1 coordinator's job view decode with
        // no dependencies.
        let old: JobSpec =
            serde_json::from_str(r#"{"name":"n","command":"c","start":1,"end":2}"#).unwrap();
        assert!(old.dependencies().is_empty() && !old.uses_artifacts());
        let v: JobView = serde_json::from_str(
            r#"{"id":1,"name":"n","total":1,"pending":0,"running":0,"succeeded":1,
                "failed":0,"elapsed_ms":5,"finished":true}"#,
        )
        .unwrap();
        assert!(v.depends_on.is_empty() && v.cancel_reason.is_none());
        assert!(features::ALL.contains(&features::DEPENDENCIES));
    }

    #[tokio::test]
    async fn chunks_roundtrip_and_cap() {
        let (mut a, mut b) = tokio::io::duplex(4 * MAX_CHUNK);
        write_chunk(&mut a, b"hello").await.unwrap();
        write_chunk(&mut a, &[]).await.unwrap();
        assert!(write_chunk(&mut a, &vec![0; MAX_CHUNK + 1]).await.is_err());
        let mut buf = Vec::new();
        assert!(read_chunk(&mut b, &mut buf).await.unwrap());
        assert_eq!(buf, b"hello");
        assert!(!read_chunk(&mut b, &mut buf).await.unwrap());
        a.write_u32((MAX_CHUNK + 1) as u32).await.unwrap();
        assert!(read_chunk(&mut b, &mut buf).await.is_err());
    }

    #[test]
    fn reserved_env_names() {
        for k in [
            "CMESH_ADMIN_TOKEN",
            "CMESH_",
            "cmesh_worker_token",
            "Cmesh_X",
        ] {
            assert!(is_reserved_env(k), "{k}");
        }
        for k in ["CMESH", "PATH", "MY_CMESH_X", "", "ÇMESH_X"] {
            assert!(!is_reserved_env(k), "{k}");
        }
    }

    #[test]
    fn render_substitutes_placeholders() {
        assert_eq!(spec(1, 1, 1).render(7, 42), "echo 42 of 7");
    }

    #[test]
    fn token_comparison() {
        assert!(token_eq("abc", "abc"));
        assert!(!token_eq("abc", "abd"));
        assert!(!token_eq("abc", "abcd"));
        assert_eq!(generate_token().len(), 32);
    }

    #[tokio::test]
    async fn frame_roundtrip_and_eof() {
        let (mut a, mut b) = tokio::io::duplex(1024);
        write_msg(&mut a, &Msg::Heartbeat { running: 3 })
            .await
            .unwrap();
        drop(a);
        match read_msg(&mut b).await.unwrap() {
            Some(Msg::Heartbeat { running }) => assert_eq!(running, 3),
            other => panic!("unexpected {other:?}"),
        }
        assert!(read_msg(&mut b).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn oversized_frame_is_rejected() {
        let (mut a, mut b) = tokio::io::duplex(64);
        tokio::spawn(async move {
            let _ = a.write_u32((MAX_FRAME + 1) as u32).await;
        });
        assert!(read_msg(&mut b).await.is_err());
    }
}
