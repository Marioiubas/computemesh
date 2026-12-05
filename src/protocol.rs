//! Wire protocol: length-prefixed JSON frames over TCP.
//!
//! Every frame is a big-endian `u32` byte length followed by a JSON-encoded
//! [`Msg`]. JSON keeps the protocol debuggable (`tcpdump` shows readable
//! traffic) and the frame cap stops a peer from making us allocate unbounded
//! memory.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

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
        }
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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskView {
    pub slot: usize,
    pub index: i64,
    pub status: TaskStatus,
    pub attempts: u32,
    pub worker: Option<String>,
    pub last: Option<TaskResult>,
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

    // ---- client <-> coordinator -----------------------------------------
    Submit {
        job: JobSpec,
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
