//! The worker agent: connects to a coordinator, advertises its hardware, runs
//! assigned shell commands concurrently and reports results.

use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Result};
use std::collections::HashMap;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};
use tracing::{debug, info, warn};

use crate::protocol::{
    is_reserved_env, read_msg, send_msg, JobId, Lease, Msg, NodeInfo, TaskResult, TaskSpec,
    PROTOCOL_VERSION,
};
use crate::transport::{self, TransportError};
use crate::util::AbortOnDrop;

/// Bytes of stdout/stderr kept per task (the tail is what you want when a
/// render or test run fails).
pub const OUTPUT_TAIL: usize = 8 * 1024;

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub coordinator: String,
    /// Pinned `sha256:…` fingerprint of the coordinator's TLS certificate.
    pub fingerprint: String,
    /// Worker token (not the admin token).
    pub token: String,
    pub info: NodeInfo,
    pub heartbeat: Duration,
    /// Give up on the connection if the coordinator (which pings regularly)
    /// stays silent this long, killing in-flight tasks it has already
    /// reassigned elsewhere.
    pub idle_timeout: Duration,
    /// Keep reconnecting after the coordinator goes away.
    pub reconnect: bool,
}

impl WorkerConfig {
    pub fn new(
        coordinator: impl Into<String>,
        fingerprint: impl Into<String>,
        token: impl Into<String>,
        info: NodeInfo,
    ) -> Self {
        Self {
            coordinator: coordinator.into(),
            fingerprint: fingerprint.into(),
            token: token.into(),
            info,
            heartbeat: Duration::from_secs(3),
            idle_timeout: Duration::from_secs(20),
            reconnect: true,
        }
    }
}

enum SessionEnd {
    /// Connection dropped after a successful handshake.
    Lost,
    /// The coordinator refused us; retrying won't help.
    Rejected(String),
}

/// Runs the worker until rejected (or until the connection ends, when
/// `reconnect` is false).
pub async fn run(cfg: WorkerConfig) -> Result<()> {
    let mut backoff = Duration::from_millis(500);
    loop {
        match session(&cfg).await {
            Ok(SessionEnd::Rejected(reason)) => bail!("coordinator rejected worker: {reason}"),
            Ok(SessionEnd::Lost) => {
                warn!("lost connection to coordinator");
                backoff = Duration::from_millis(500);
            }
            Err(e) => debug!("connect to {} failed: {e:#}", cfg.coordinator),
        }
        if !cfg.reconnect {
            return Ok(());
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(10));
    }
}

async fn session(cfg: &WorkerConfig) -> Result<SessionEnd> {
    let tls = match transport::connect(&cfg.coordinator, &cfg.fingerprint).await {
        Ok(s) => s,
        Err(e) => {
            // Talking to the wrong machine is not a transient failure.
            if let Some(TransportError::FingerprintMismatch { .. }) = e.downcast_ref() {
                return Ok(SessionEnd::Rejected(format!("{e:#}")));
            }
            return Err(e);
        }
    };
    let (mut rd, mut wr) = tokio::io::split(tls);

    send_msg(
        &mut wr,
        &Msg::HelloWorker {
            version: PROTOCOL_VERSION,
            token: cfg.token.clone(),
            info: cfg.info.clone(),
        },
    )
    .await?;
    let id = match tokio::time::timeout(Duration::from_secs(10), read_msg(&mut rd)).await {
        Ok(Ok(Some(Msg::Welcome { id, .. }))) => id,
        Ok(Ok(Some(Msg::Rejected { reason }))) => return Ok(SessionEnd::Rejected(reason)),
        Ok(other) => return Err(anyhow!("unexpected handshake reply: {other:?}")),
        Err(_) => return Err(anyhow!("coordinator did not answer the handshake")),
    };
    info!(
        id,
        coordinator = %cfg.coordinator,
        slots = cfg.info.slots,
        "connected to coordinator"
    );

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Msg>();
    let _writer = AbortOnDrop(tokio::spawn(async move {
        while let Some(m) = out_rx.recv().await {
            if send_msg(&mut wr, &m).await.is_err() {
                break;
            }
        }
    }));
    let (in_tx, mut in_rx) = mpsc::channel::<Msg>(64);
    let _reader = AbortOnDrop(tokio::spawn(async move {
        while let Ok(Some(m)) = read_msg(&mut rd).await {
            if in_tx.send(m).await.is_err() {
                break;
            }
        }
    }));

    // Dropping the JoinSet aborts the task futures, and the process-tree
    // guard then kills the child processes, so a lost connection never leaves
    // orphans running work the coordinator has already handed to someone else.
    let mut running: JoinSet<TaskResult> = JoinSet::new();
    let mut handles: HashMap<(JobId, usize, Lease), (AbortHandle, TaskSpec)> = HashMap::new();
    let mut heartbeat = tokio::time::interval(cfg.heartbeat);
    let name = cfg.info.name.clone();
    let mut last_inbound = Instant::now();

    loop {
        tokio::select! {
            m = in_rx.recv() => match m.inspect(|_| last_inbound = Instant::now()) {
                Some(Msg::Assign { task }) => {
                    debug!(job = task.job, index = task.index, attempt = task.attempt, lease = task.lease, "running task");
                    let key = (task.job, task.slot, task.lease);
                    let h = running.spawn(run_task(task.clone(), name.clone()));
                    handles.insert(key, (h, task));
                }
                Some(Msg::Abort { job, slot, lease }) => {
                    // Kill the process tree and report it, so the coordinator
                    // can release the task's reserved slots and memory.
                    if let Some((h, task)) = handles.remove(&(job, slot, lease)) {
                        h.abort();
                        info!(job, index = task.index, "task aborted (job cancelled)");
                        let mut r = TaskResult::for_task(&task, name.clone());
                        r.error = Some("cancelled".into());
                        if out_tx.send(Msg::TaskDone { result: r }).is_err() {
                            break;
                        }
                    }
                }
                Some(_) => {} // coordinator pings
                None => break,
            },
            Some(done) = running.join_next(), if !running.is_empty() => {
                // Err means the task was aborted; its result was already sent.
                if let Ok(result) = done {
                    if handles.remove(&(result.job, result.slot, result.lease)).is_none() {
                        continue; // aborted after it finished; already reported
                    }
                    if result.success {
                        debug!(job = result.job, index = result.index, ms = result.duration_ms, "task ok");
                    } else {
                        warn!(job = result.job, index = result.index, code = ?result.exit_code, err = ?result.error, "task failed");
                    }
                    if out_tx.send(Msg::TaskDone { result }).is_err() {
                        break;
                    }
                }
            },
            _ = heartbeat.tick() => {
                if last_inbound.elapsed() > cfg.idle_timeout {
                    warn!("coordinator silent for {:?}, reconnecting", cfg.idle_timeout);
                    break;
                }
                if out_tx.send(Msg::Heartbeat { running: running.len() as u32 }).is_err() {
                    break;
                }
            }
        }
    }

    running.shutdown().await;
    Ok(SessionEnd::Lost)
}

fn shell(command: &str) -> Command {
    #[cfg(windows)]
    {
        // Pass the command to cmd verbatim. Rust's default argument quoting
        // targets the MSVC runtime (`\"`), which cmd.exe does not understand,
        // so commands containing double quotes were mangled. With `/S /C
        // "<command>"` cmd strips exactly the outer pair of quotes and runs
        // the rest as written. `/D` skips AutoRun registry hooks.
        let mut c = Command::new("cmd");
        c.args(["/D", "/S", "/C"]).raw_arg(format!("\"{command}\""));
        c
    }
    #[cfg(not(windows))]
    {
        let mut c = Command::new("sh");
        c.arg("-c").arg(command);
        c
    }
}

/// Reads a stream to the end, keeping only the last `OUTPUT_TAIL` bytes so a
/// chatty task can't exhaust the worker's memory.
async fn read_tail<R: AsyncRead + Unpin>(mut r: R) -> String {
    let mut keep: Vec<u8> = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match r.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                keep.extend_from_slice(&buf[..n]);
                if keep.len() > OUTPUT_TAIL * 2 {
                    keep.drain(..keep.len() - OUTPUT_TAIL);
                }
            }
        }
    }
    if keep.len() > OUTPUT_TAIL {
        keep.drain(..keep.len() - OUTPUT_TAIL);
    }
    String::from_utf8_lossy(&keep).into_owned()
}

/// Sets a task's environment: the worker's own environment **minus every
/// `CMESH_*` variable** (so `CMESH_WORKER_TOKEN`, `CMESH_ADMIN_TOKEN` and
/// friends never reach a task), then the job's `env` (minus any `CMESH_*`
/// key, which a 1.0.1 coordinator already rejects at submit), then the four
/// variables ComputeMesh sets deliberately.
fn apply_task_env(cmd: &mut Command, task: &TaskSpec) {
    for (k, _) in std::env::vars_os() {
        // Lossy is fine: only the ASCII prefix matters.
        if is_reserved_env(&k.to_string_lossy()) {
            cmd.env_remove(&k);
        }
    }
    for (k, v) in &task.env {
        if is_reserved_env(k) {
            warn!(job = task.job, key = %k, "ignoring reserved variable in job env");
        } else {
            cmd.env(k, v);
        }
    }
    cmd.env("CMESH_JOB", task.job.to_string())
        .env("CMESH_TASK_INDEX", task.index.to_string())
        .env("CMESH_ATTEMPT", task.attempt.to_string())
        .env("CMESH_CPUS", task.cpus.to_string());
}

pub async fn run_task(task: TaskSpec, worker: String) -> TaskResult {
    let start = Instant::now();
    let mut result = TaskResult::for_task(&task, worker);

    let mut cmd = shell(&task.command);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_task_env(&mut cmd, &task);
    if let Some(dir) = &task.cwd {
        cmd.current_dir(dir);
    }

    // Each task gets its own process group (Unix) or Job Object (Windows) so
    // a timeout, abort or lost connection kills everything the command
    // started (e.g. `sh -c "blender ..."`), not just the shell.
    #[cfg(unix)]
    cmd.process_group(0);
    // Windows: start suspended so the shell cannot create a process before
    // it is in the job; `TreeGuard::confine` assigns it, then resumes it.
    #[cfg(windows)]
    let job = match crate::winjob::Job::new() {
        Ok(j) => j,
        Err(e) => {
            result.error = Some(format!("failed to start: cannot create job object: {e}"));
            result.duration_ms = start.elapsed().as_millis() as u64;
            return result;
        }
    };
    #[cfg(windows)]
    cmd.creation_flags(crate::winjob::CREATE_SUSPENDED);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            result.error = Some(format!("failed to start: {e}"));
            result.duration_ms = start.elapsed().as_millis() as u64;
            return result;
        }
    };
    #[cfg(not(windows))]
    let mut group = TreeGuard::new(child.id());
    #[cfg(windows)]
    let mut group = match TreeGuard::confine(&child, job) {
        Ok(g) => g,
        Err(e) => {
            // Never run a task unconfined: its descendants could not be
            // killed. If assignment worked, dropping the guard already
            // killed it; otherwise kill the (still suspended) shell here.
            let _ = child.kill().await;
            result.error = Some(format!(
                "failed to start: cannot confine task to a job object: {e}"
            ));
            result.duration_ms = start.elapsed().as_millis() as u64;
            return result;
        }
    };
    let stdout = child.stdout.take().expect("piped");
    let stderr = child.stderr.take().expect("piped");

    let work = async {
        let (status, out, err) = tokio::join!(child.wait(), read_tail(stdout), read_tail(stderr));
        (status, out, err)
    };
    let outcome = match task.timeout_secs {
        Some(s) => tokio::time::timeout(Duration::from_secs(s), work)
            .await
            .ok(),
        None => Some(work.await),
    };

    match outcome {
        Some((status, out, err)) => {
            group.disarm();
            result.stdout_tail = out;
            result.stderr_tail = err;
            match status {
                Ok(s) => {
                    result.exit_code = s.code();
                    result.success = s.success();
                    if s.code().is_none() {
                        result.error = Some("terminated by signal".into());
                    }
                }
                Err(e) => result.error = Some(format!("wait failed: {e}")),
            }
        }
        None => {
            drop(group);
            let _ = child.kill().await;
            result.error = Some(format!(
                "timed out after {}s",
                task.timeout_secs.unwrap_or(0)
            ));
        }
    }
    result.duration_ms = start.elapsed().as_millis() as u64;
    result
}

/// Kills a task's whole process tree when dropped (timeout, abort, lost
/// connection), unless disarmed after the task exited normally.
///
/// Unix: the task's process group, killed with `killpg(SIGKILL)`.
/// Windows: the task's Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`),
/// killed by closing its handle; the kernel also closes it if the worker
/// process dies.
///
/// After a normal exit the guard is disarmed on both platforms, so
/// background processes a task deliberately leaves running survive it.
/// Killing them would change the documented 1.0 failure semantics, and on
/// Unix the group leader has already been reaped, so a late `killpg` could
/// in principle hit a reused process group id.
struct TreeGuard {
    #[cfg(unix)]
    pgid: Option<u32>,
    #[cfg(windows)]
    job: Option<crate::winjob::Job>,
}

impl TreeGuard {
    #[cfg(not(windows))]
    fn new(pid: Option<u32>) -> Self {
        #[cfg(not(unix))]
        let _ = pid;
        Self {
            #[cfg(unix)]
            pgid: pid,
        }
    }

    /// Puts a child spawned with `CREATE_SUSPENDED` in `job`, then lets it
    /// run. On error the child is still suspended or already killed (the
    /// guard is dropped, closing the job), never running unconfined.
    #[cfg(windows)]
    fn confine(child: &tokio::process::Child, job: crate::winjob::Job) -> std::io::Result<Self> {
        let not_running = || std::io::Error::other("process exited before it was resumed");
        let handle = child.raw_handle().ok_or_else(not_running)?;
        let pid = child.id().ok_or_else(not_running)?;
        job.assign(handle)?;
        // From here on, dropping the guard (also on the error path below)
        // kills the child through the job.
        let guard = Self { job: Some(job) };
        crate::winjob::resume_process(pid)?;
        Ok(guard)
    }

    fn disarm(&mut self) {
        #[cfg(unix)]
        {
            self.pgid = None;
        }
        #[cfg(windows)]
        if let Some(job) = self.job.take() {
            job.release();
        }
    }
}

impl Drop for TreeGuard {
    fn drop(&mut self) {
        // Windows: dropping the `job` field closes the handle, which kills
        // the tree. Nothing else to do here.
        #[cfg(unix)]
        if let Some(pid) = self.pgid.take() {
            // SAFETY: killpg only sends a signal; a stale pgid is harmless
            // (ESRCH) and the guard is disarmed once the task exits normally.
            unsafe {
                libc::killpg(pid as libc::pid_t, libc::SIGKILL);
            }
        }
    }
}

/// Detects this machine's hardware. `slots` defaults to the logical CPU count.
pub fn detect_node_info(name: Option<String>, slots: Option<u32>, tags: Vec<String>) -> NodeInfo {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1);
    NodeInfo {
        name: name.unwrap_or_else(hostname),
        os: std::env::consts::OS.into(),
        arch: std::env::consts::ARCH.into(),
        cpus,
        slots: slots.unwrap_or(cpus).max(1),
        mem_mb: total_memory_mb().unwrap_or(0),
        tags,
    }
}

fn hostname() -> String {
    for var in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(h) = std::env::var(var) {
            if !h.is_empty() {
                return h;
            }
        }
    }
    std::process::Command::new("hostname")
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "worker".into())
}

fn total_memory_mb() -> Option<u64> {
    if cfg!(target_os = "linux") {
        let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
        let line = meminfo.lines().find(|l| l.starts_with("MemTotal:"))?;
        let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
        return Some(kb / 1024);
    }
    if cfg!(target_os = "macos") {
        let out = std::process::Command::new("sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            .ok()?;
        let bytes: u64 = String::from_utf8(out.stdout).ok()?.trim().parse().ok()?;
        return Some(bytes / (1024 * 1024));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(cmd: &str, timeout: Option<u64>) -> TaskSpec {
        TaskSpec {
            job: 1,
            slot: 0,
            index: 7,
            attempt: 1,
            lease: 1,
            command: cmd.into(),
            cpus: 1,
            timeout_secs: timeout,
            cwd: None,
            env: vec![("GREETING".into(), "hi".into())],
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn captures_output_env_and_exit_code() {
        let r = run_task(
            task(
                "echo $GREETING $CMESH_TASK_INDEX; echo oops >&2; exit 3",
                None,
            ),
            "w".into(),
        )
        .await;
        assert!(!r.success);
        assert_eq!(r.exit_code, Some(3));
        assert_eq!(r.stdout_tail.trim(), "hi 7");
        assert_eq!(r.stderr_tail.trim(), "oops");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_kills_task() {
        let t0 = Instant::now();
        let r = run_task(task("sleep 30", Some(1)), "w".into()).await;
        assert!(!r.success);
        assert!(r.error.unwrap().contains("timed out"));
        assert!(t0.elapsed() < Duration::from_secs(5));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn output_is_truncated_to_tail() {
        let r = run_task(
            task("yes abcdefgh | head -c 200000; echo END", None),
            "w".into(),
        )
        .await;
        assert!(r.success);
        assert!(r.stdout_tail.len() <= OUTPUT_TAIL);
        assert!(r.stdout_tail.trim_end().ends_with("END"));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_captures_output_env_and_exit_code() {
        // Runs suspended, is assigned to a job and resumed: the whole
        // `confine` path, plus the `release` path on normal exit.
        let r = run_task(
            task(
                "echo %GREETING% %CMESH_TASK_INDEX%& echo oops 1>&2& exit /b 3",
                None,
            ),
            "w".into(),
        )
        .await;
        assert_eq!(r.error, None);
        assert!(!r.success);
        assert_eq!(r.exit_code, Some(3));
        assert_eq!(r.stdout_tail.trim(), "hi 7");
        assert_eq!(r.stderr_tail.trim(), "oops");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_double_quotes_reach_cmd_intact() {
        // Regression: default MSVC-style escaping turned `"` into `\"`, which
        // cmd.exe passes through literally.
        let r = run_task(
            task(r#"echo "a b" & if "x y"=="x y" (echo same)"#, None),
            "w".into(),
        )
        .await;
        assert_eq!(r.error, None, "{:?}", r.stderr_tail);
        assert!(r.success, "stderr: {}", r.stderr_tail);
        let out: Vec<&str> = r.stdout_tail.lines().map(str::trim).collect();
        assert_eq!(out, ["\"a b\"", "same"]);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_timeout_kills_task() {
        let t0 = Instant::now();
        let r = run_task(task("ping -n 30 127.0.0.1 >nul", Some(1)), "w".into()).await;
        assert!(!r.success);
        assert!(r.error.unwrap().contains("timed out"));
        assert!(t0.elapsed() < Duration::from_secs(10));
    }

    const ENV_CHILD: &str = "CMESH_TEST_ENV_SCRUB_CHILD";

    /// Child half of `tasks_never_see_worker_credentials`: runs a task that
    /// dumps its environment, with the secrets set in *this* process's
    /// environment (as `cmesh worker` started from a shell that exported
    /// them would have). Does nothing in a normal test run.
    #[tokio::test]
    async fn env_scrub_child_helper() {
        if std::env::var_os(ENV_CHILD).is_none() {
            return;
        }
        // Filtered so the dump fits in the 8 KiB output tail.
        let dump = if cfg!(windows) {
            r#"set | findstr /I "CMESH UNRELATED GREETING SECRET INJECTED 10.0.0.1""#
        } else {
            r"env | grep -i -E 'cmesh|unrelated|greeting|secret|injected|10\.0\.0\.1'"
        };
        let mut t = task(dump, Some(30));
        t.env = vec![
            ("CMESH_ADMIN_TOKEN".into(), "a_injected_by_job".into()),
            ("cmesh_worker_token".into(), "w_injected_by_job".into()),
            ("CMESH_JOB".into(), "999".into()),
            ("GREETING".into(), "hi".into()),
        ];
        let r = run_task(t, "w".into()).await;
        assert!(r.success, "{r:?}");
        print!("BEGIN-ENV\n{}\nEND-ENV", r.stdout_tail);
    }

    #[test]
    fn tasks_never_see_worker_credentials() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "worker::tests::env_scrub_child_helper",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ENV_CHILD, "1")
            .env("CMESH_WORKER_TOKEN", "w_secret_worker_token")
            .env("CMESH_ADMIN_TOKEN", "a_secret_admin_token")
            .env("CMESH_FINGERPRINT", "sha256:secretfp")
            .env("CMESH_COORDINATOR", "10.0.0.1:7878")
            .env("CMESH_SOMETHING_NEW", "x")
            .env("UNRELATED_VAR", "kept")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success(), "child failed: {stdout}");
        let env = stdout
            .split("BEGIN-ENV\n")
            .nth(1)
            .and_then(|s| s.split("\nEND-ENV").next())
            .unwrap_or_else(|| panic!("no env dump in {stdout}"));
        for secret in [
            "w_secret_worker_token",
            "a_secret_admin_token",
            "secretfp",
            "10.0.0.1",
            "CMESH_SOMETHING_NEW",
            "CMESH_WORKER_TOKEN",
            "CMESH_ADMIN_TOKEN",
            "injected_by_job",
        ] {
            assert!(
                !env.contains(secret),
                "{secret} leaked into the task:\n{env}"
            );
        }
        let has = |line: &str| env.lines().any(|l| l.trim_end() == line);
        assert!(has("UNRELATED_VAR=kept"), "{env}");
        assert!(has("GREETING=hi"), "{env}");
        // The variables ComputeMesh sets on purpose are still there, and a
        // job cannot override them.
        for v in [
            "CMESH_JOB=1",
            "CMESH_TASK_INDEX=7",
            "CMESH_ATTEMPT=1",
            "CMESH_CPUS=1",
        ] {
            assert!(has(v), "{v} missing:\n{env}");
        }
    }

    #[test]
    fn detects_hardware() {
        let n = detect_node_info(Some("x".into()), None, vec!["gpu".into()]);
        assert_eq!(n.name, "x");
        assert!(n.cpus >= 1 && n.slots == n.cpus);
        assert_eq!(n.tags, vec!["gpu".to_string()]);
    }
}
