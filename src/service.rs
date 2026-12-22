//! Worker side of services (1.3): a replica's port, its health checks and
//! the `ReplicaStatus` reports that tell the coordinator whether to list it
//! as an endpoint.
//!
//! The scheduler treats a replica like any task (placement, resources,
//! leases); what differs is here and in [`crate::scheduler`]: a replica that
//! exits is started again, and a replica that fails its health check
//! `failure_threshold` times in a row is killed, which is just another exit.

use std::future::Future;
use std::pin::Pin;
use std::process::Stdio;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};

use crate::env_guard::InheritedEnv;
use crate::protocol::{HealthCheck, Msg, Probe, ReplicaState, ServiceSpec, TaskResult, TaskSpec};
use crate::worker::{apply_task_env, shell};

/// Picks a free TCP port and gives it to the replica: `{port}` in its
/// command and `PORT` in its environment (`CMESH_PORT` is added when the
/// process starts). Another program could take the port before the
/// replica binds it; the replica then fails and restarts with a new one.
pub fn assign_port(task: &mut TaskSpec) -> std::io::Result<u16> {
    let port = std::net::TcpListener::bind(("0.0.0.0", 0))?
        .local_addr()?
        .port();
    task.command = task.command.replace("{port}", &port.to_string());
    task.env.retain(|(k, _)| k != "PORT");
    task.env.push(("PORT".into(), port.to_string()));
    Ok(port)
}

/// The port [`assign_port`] gave `task`, if any.
pub fn task_port(task: &TaskSpec) -> Option<&str> {
    task.service.as_ref().filter(|s| s.port)?;
    task.env
        .iter()
        .rev()
        .find(|(k, _)| k == "PORT")
        .map(|(_, v)| v.as_str())
}

type RunFuture =
    Pin<Box<dyn Future<Output = (TaskResult, Option<crate::worker::WorkspaceGuard>)> + Send>>;

/// Runs a replica (`run`) alongside its health checker, which reports the
/// replica's state to the coordinator and fires `kill` when the replica
/// keeps failing its checks. Returns when the replica exits.
pub(crate) async fn supervise(
    run: RunFuture,
    task: TaskSpec,
    svc: ServiceSpec,
    port: Option<u16>,
    inherit: InheritedEnv,
    out: mpsc::UnboundedSender<Msg>,
    kill: oneshot::Sender<String>,
) -> (TaskResult, Option<crate::worker::WorkspaceGuard>) {
    let mut run = run;
    let health = check_health(&task, &svc, port, &inherit, &out, kill);
    tokio::pin!(health);
    let mut health_done = false;
    loop {
        tokio::select! {
            r = &mut run => return r,
            _ = &mut health, if !health_done => health_done = true,
        }
    }
}

fn report(
    out: &mpsc::UnboundedSender<Msg>,
    task: &TaskSpec,
    state: ReplicaState,
    port: Option<u16>,
) {
    let _ = out.send(Msg::ReplicaStatus {
        job: task.job,
        slot: task.slot,
        lease: task.lease,
        state,
        port,
    });
}

/// The health state machine; see [`HealthCheck`]. Returns after a replica
/// without a check is reported ready, or after it fired `kill`.
async fn check_health(
    task: &TaskSpec,
    svc: &ServiceSpec,
    port: Option<u16>,
    inherit: &InheritedEnv,
    out: &mpsc::UnboundedSender<Msg>,
    kill: oneshot::Sender<String>,
) {
    let Some(h) = &svc.health else {
        report(out, task, ReplicaState::Ready, port);
        return;
    };
    report(out, task, ReplicaState::Starting, port);
    let started = Instant::now();
    let start_period = Duration::from_secs(h.start_period_secs);
    let interval = Duration::from_secs(h.interval_secs.max(1));
    let mut state = ReplicaState::Starting;
    let mut fails = 0u32;
    // While starting, check every second so a replica is listed as soon as
    // it is up; then at the configured interval.
    loop {
        let wait = if state == ReplicaState::Starting {
            interval.min(Duration::from_secs(1))
        } else {
            interval
        };
        tokio::time::sleep(wait).await;
        let result = tokio::time::timeout(
            Duration::from_secs(h.timeout_secs.max(1)),
            probe_once(h, task, port, inherit),
        )
        .await
        .unwrap_or_else(|_| Err(format!("no answer within {}s", h.timeout_secs)));
        match result {
            Ok(()) => {
                fails = 0;
                if state != ReplicaState::Ready {
                    state = ReplicaState::Ready;
                    report(out, task, state, port);
                }
            }
            Err(last_error) => {
                if state == ReplicaState::Starting && started.elapsed() < start_period {
                    continue;
                }
                fails += 1;
                if state == ReplicaState::Ready {
                    state = ReplicaState::Unhealthy;
                    report(out, task, state, port);
                }
                if fails >= h.failure_threshold.max(1) {
                    let _ = kill.send(format!(
                        "health check failed {fails} times in a row ({last_error}); restarting"
                    ));
                    return;
                }
            }
        }
    }
}

/// One health check. `Err` says why it failed.
async fn probe_once(
    h: &HealthCheck,
    task: &TaskSpec,
    port: Option<u16>,
    inherit: &InheritedEnv,
) -> Result<(), String> {
    match &h.probe {
        Probe::Tcp => {
            let port = port.ok_or("no port")?;
            TcpStream::connect(("127.0.0.1", port))
                .await
                .map(drop)
                .map_err(|e| format!("connect: {e}"))
        }
        Probe::Http { path } => {
            let port = port.ok_or("no port")?;
            http_ok(port, path).await
        }
        Probe::Exec { command } => {
            let mut cmd = shell(command);
            apply_task_env(&mut cmd, task, inherit);
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            let status = run_check(cmd).await?;
            if status.success() {
                Ok(())
            } else {
                Err(format!("check exited with {status}"))
            }
        }
    }
}

/// Runs an exec health check and ends its whole process tree, not just its
/// shell: when the check exits (a check is a probe, so nothing it starts may
/// outlive it), and when this future is dropped (check timeout, service
/// stop, replica exit, worker shutdown or lost connection all drop it).
///
/// This is ordinary process-tree cleanup, not isolation. A process that
/// leaves the check's process group on purpose (`setsid`, a daemonizing
/// double fork into a new session) is not tracked; containing that is the
/// broker's job. If the worker process itself is killed with SIGKILL on
/// Unix, nothing runs and the check's tree is left; on Windows the kernel
/// closes the Job Object and ends it.
#[cfg(unix)]
async fn run_check(mut cmd: tokio::process::Command) -> Result<std::process::ExitStatus, String> {
    // Its own process group, so the group id names exactly this check's tree.
    cmd.process_group(0);
    let mut child = cmd.spawn().map_err(|e| format!("cannot run check: {e}"))?;
    let pid = child.id().ok_or("check exited before it started")? as libc::pid_t;
    let group = std::sync::Arc::new(std::sync::Mutex::new(CheckGroup {
        pgid: pid,
        reaped: false,
    }));
    // Kills the group if this future is dropped before the check is reaped.
    let _guard = GroupGuard(group.clone());
    let (tx, rx) = oneshot::channel();
    // Detached, so the group is still ended and the leader reaped when this
    // future is dropped: the guard's SIGKILL makes the wait below return.
    tokio::spawn(async move {
        let exited = tokio::task::spawn_blocking(move || wait_exited_unreaped(pid)).await;
        let status = {
            let mut g = group.lock().unwrap_or_else(|e| e.into_inner());
            let status = match exited {
                Ok(Ok(())) => {
                    // The leader is a zombie, so the group id cannot have
                    // been reused: end everything left in the group, then
                    // reap the leader.
                    // SAFETY: killpg only sends a signal.
                    unsafe {
                        libc::killpg(g.pgid, libc::SIGKILL);
                    }
                    child.try_wait()
                }
                Ok(Err(e)) => Err(e),
                Err(e) => Err(std::io::Error::other(e)),
            };
            g.reaped = true;
            status
        };
        let _ = tx.send(status);
    });
    match rx.await {
        Ok(Ok(Some(status))) => Ok(status),
        Ok(Ok(None)) => Err("check exit status unavailable".into()),
        Ok(Err(e)) => Err(format!("waiting for check: {e}")),
        Err(_) => Err("check abandoned".into()),
    }
}

#[cfg(unix)]
struct CheckGroup {
    pgid: libc::pid_t,
    /// Set once the leader is reaped; from then on the group id may be
    /// reused by an unrelated process and must not be signalled.
    reaped: bool,
}

#[cfg(unix)]
struct GroupGuard(std::sync::Arc<std::sync::Mutex<CheckGroup>>);

#[cfg(unix)]
impl Drop for GroupGuard {
    fn drop(&mut self) {
        let g = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !g.reaped {
            // SAFETY: killpg only sends a signal; the leader is not yet
            // reaped, so the group id still names this check's group.
            unsafe {
                libc::killpg(g.pgid, libc::SIGKILL);
            }
        }
    }
}

/// Blocks until `pid` has exited, leaving it unreaped (`WNOWAIT`) so its
/// process group id stays reserved until the group has been killed.
#[cfg(unix)]
fn wait_exited_unreaped(pid: libc::pid_t) -> std::io::Result<()> {
    loop {
        // SAFETY: waitid writes only into `info`, which outlives the call.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let r = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOWAIT,
            )
        };
        if r == 0 {
            return Ok(());
        }
        let e = std::io::Error::last_os_error();
        if e.kind() != std::io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

/// Windows: the check runs in its own Job Object, which is always closed
/// when the check ends or this future is dropped, ending the whole tree.
#[cfg(windows)]
async fn run_check(mut cmd: tokio::process::Command) -> Result<std::process::ExitStatus, String> {
    let job = crate::winjob::Job::new().map_err(|e| format!("cannot create job object: {e}"))?;
    // Start suspended so nothing runs before it is in the job.
    cmd.creation_flags(crate::winjob::CREATE_SUSPENDED)
        .kill_on_drop(true);
    let mut child = cmd.spawn().map_err(|e| format!("cannot run check: {e}"))?;
    let _tree = match crate::worker::TreeGuard::confine(&child, job) {
        Ok(g) => g,
        Err(e) => {
            let _ = child.kill().await;
            return Err(format!("cannot confine check to a job object: {e}"));
        }
    };
    // `_tree` is never disarmed: dropping it closes the job and kills
    // whatever the check left running.
    child
        .wait()
        .await
        .map_err(|e| format!("waiting for check: {e}"))
}

#[cfg(not(any(unix, windows)))]
async fn run_check(mut cmd: tokio::process::Command) -> Result<std::process::ExitStatus, String> {
    cmd.kill_on_drop(true);
    cmd.status()
        .await
        .map_err(|e| format!("cannot run check: {e}"))
}

/// `GET path` on 127.0.0.1:port answers 2xx or 3xx. A minimal HTTP/1.1
/// client: the status line is all that matters.
async fn http_ok(port: u16, path: &str) -> Result<(), String> {
    let mut s = TcpStream::connect(("127.0.0.1", port))
        .await
        .map_err(|e| format!("connect: {e}"))?;
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUser-Agent: cmesh-health\r\nConnection: close\r\n\r\n"
    );
    s.write_all(req.as_bytes())
        .await
        .map_err(|e| format!("send: {e}"))?;
    let mut buf = [0u8; 64];
    let mut n = 0;
    while n < 12 {
        let m = s
            .read(&mut buf[n..])
            .await
            .map_err(|e| format!("read: {e}"))?;
        if m == 0 {
            break;
        }
        n += m;
    }
    let line = String::from_utf8_lossy(&buf[..n]);
    let code: u16 = line
        .strip_prefix("HTTP/1.")
        .and_then(|r| r.get(2..5))
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| {
            format!(
                "not an HTTP answer: {:?}",
                line.lines().next().unwrap_or("")
            )
        })?;
    if (200..400).contains(&code) {
        Ok(())
    } else {
        Err(format!("HTTP {code}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn http_probe_reads_the_status() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        tokio::spawn(async move {
            for answer in [
                "HTTP/1.1 200 OK\r\n\r\n",
                "HTTP/1.1 503 Busy\r\n\r\n",
                "nonsense",
            ] {
                let (mut c, _) = l.accept().await.unwrap();
                let mut b = [0u8; 256];
                let _ = c.read(&mut b).await;
                c.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        assert_eq!(http_ok(port, "/health").await, Ok(()));
        assert_eq!(http_ok(port, "/health").await, Err("HTTP 503".into()));
        assert!(http_ok(port, "/health")
            .await
            .unwrap_err()
            .contains("not an HTTP"));
    }

    #[test]
    fn ports_go_into_command_and_env() {
        let mut t = TaskSpec {
            job: 1,
            slot: 0,
            index: 0,
            attempt: 1,
            lease: 1,
            command: "serve --port {port}".into(),
            cpus: 1,
            timeout_secs: None,
            cwd: None,
            env: vec![("PORT".into(), "1".into())],
            inputs: None,
            collect: vec![],
            max_output_bytes: None,
            gpus: vec![],
            isolation: Default::default(),
            broker: None,
            service: Some(ServiceSpec {
                port: true,
                health: None,
                max_backoff_secs: 300,
            }),
        };
        let p = assign_port(&mut t).unwrap();
        assert_eq!(t.command, format!("serve --port {p}"));
        assert_eq!(task_port(&t), Some(p.to_string().as_str()));
        assert_eq!(t.env.iter().filter(|(k, _)| k == "PORT").count(), 1);
    }
}
