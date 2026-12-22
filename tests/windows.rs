//! Windows end-to-end tests: real coordinator, real worker, real `cmd` and
//! PowerShell processes. They mirror the process-tree tests of
//! `tests/mesh.rs` and check that a task's Job Object takes its whole tree
//! down on timeout, cancel and worker disconnect.
//!
//! Commands avoid double quotes: the worker passes the command to `cmd /C`
//! as one argument, and PowerShell scripts go through `-EncodedCommand`, so
//! no quoting rules are involved.
#![cfg(windows)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig, Credentials};
use computemesh::protocol::{JobId, JobSpec, JobView, NodeInfo, TaskView};
use computemesh::worker::{self, WorkerConfig};
use tokio::task::JoinHandle;

struct Mesh {
    addr: SocketAddr,
    fp: String,
    creds: Credentials,
    dir: PathBuf,
    _tmp: tempfile::TempDir,
    _handle: JoinHandle<anyhow::Result<()>>,
}

async fn coordinator() -> Mesh {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().to_path_buf();
    let mut cfg = CoordinatorConfig::new(&dir);
    cfg.heartbeat_timeout = Duration::from_secs(5);
    let c = Coordinator::bind("127.0.0.1:0", cfg).await.unwrap();
    Mesh {
        addr: c.local_addr(),
        fp: c.fingerprint().to_string(),
        creds: c.credentials().clone(),
        dir,
        _tmp: tmp,
        _handle: tokio::spawn(c.run()),
    }
}

fn node(name: &str, slots: u32) -> NodeInfo {
    NodeInfo {
        name: name.into(),
        os: "test".into(),
        arch: "test".into(),
        cpus: slots,
        slots,
        mem_mb: 4096,
        tags: vec![],
        features: vec![],
        gpus: vec![],
        cpu_model: None,
        broker: None,
    }
}

fn spawn_worker(m: &Mesh, info: NodeInfo) -> JoinHandle<anyhow::Result<()>> {
    let mut cfg = WorkerConfig::new(m.addr.to_string(), &m.fp, &m.creds.worker_token, info);
    cfg.heartbeat = Duration::from_millis(100);
    tokio::spawn(worker::run(cfg))
}

fn job(command: &str, n: i64) -> JobSpec {
    JobSpec {
        name: "test".into(),
        command: command.into(),
        start: 1,
        end: n,
        step: 1,
        cpus: 1,
        min_mem_mb: 0,
        mem_mb: 0,
        require_tags: vec![],
        max_attempts: 1,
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

async fn client(m: &Mesh) -> Client {
    Client::connect(&m.addr.to_string(), &m.fp, &m.creds.admin_token)
        .await
        .unwrap()
}

async fn wait_for_workers(c: &mut Client, n: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.status().await.unwrap().0.len() < n {
        assert!(Instant::now() < deadline, "workers never connected");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_done(c: &mut Client, id: JobId, limit: Duration) -> (JobView, Vec<TaskView>) {
    let deadline = Instant::now() + limit;
    loop {
        let (job, tasks, _) = c.job_tasks(id, false, true, None).await.unwrap();
        if job.finished {
            return (job, tasks);
        }
        assert!(
            Instant::now() < deadline,
            "job did not finish in time: {job:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Standard base64 (RFC 4648, padded), enough for `-EncodedCommand`.
fn base64(data: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(A[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// A `powershell` command line running `script`, with no quotes or spaces
/// inside the encoded part.
fn powershell(script: &str) -> String {
    let utf16: Vec<u8> = script.encode_utf16().flat_map(u16::to_le_bytes).collect();
    format!(
        "powershell -NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -EncodedCommand {}",
        base64(&utf16)
    )
}

fn ps_quote(p: &Path) -> String {
    format!("'{}'", p.display().to_string().replace('\'', "''"))
}

/// A task command that starts a *grandchild* (cmd -> powershell ->
/// powershell) which rewrites `dir\hb-<task index>` every 200 ms forever,
/// while the task itself sleeps. If any process of the tree survives, the
/// heartbeat file keeps coming back.
fn heartbeat_tree(dir: &Path) -> String {
    let grandchild = format!(
        "while ($true) {{ Set-Content -LiteralPath (Join-Path {} ('hb-' + $env:CMESH_TASK_INDEX)) \
         -Value (Get-Date).Ticks -ErrorAction SilentlyContinue; Start-Sleep -Milliseconds 200 }}",
        ps_quote(dir)
    );
    let utf16: Vec<u8> = grandchild
        .encode_utf16()
        .flat_map(u16::to_le_bytes)
        .collect();
    let child = format!(
        "Start-Process -NoNewWindow -FilePath powershell -ArgumentList \
         '-NoLogo','-NoProfile','-NonInteractive','-EncodedCommand','{}'; Start-Sleep -Seconds 300",
        base64(&utf16)
    );
    powershell(&child)
}

fn heartbeats(dir: &Path, n: usize) -> Vec<PathBuf> {
    (1..=n).map(|i| dir.join(format!("hb-{i}"))).collect()
}

/// Waits until every heartbeat file exists, i.e. every grandchild runs.
async fn wait_for_files(files: &[PathBuf], limit: Duration) {
    let deadline = Instant::now() + limit;
    while !files.iter().all(|f| f.exists()) {
        assert!(
            Instant::now() < deadline,
            "grandchild processes never started: {files:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Asserts that nothing rewrites the heartbeat files any more: deletes them
/// (retrying while a dying writer may still hold one open), then checks that
/// none reappears.
async fn assert_tree_dead(files: &[PathBuf]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut left = 0;
        for f in files {
            if f.exists() && std::fs::remove_file(f).is_err() {
                left += 1;
            }
        }
        if left == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "heartbeat files still in use");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(2000)).await;
    let back: Vec<_> = files.iter().filter(|f| f.exists()).collect();
    if !back.is_empty() {
        // Diagnostic branch only (Chronos EXP-0061): before failing, measure
        // how long the writer keeps going. Delete the files every 100 ms and
        // take the writer as gone once none has come back for 3 s (it
        // rewrites every 200 ms), giving up after 60 s.
        let t0 = Instant::now();
        let mut last_seen = t0;
        while t0.elapsed() < Duration::from_secs(60) && last_seen.elapsed() < Duration::from_secs(3)
        {
            for f in files {
                if f.exists() {
                    last_seen = Instant::now();
                    let _ = std::fs::remove_file(f);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let stopped = last_seen.elapsed() >= Duration::from_secs(3);
        println!(
            "DIAG survived files={back:?} writer_last_seen_ms_after_2s_check={} writer_stopped={stopped}",
            last_seen.duration_since(t0).as_millis()
        );
    }
    assert!(back.is_empty(), "grandchild processes survived: {back:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn normal_task_captures_output_and_exit_code() {
    let m = coordinator().await;
    let _w = spawn_worker(&m, node("w", 2));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    let mut j = job(
        "echo out-%CMESH_TASK_INDEX%-%GREETING%& echo oops 1>&2& exit /b 3",
        2,
    );
    j.env = vec![("GREETING".into(), "hi".into())];
    let (id, _) = c.submit(j).await.unwrap();
    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(20)).await;
    assert_eq!(v.failed, 2, "{v:?}");
    for t in &tasks {
        let r = t.last.as_ref().unwrap();
        assert_eq!(r.exit_code, Some(3), "{r:?}");
        assert_eq!(r.stdout_tail.trim(), format!("out-{}-hi", t.index));
        assert_eq!(r.stderr_tail.trim(), "oops");
        assert!(r.error.is_none(), "{r:?}");
    }

    let (id, _) = c.submit(job("echo ok-{i}", 3)).await.unwrap();
    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(20)).await;
    assert_eq!(v.succeeded, 3, "{v:?}");
    for t in &tasks {
        let r = t.last.as_ref().unwrap();
        assert_eq!(r.exit_code, Some(0));
        assert_eq!(r.stdout_tail.trim(), format!("ok-{}", t.index));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn timeout_kills_the_whole_process_tree() {
    let m = coordinator().await;
    let _w = spawn_worker(&m, node("w", 1));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    let mut j = job(&heartbeat_tree(&m.dir), 1);
    // Long enough for two PowerShell start-ups on a slow CI machine.
    j.timeout_secs = Some(20);
    let (id, _) = c.submit(j).await.unwrap();
    let files = heartbeats(&m.dir, 1);
    wait_for_files(&files, Duration::from_secs(19)).await;

    let (v, tasks) = wait_done(&mut c, id, Duration::from_secs(40)).await;
    assert_eq!(v.failed, 1, "{v:?}");
    let err = tasks[0].last.as_ref().unwrap().error.clone().unwrap();
    assert!(err.contains("timed out"), "{err}");
    assert_tree_dead(&files).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_kills_running_process_trees() {
    let m = coordinator().await;
    let _w = spawn_worker(&m, node("w", 2));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    let (id, _) = c.submit(job(&heartbeat_tree(&m.dir), 2)).await.unwrap();
    let files = heartbeats(&m.dir, 2);
    wait_for_files(&files, Duration::from_secs(30)).await;

    c.cancel(id).await.unwrap();
    let (v, _) = wait_done(&mut c, id, Duration::from_secs(10)).await;
    assert_eq!(v.cancelled, 2, "{v:?}");
    assert_tree_dead(&files).await;

    // The slots were released: the next job runs right away.
    let (id2, _) = c.submit(job("echo next", 2)).await.unwrap();
    let (v2, _) = wait_done(&mut c, id2, Duration::from_secs(10)).await;
    assert_eq!(v2.succeeded, 2, "{v2:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_disconnect_kills_running_process_trees() {
    let m = coordinator().await;
    let doomed = spawn_worker(&m, node("doomed", 2));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;

    let (_, _) = c.submit(job(&heartbeat_tree(&m.dir), 2)).await.unwrap();
    let files = heartbeats(&m.dir, 2);
    wait_for_files(&files, Duration::from_secs(30)).await;

    // The worker's session ends (as on a lost connection): its task futures
    // are dropped, which closes their job handles.
    doomed.abort();
    assert_tree_dead(&files).await;
}

/// Windows has no broker backend: a worker told to use one refuses to start
/// rather than run broker work (or anything) without the isolation the
/// operator asked for. Native execution is never a fallback.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_with_a_broker_refuses_to_start_on_windows() {
    let tmp = tempfile::tempdir().unwrap();
    let broker = tmp.path().join("broker.exe");
    std::fs::write(&broker, b"not a broker").unwrap();
    let info = NodeInfo {
        name: "win-broker".into(),
        os: "windows".into(),
        arch: "x86_64".into(),
        cpus: 1,
        slots: 1,
        mem_mb: 0,
        tags: vec![],
        features: vec![],
        gpus: vec![],
        cpu_model: None,
        broker: None,
    };
    let mut cfg = WorkerConfig::new("127.0.0.1:9", "0".repeat(64), "t".repeat(32), info);
    cfg.state_dir = Some(tmp.path().join("state"));
    cfg.broker = Some(broker);
    let r = tokio::time::timeout(Duration::from_secs(20), worker::run(cfg))
        .await
        .expect("the worker must refuse to start, not keep retrying");
    let e = format!(
        "{:#}",
        r.expect_err("a Windows worker started with --broker")
    );
    assert!(e.contains("not available on this OS"), "{e}");
}

/// Writes `body` to `<dir>/<name>.ps1` and returns a short command running it.
/// Health checks are limited to 1024 bytes, too little for encoded scripts.
/// The temporary directory has no spaces on the CI runners.
fn ps_file(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(format!("{name}.ps1"));
    std::fs::write(&path, body).unwrap();
    format!(
        "powershell -NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -File {}",
        path.display()
    )
}

/// A PowerShell `Start-Process` line that starts a grandchild (a script
/// file) rewriting `file` every 200 ms forever (see [`heartbeat_tree`]).
fn start_heartbeat(dir: &Path, name: &str, file: &Path) -> String {
    let script = dir.join(format!("{name}.ps1"));
    std::fs::write(
        &script,
        format!(
            "while ($true) {{ Set-Content -LiteralPath {} -Value (Get-Date).Ticks \
             -ErrorAction SilentlyContinue; Start-Sleep -Milliseconds 200 }}",
            ps_quote(file)
        ),
    )
    .unwrap();
    format!(
        "Start-Process -NoNewWindow -FilePath powershell -ArgumentList \
         '-NoLogo','-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File',{}",
        ps_quote(&script)
    )
}

fn exec_service(check: String, timeout_secs: u64) -> JobSpec {
    JobSpec {
        max_attempts: 1,
        service: Some(computemesh::protocol::ServiceSpec {
            port: false,
            health: Some(computemesh::protocol::HealthCheck {
                probe: computemesh::protocol::Probe::Exec { command: check },
                interval_secs: 1,
                timeout_secs,
                failure_threshold: 1000,
                start_period_secs: 0,
            }),
            max_backoff_secs: 1,
        }),
        ..job(&powershell("Start-Sleep -Seconds 300"), 1)
    }
}

/// CM13-01 on Windows: an exec health check runs in its own Job Object,
/// which is closed when the check exits and when the service is stopped
/// while a check runs, ending everything the check started.
#[tokio::test(flavor = "multi_thread")]
async fn health_check_processes_do_not_outlive_their_check() {
    let m = coordinator().await;
    let _w = spawn_worker(&m, node("w", 4));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;
    let d = m.dir.as_path();

    // A check that starts a grandchild once, waits for it to run, and exits 0.
    let once = d.join("once");
    let hb1 = d.join("hb-check-exited");
    let exited = d.join("check-exited");
    let check = ps_file(
        d,
        "check-exits",
        &format!(
            "if (Test-Path -LiteralPath {o}) {{ exit 0 }}\n\
             New-Item -ItemType File -Path {o} | Out-Null\n{start}\nStart-Sleep -Seconds 4\n\
             New-Item -ItemType File -Path {e} | Out-Null\nexit 0\n",
            o = ps_quote(&once),
            e = ps_quote(&exited),
            start = start_heartbeat(d, "hb1", &hb1)
        ),
    );
    let (s1, _) = c.submit(exec_service(check, 60)).await.unwrap();
    wait_for_files(std::slice::from_ref(&hb1), Duration::from_secs(30)).await;
    // The grandchild may run until the check itself exits; only then must
    // it be gone.
    wait_for_files(std::slice::from_ref(&exited), Duration::from_secs(30)).await;
    assert_tree_dead(std::slice::from_ref(&hb1)).await;

    // A check still running when the service is stopped.
    let hb2 = d.join("hb-service-stopped");
    let check = ps_file(
        d,
        "check-runs",
        &format!(
            "{}\nStart-Sleep -Seconds 300\n",
            start_heartbeat(d, "hb2", &hb2)
        ),
    );
    let (s2, _) = c.submit(exec_service(check, 600)).await.unwrap();
    wait_for_files(std::slice::from_ref(&hb2), Duration::from_secs(30)).await;
    c.cancel(s2).await.unwrap();
    let (v, _) = wait_done(&mut c, s2, Duration::from_secs(20)).await;
    assert!(v.finished, "{v:?}");
    assert_tree_dead(std::slice::from_ref(&hb2)).await;

    c.cancel(s1).await.unwrap();
}

/// Diagnostic only (Chronos EXP-0061, ADR-0059 §7), not a fix and not part of
/// the release: `health_check_processes_do_not_outlive_their_check` fails at
/// times in its first case. This measures, for many checks that exit, how
/// long after the check's `exited` marker the check's PowerShell process and
/// its grandchild end, and whether the grandchild is in a job at all. A
/// grandchild that is still alive 60 s after the marker fails this test.
/// Run with `--include-ignored --nocapture` to see the `DIAG` lines.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "diagnostic; run explicitly"]
async fn diag_health_check_tree_end_latency() {
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, WAIT_OBJECT_0};
    use windows_sys::Win32::System::JobObjects::IsProcessInJob;
    use windows_sys::Win32::System::Threading::{
        OpenProcess, WaitForSingleObject, PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
    };

    const TRIALS: usize = 30;
    fn read_pid(p: &Path) -> u32 {
        let s = std::fs::read(p).unwrap();
        let s: String = String::from_utf8_lossy(&s)
            .chars()
            .filter(|c| c.is_ascii_digit())
            .collect();
        s.parse()
            .unwrap_or_else(|_| panic!("no pid in {}", p.display()))
    }
    fn open(pid: u32) -> HANDLE {
        // SAFETY: OpenProcess only returns a handle (or null); checked below.
        unsafe {
            OpenProcess(
                PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION,
                0,
                pid,
            )
        }
    }
    fn ended(h: HANDLE) -> bool {
        // SAFETY: `h` is a live process handle opened with SYNCHRONIZE.
        h.is_null() || unsafe { WaitForSingleObject(h, 0) } == WAIT_OBJECT_0
    }

    let m = coordinator().await;
    let _w = spawn_worker(&m, node("w", 4));
    let mut c = client(&m).await;
    wait_for_workers(&mut c, 1).await;
    let d = m.dir.as_path();
    let (mut late, mut leaked) = (0, 0);
    for i in 0..TRIALS {
        let once = d.join(format!("diag-once-{i}"));
        let exited = d.join(format!("diag-exited-{i}"));
        let check_pid = d.join(format!("diag-check-pid-{i}"));
        let hb_pid = d.join(format!("diag-hb-pid-{i}"));
        let hb = d.join(format!("diag-hb-{i}"));
        let hb_script = d.join(format!("diag-hb-{i}.ps1"));
        std::fs::write(
            &hb_script,
            format!(
                "Set-Content -LiteralPath {p} -Value $PID\n\
                 while ($true) {{ Set-Content -LiteralPath {f} -Value (Get-Date).Ticks \
                 -ErrorAction SilentlyContinue; Start-Sleep -Milliseconds 200 }}\n",
                p = ps_quote(&hb_pid),
                f = ps_quote(&hb)
            ),
        )
        .unwrap();
        let check = ps_file(
            d,
            &format!("diag-check-{i}"),
            &format!(
                "if (Test-Path -LiteralPath {o}) {{ exit 0 }}\n\
                 New-Item -ItemType File -Path {o} | Out-Null\n\
                 Set-Content -LiteralPath {cp} -Value $PID\n\
                 Start-Process -NoNewWindow -FilePath powershell -ArgumentList \
                 '-NoLogo','-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File',{hs}\n\
                 Start-Sleep -Seconds 4\n\
                 New-Item -ItemType File -Path {e} | Out-Null\nexit 0\n",
                o = ps_quote(&once),
                cp = ps_quote(&check_pid),
                hs = ps_quote(&hb_script),
                e = ps_quote(&exited)
            ),
        );
        let (s, _) = c.submit(exec_service(check, 60)).await.unwrap();
        wait_for_files(
            &[check_pid.clone(), hb_pid.clone()],
            Duration::from_secs(30),
        )
        .await;
        // The pid files can be seen before PowerShell has flushed them.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (ch, hh) = (open(read_pid(&check_pid)), open(read_pid(&hb_pid)));
        let mut in_job = 0;
        // SAFETY: a null job handle asks about any job; `in_job` is a valid out pointer.
        let asked =
            !hh.is_null() && unsafe { IsProcessInJob(hh, std::ptr::null_mut(), &mut in_job) } != 0;
        wait_for_files(std::slice::from_ref(&exited), Duration::from_secs(30)).await;
        let t0 = Instant::now();
        let (mut check_end, mut hb_end) = (None, None);
        while t0.elapsed() < Duration::from_secs(60) && (check_end.is_none() || hb_end.is_none()) {
            if check_end.is_none() && ended(ch) {
                check_end = Some(t0.elapsed().as_millis());
            }
            if hb_end.is_none() && ended(hh) {
                hb_end = Some(t0.elapsed().as_millis());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        println!(
            "DIAG trial={i} hb_opened={} hb_in_job={} check_exit_ms={} grandchild_exit_ms={}",
            !hh.is_null(),
            if asked {
                (in_job != 0).to_string()
            } else {
                "unknown".into()
            },
            check_end.map_or("none".into(), |v| v.to_string()),
            hb_end.map_or("none".into(), |v| v.to_string()),
        );
        match hb_end {
            None => leaked += 1,
            Some(ms) if ms > 2000 => late += 1,
            _ => {}
        }
        for h in [ch, hh] {
            if !h.is_null() {
                // SAFETY: each handle was opened above and is closed once.
                unsafe { CloseHandle(h) };
            }
        }
        c.cancel(s).await.unwrap();
        let (v, _) = wait_done(&mut c, s, Duration::from_secs(20)).await;
        assert!(v.finished, "{v:?}");
    }
    println!("DIAG summary trials={TRIALS} grandchild_after_2s={late} grandchild_alive_after_60s={leaked}");
    assert_eq!(leaked, 0, "a check's grandchild outlived its check by 60 s");
}
