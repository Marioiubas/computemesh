//! A standalone reproduction for CM13-01 (CHANGELOG 1.3.0): "an exec health check's whole process tree is ended when
//! the check exits or is abandoned". It needs nothing from Chronos: a real coordinator and worker, one service whose
//! exec health check starts a background `sleep 300`, and other processes started and ended on the side as load.
//!
//! The property: no process an exec check started is alive more than [`BOUND`] after it was first seen. A process
//! is the same only while its pid names the process first seen with it (the same start time), so a reused pid is not
//! counted.
//!
//! It was written for Chronos ADR-0053 E6 (finding E6-4): on macOS, under the load of seven parallel differential
//! jobs, a check's `sleep` outlived its check in 6 of 20 runs, with its parent (the check's shell, its group leader)
//! exited but not reaped. It was never seen on Linux. The test is `#[ignore]`d: it runs for minutes and its outcome
//! depends on load. Run it with
//!
//! ```text
//! cargo test --release --test check_tree -- --ignored --nocapture
//! ```
//!
//! and tune it with `CHECK_TREE_SECS` (default 150), `CHECK_TREE_LOAD` (threads that start processes, default 8) and
//! `CHECK_TREE_REPLICAS` (default 4). It fails with a description of every child that outlived its check.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long after it was first seen a check's child may still be alive (the harness's s7 bound).
const BOUND: Duration = Duration::from_secs(2);
/// How often the processes are sampled.
const SAMPLE: Duration = Duration::from_millis(100);

fn env_or(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

struct Proc(Child);

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn cmesh() -> Command {
    Command::new(env!("CARGO_BIN_EXE_cmesh"))
}

/// One process as `ps` (or `/proc`) shows it.
#[derive(Clone, Debug)]
struct Seen {
    started: String,
    description: String,
}

fn procfs() -> bool {
    Path::new("/proc/self/stat").exists()
}

/// Every live process (zombies excluded): its start time and a description, by pid.
fn processes() -> BTreeMap<i32, Seen> {
    let mut table = BTreeMap::new();
    if procfs() {
        for entry in fs::read_dir("/proc").into_iter().flatten().flatten() {
            let Ok(pid) = entry.file_name().to_string_lossy().parse::<i32>() else {
                continue;
            };
            let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
                continue;
            };
            let Some((_, rest)) = stat.rsplit_once(')') else {
                continue;
            };
            let f: Vec<&str> = rest.split_whitespace().collect();
            if f.len() < 20 || f[0] == "Z" {
                continue;
            }
            let command = fs::read(format!("/proc/{pid}/cmdline"))
                .map(|c| {
                    String::from_utf8_lossy(&c)
                        .trim_end_matches('\0')
                        .replace('\0', " ")
                })
                .unwrap_or_default();
            table.insert(
                pid,
                Seen {
                    started: f[19].to_string(),
                    description: format!("ppid {} pgid {} state {}: {command}", f[1], f[2], f[0]),
                },
            );
        }
        return table;
    }
    let Ok(out) = Command::new("ps")
        .args(["-A", "-ww", "-o", "pid=,ppid=,pgid=,stat=,lstart=,command="])
        .output()
    else {
        return table;
    };
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        let f: Vec<&str> = line.split_whitespace().collect();
        if f.len() < 9 || f[3].starts_with('Z') {
            continue;
        }
        if let Ok(pid) = f[0].parse::<i32>() {
            table.insert(
                pid,
                Seen {
                    started: f[4..9].join(" "),
                    description: format!(
                        "ppid {} pgid {} state {}: {}",
                        f[1],
                        f[2],
                        f[3],
                        f[9..].join(" ")
                    ),
                },
            );
        }
    }
    table
}

/// A child an exec check started, as the samples saw it.
struct CheckChild {
    first_seen: Instant,
    identity: Option<String>,
    sampled: bool,
    last_alive: Option<Instant>,
    late: Option<String>,
}

/// The coordinator's first start: its address and credentials.
struct Mesh {
    _coordinator: Proc,
    _worker: Proc,
    addr: String,
    fingerprint: String,
    admin_token: String,
}

fn start_mesh(dir: &Path, slots: u64) -> Mesh {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let addr = format!("127.0.0.1:{port}");
    let log_path = dir.join("coordinator.log");
    let log = fs::File::create(&log_path).unwrap();
    let coordinator = Proc(
        cmesh()
            .args(["coordinator", "--listen", &addr, "--state-dir"])
            .arg(dir.join("coordinator"))
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let (fingerprint, worker_token, admin_token) = loop {
        let text = fs::read_to_string(&log_path).unwrap_or_default();
        let field = |name: &str| {
            text.lines()
                .find_map(|l| l.trim_start().strip_prefix(name))
                .map(|v| v.trim().to_string())
        };
        if let (Some(f), Some(w), Some(a)) = (
            field("fingerprint:"),
            field("worker token:"),
            field("admin token:"),
        ) {
            break (f, w, a);
        }
        assert!(
            Instant::now() < deadline,
            "the coordinator never started:\n{text}"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    let wlog = fs::File::create(dir.join("worker.log")).unwrap();
    let worker = Proc(
        cmesh()
            .args([
                "worker",
                "--coordinator",
                &addr,
                "--fingerprint",
                &fingerprint,
            ])
            .args([
                "--slots",
                &slots.to_string(),
                "--name",
                "n1",
                "--memory",
                "1024",
            ])
            .args(["--gpus", "none", "--state-dir"])
            .arg(dir.join("worker"))
            .env("CMESH_WORKER_TOKEN", &worker_token)
            .stdin(Stdio::null())
            .stdout(wlog.try_clone().unwrap())
            .stderr(wlog)
            .spawn()
            .unwrap(),
    );
    Mesh {
        _coordinator: coordinator,
        _worker: worker,
        addr,
        fingerprint,
        admin_token,
    }
}

impl Mesh {
    fn cli(&self, words: &[&str], rest: &[String]) -> serde_json::Value {
        let out = cmesh()
            .args(words)
            .arg("--json")
            .args(rest)
            .env("CMESH_COORDINATOR", &self.addr)
            .env("CMESH_FINGERPRINT", &self.fingerprint)
            .env("CMESH_ADMIN_TOKEN", &self.admin_token)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
            panic!(
                "cmesh {words:?} printed no JSON ({e}): {}",
                String::from_utf8_lossy(&out.stderr)
            )
        })
    }
}

/// The exec check: a background child records its pid and sleeps, and the check waits (up to 2 s) until the pid is
/// recorded, so the child exists when the check exits. The check fails while the file `fail` exists, so replicas are
/// restarted and checks are abandoned as well as finished.
fn health_check(markers: &Path) -> String {
    let m = markers.display();
    format!(
        "exec:sh -c 'echo $$ >> {m}/check-pids; exec sleep 300' & \
         n=0; while [ $n -lt 40 ] && ! grep -qx $! {m}/check-pids 2>/dev/null; do sleep 0.05; n=$((n+1)); done; \
         test ! -e {m}/fail"
    )
}

/// Threads that start and end short processes until stopped: the load under which E6-4 appeared.
fn load(threads: u64, stop: Arc<AtomicBool>) -> Vec<std::thread::JoinHandle<u64>> {
    (0..threads)
        .map(|_| {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut started = 0;
                while !stop.load(Ordering::Relaxed) {
                    if let Ok(mut c) = Command::new("sh")
                        .args(["-c", "i=0; while [ $i -lt 20 ]; do i=$((i+1)); done"])
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .spawn()
                    {
                        let _ = c.wait();
                        started += 1;
                    }
                }
                started
            })
        })
        .collect()
}

#[test]
#[ignore = "runs for minutes; a load-dependent reproduction for CM13-01 (see the module docs)"]
fn exec_check_children_do_not_outlive_their_check() {
    let secs = env_or("CHECK_TREE_SECS", 150);
    let threads = env_or("CHECK_TREE_LOAD", 8);
    let replicas = env_or("CHECK_TREE_REPLICAS", 4);
    let tmp = tempfile::tempdir().unwrap();
    let dir: PathBuf = tmp.path().to_path_buf();
    let markers = dir.join("markers");
    fs::create_dir_all(&markers).unwrap();

    let mesh = start_mesh(&dir, replicas);
    let stop = Arc::new(AtomicBool::new(false));
    let loaders = load(threads, stop.clone());

    let submitted = mesh.cli(
        &["service", "run"],
        &[
            "--name".into(),
            "check-tree".into(),
            "--replicas".into(),
            replicas.to_string(),
            "--port".into(),
            "--max-backoff".into(),
            "2".into(),
            "--health".into(),
            health_check(&markers),
            "--health-interval".into(),
            "1".into(),
            "--health-threshold".into(),
            "3".into(),
            "--start-period".into(),
            "2".into(),
            "--".into(),
            "sleep 100000".into(),
        ],
    );
    assert_eq!(submitted["kind"], "submitted", "{submitted}");
    let id = submitted["job_id"].as_u64().expect("job_id");

    // Sample until the end; checks fail for 8 s of every 30, so replicas are restarted and checks abandoned.
    let start = Instant::now();
    let end = start + Duration::from_secs(secs);
    let mut children: BTreeMap<i32, CheckChild> = BTreeMap::new();
    while Instant::now() < end {
        let phase = start.elapsed().as_secs() % 30;
        let fail = markers.join("fail");
        if (20..28).contains(&phase) {
            let _ = fs::write(&fail, "");
        } else {
            let _ = fs::remove_file(&fail);
        }
        let now = Instant::now();
        let table = processes();
        let text = fs::read_to_string(markers.join("check-pids")).unwrap_or_default();
        for pid in text.lines().filter_map(|l| l.trim().parse::<i32>().ok()) {
            children.entry(pid).or_insert(CheckChild {
                first_seen: now,
                identity: None,
                sampled: false,
                last_alive: None,
                late: None,
            });
        }
        for (pid, c) in children.iter_mut() {
            // The identity is taken at the first sample after the pid was read, or never: a child already gone then
            // was never seen alive, and a later process with its pid (after the pids wrap) is not it.
            let first = !c.sampled;
            c.sampled = true;
            let Some(seen) = table.get(pid) else { continue };
            match &c.identity {
                None if first => c.identity = Some(seen.started.clone()),
                None => continue,
                Some(first) if *first != seen.started => continue,
                Some(_) => {}
            }
            c.last_alive = Some(now);
            if now.saturating_duration_since(c.first_seen) > BOUND {
                c.late = Some(seen.description.clone());
            }
        }
        std::thread::sleep(SAMPLE);
    }

    // Stop the service, the load and the mesh, then end any survivor that is still the same process.
    let stopped = mesh.cli(&["service", "stop"], &[id.to_string()]);
    stop.store(true, Ordering::Relaxed);
    let started_by_load: u64 = loaders.into_iter().map(|t| t.join().unwrap_or(0)).sum();
    drop(mesh);
    let table = processes();
    for (pid, c) in &children {
        if let (Some(seen), Some(identity)) = (table.get(pid), &c.identity) {
            if seen.started == *identity {
                // SAFETY: the pid names the very process our health check started (same start time).
                unsafe {
                    libc::kill(*pid, libc::SIGKILL);
                }
            }
        }
    }

    let late: Vec<String> = children
        .iter()
        .filter_map(|(pid, c)| {
            c.late.as_ref().map(|d| {
                format!(
                    "pid {pid} alive {} ms after first seen; last seen as {d}",
                    c.last_alive
                        .map(|l| l.saturating_duration_since(c.first_seen).as_millis())
                        .unwrap_or(0)
                )
            })
        })
        .collect();
    println!(
        "check_tree: {secs} s, {threads} load threads ({started_by_load} processes), {replicas} replicas, {} check \
         children, {} outlived the {} ms bound; service stop: {}",
        children.len(),
        late.len(),
        BOUND.as_millis(),
        stopped["kind"]
    );
    assert!(
        !children.is_empty(),
        "no exec check ran: see {}",
        dir.display()
    );
    assert!(
        late.is_empty(),
        "CM13-01: {} of {} exec-check children outlived their check by more than {} ms:\n{}",
        late.len(),
        children.len(),
        BOUND.as_millis(),
        late.join("\n")
    );
}
