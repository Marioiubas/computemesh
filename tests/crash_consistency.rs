//! What survives real coordinator crashes and a disk that is really full:
//! service restart accounting (CM13-04), batch jobs and submits.
//!
//! The coordinator is the real `cmesh` binary, killed with SIGKILL, so
//! nothing queued for storage survives (an in-process abort would let the
//! storage thread drain its queue). Workers run in-process and reconnect.
//! See docs/design/cm13-04-service-start-durability.md.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{JobId, JobSpec, JobView, NodeInfo, ServiceSpec};
use computemesh::transfer;
use computemesh::worker::{self, WorkerConfig};
use tokio::process::{Child, Command};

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

/// A free port for a coordinator that is restarted on it. It is below the
/// range systems take ports from on their own, so no other connection can
/// get it while the coordinator is down.
fn restart_port() -> u16 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    loop {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = 10_000 + (std::process::id().wrapping_mul(97).wrapping_add(n) % 20_000) as u16;
        // Not by listening on it: a task started at that moment would hold a
        // copy of the listener until it runs its command.
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
            return port;
        }
    }
}

struct Mesh {
    dir: PathBuf,
    addr: String,
    fp: String,
    admin: String,
    worker_token: String,
}

impl Mesh {
    /// Creates the state (identity, credentials) in-process, on another port
    /// than the binary gets.
    async fn new(dir: &Path) -> Self {
        let addr = format!("127.0.0.1:{}", restart_port());
        let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(dir))
            .await
            .unwrap();
        let m = Mesh {
            dir: dir.to_path_buf(),
            addr,
            fp: c.fingerprint().to_string(),
            admin: c.credentials().admin_token.clone(),
            worker_token: c.credentials().worker_token.clone(),
        };
        drop(c);
        m
    }

    async fn coordinator(&self) -> Child {
        let child = Command::new(env!("CARGO_BIN_EXE_cmesh"))
            .args(["coordinator", "--listen", &self.addr, "--state-dir"])
            .arg(&self.dir)
            .args(["--durable-fsync", "--heartbeat-timeout", "5"])
            .env("CMESH_LOG", "off")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while tokio::net::TcpStream::connect(&self.addr).await.is_err() {
            assert!(Instant::now() < deadline, "coordinator never listened");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        child
    }

    async fn client(&self) -> Client {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match Client::connect(&self.addr, &self.fp, &self.admin).await {
                Ok(c) => return c,
                Err(e) => assert!(Instant::now() < deadline, "{e:#}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn worker(&self, info: NodeInfo) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        self.worker_with(info, None)
    }

    /// With a state directory the worker can also collect outputs.
    fn worker_with(
        &self,
        info: NodeInfo,
        state: Option<&Path>,
    ) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        let mut cfg = WorkerConfig::new(self.addr.clone(), &self.fp, &self.worker_token, info);
        cfg.heartbeat = Duration::from_millis(100);
        cfg.state_dir = state.map(Path::to_path_buf);
        tokio::spawn(worker::run(cfg))
    }
}

async fn crash(mut c: Child) {
    c.start_kill().unwrap(); // SIGKILL
    let _ = c.wait().await;
}

fn starts(file: &Path) -> usize {
    std::fs::read_to_string(file).map_or(0, |s| s.lines().count())
}

/// Waits until the replica has started `n` times and is running, then
/// returns the reported `restarts`.
async fn restarts_after(c: &mut Client, id: JobId, marker: &Path, n: usize) -> u32 {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if starts(marker) >= n {
            if let Ok(v) = c.job(id).await {
                if v.running == 1 {
                    // Give a duplicate start the chance to show.
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                    assert_eq!(starts(marker), n, "more starts than dispatches");
                    return c.job(id).await.unwrap().restarts;
                }
            }
        }
        assert!(Instant::now() < deadline, "{n} starts never happened");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Holds SQLite's write lock on the coordinator's database until dropped.
fn hold_write_lock(dir: &Path) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
    let db = dir.join("state.db");
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let t = std::thread::spawn(move || {
        let c = rusqlite::Connection::open(db).unwrap();
        c.busy_timeout(Duration::from_secs(10)).unwrap();
        c.execute_batch("BEGIN EXCLUSIVE").unwrap();
        locked_tx.send(()).unwrap();
        let _ = release_rx.recv();
        c.execute_batch("ROLLBACK").unwrap();
    });
    locked_rx.recv().unwrap();
    (release_tx, t)
}

/// The reviewer's CM13-04 sequence, then crashes after the start record
/// committed, twice: `restarts` is exactly `starts - 1` each time.
#[tokio::test(flavor = "multi_thread")]
async fn service_restarts_stay_consistent_across_coordinator_crashes() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("state");
    let marker = tmp.path().join("starts");
    let m = Mesh::new(&dir).await;
    let coord = m.coordinator().await;
    let _small = m.worker(node("small", 1));
    let mut c = m.client().await;
    let spec = JobSpec {
        name: "svc".into(),
        command: format!("echo $$ >> {}; exec sleep 1000", marker.display()),
        start: 0,
        end: 0,
        step: 1,
        cpus: 2,
        max_attempts: 1,
        service: Some(ServiceSpec {
            port: false,
            health: None,
            max_backoff_secs: 1,
        }),
        min_mem_mb: 0,
        mem_mb: 0,
        require_tags: vec![],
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
        isolation: Default::default(),
        broker: None,
    };
    // Pending: the only worker has 1 slot.
    let (id, _) = c.submit(spec).await.unwrap();

    // 1. Crash before the start record commits: nothing started, nothing
    //    counted, and after recovery the replica starts once.
    let (release, lock) = hold_write_lock(&dir);
    let _big = m.worker(node("big", 2));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(starts(&marker), 0, "started before its record committed");
    crash(coord).await;
    drop(release);
    lock.join().unwrap();
    let coord = m.coordinator().await;
    let mut c = m.client().await;
    assert_eq!(restarts_after(&mut c, id, &marker, 1).await, 0);

    // 2. Crash after it committed, while the replica runs: one restart.
    crash(coord).await;
    let coord = m.coordinator().await;
    let mut c = m.client().await;
    assert_eq!(restarts_after(&mut c, id, &marker, 2).await, 1);

    // 3. Repeated recovery.
    crash(coord).await;
    let mut coord = m.coordinator().await;
    let mut c = m.client().await;
    assert_eq!(restarts_after(&mut c, id, &marker, 3).await, 2);

    c.cancel(id).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !c.job(id).await.unwrap().finished {
        assert!(Instant::now() < deadline, "service never stopped");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = coord.start_kill();
    let _ = coord.wait().await;
}

fn job(name: &str, command: &str, n: i64) -> JobSpec {
    serde_json::from_value(serde_json::json!({
        "name": name, "command": command, "start": 1, "end": n, "max_attempts": 1
    }))
    .unwrap()
}

async fn until(c: &mut Client, id: JobId, f: impl Fn(&JobView) -> bool) -> JobView {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let v = c.job(id).await.unwrap();
        if f(&v) {
            return v;
        }
        assert!(Instant::now() < deadline, "condition never held: {v:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Slots of job `id` whose success is on disk. Call without a coordinator.
fn saved(dir: &Path, id: JobId) -> Vec<i64> {
    let c = rusqlite::Connection::open(dir.join("state.db")).unwrap();
    let mut q = c
        .prepare("SELECT slot FROM tasks WHERE job_id = ?1 AND status = 'succeeded'")
        .unwrap();
    let rows = q.query_map([id as i64], |r| r.get(0)).unwrap();
    rows.map(Result::unwrap).collect()
}

/// A batch job with outputs outlives several kills at different stages. A
/// task whose result was saved never runs again, everything else does, and
/// all outputs are there in the end.
#[tokio::test(flavor = "multi_thread")]
async fn batch_job_survives_coordinator_kills() {
    const TASKS: usize = 24;
    let tmp = tempfile::tempdir().unwrap();
    let (dir, x) = (tmp.path().join("state"), tmp.path().join("x"));
    std::fs::create_dir(&x).unwrap();
    let m = Mesh::new(&dir).await;
    let mut coord = m.coordinator().await;
    let _w = m.worker_with(node("w", 4), Some(&tmp.path().join("worker")));
    let mut c = m.client().await;
    let mut spec = job(
        "batch",
        &format!(
            "echo r >> {}/runs{{i}}; sleep 0.2; echo result {{i}} > out.txt",
            x.display()
        ),
        TASKS as i64,
    );
    spec.collect = vec!["out.txt".into()];
    let (id, _) = c.submit(spec).await.unwrap();
    let ran = |slot: i64| starts(&x.join(format!("runs{}", slot + 1)));

    // Task results are saved after the client can see them, so what must
    // survive is what is on disk after the kill.
    let mut kept = std::collections::BTreeMap::new();
    let stages = [1, TASKS / 3, 2 * TASKS / 3, TASKS];
    for at in stages {
        until(&mut c, id, |v| v.succeeded >= at).await;
        crash(coord).await;
        let on_disk = saved(&dir, id);
        for slot in kept.keys() {
            assert!(on_disk.contains(slot), "result of {slot} was lost");
        }
        for slot in on_disk {
            kept.entry(slot).or_insert_with(|| ran(slot));
        }
        coord = m.coordinator().await;
        c = m.client().await;
    }
    let v = until(&mut c, id, |v| v.durable).await;
    assert_eq!((v.succeeded, v.failed, v.cancelled), (TASKS, 0, 0));
    assert!(kept.len() >= TASKS / 2, "kills came too early: {kept:?}");
    for (slot, n) in kept {
        assert_eq!(ran(slot), n, "saved task {slot} ran again");
    }
    for slot in 0..TASKS as i64 {
        assert!((1..=1 + stages.len()).contains(&ran(slot)), "task {slot}");
    }
    let out = tmp.path().join("out");
    let r = transfer::fetch_job(&mut c, id, &out, None, false)
        .await
        .unwrap();
    assert_eq!(r.files, TASKS);
    for i in 1..=TASKS {
        let got = std::fs::read_to_string(out.join(i.to_string()).join("out.txt")).unwrap();
        assert_eq!(got, format!("result {i}\n"));
    }
    crash(coord).await;
}

/// The coordinator is killed while a client submits as fast as it can.
/// Every submit it confirmed exists afterwards, and repeating the one that
/// got no answer, with its request id, never creates a second job.
#[tokio::test(flavor = "multi_thread")]
async fn confirmed_submits_survive_coordinator_kills() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("state");
    let m = Mesh::new(&dir).await;
    let mut confirmed: Vec<(String, JobId)> = Vec::new();
    for round in 0..5u64 {
        let coord = m.coordinator().await;
        let mut c = m.client().await;
        let (first, confirmed_one) = tokio::sync::oneshot::channel();
        let submits = tokio::spawn(async move {
            let mut first = Some(first);
            let mut done = Vec::new();
            for i in 0.. {
                let key = format!("{round}-{i}");
                match c
                    .submit_with_id(job(&key, "true", 3), Some(key.clone()))
                    .await
                {
                    Ok((id, _)) => {
                        done.push((key, id));
                        if let Some(first) = first.take() {
                            let _ = first.send(());
                        }
                    }
                    Err(_) => return (done, key),
                }
            }
            unreachable!()
        });
        // The first confirmation waits for the disk, which can take a while.
        tokio::time::timeout(Duration::from_secs(20), confirmed_one)
            .await
            .expect("no submit was confirmed")
            .expect("the first submit failed");
        tokio::time::sleep(Duration::from_millis(100 + 37 * round)).await;
        crash(coord).await;
        let (done, unanswered) = submits.await.unwrap();
        confirmed.extend(done);

        let coord = m.coordinator().await;
        let mut c = m.client().await;
        let again = job(&unanswered, "true", 3);
        let (id, _) = c
            .submit_with_id(again, Some(unanswered.clone()))
            .await
            .unwrap();
        confirmed.push((unanswered, id));
        for (key, id) in &confirmed {
            assert_eq!(&c.job(*id).await.unwrap().name, key);
        }
        crash(coord).await;
    }
    let db = rusqlite::Connection::open(dir.join("state.db")).unwrap();
    let n: i64 = db
        .query_row("SELECT count(*) FROM jobs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n as usize, confirmed.len(), "a job nobody knows about");
}

/// A small file system of its own, so that a test can fill it up. macOS can
/// mount one without root; elsewhere `CMESH_TEST_SMALL_DISK` names an empty
/// directory on one (CI mounts a tmpfs), and without it the test is skipped.
struct SmallDisk {
    dir: PathBuf,
    /// Held while a test uses the directory that all of them share. `None`
    /// for a disk of its own, which is unmounted again on drop.
    shared: Option<std::sync::MutexGuard<'static, ()>>,
    /// Keeps the disk full until told to stop.
    keeper: Option<(std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>)>,
}

static SHARED_DISK: std::sync::Mutex<()> = std::sync::Mutex::new(());

impl SmallDisk {
    fn new(tmp: &Path) -> Option<Self> {
        if let Some(dir) = std::env::var_os("CMESH_TEST_SMALL_DISK") {
            let guard = SHARED_DISK.lock().unwrap_or_else(|e| e.into_inner());
            return Some(Self {
                dir: dir.into(),
                shared: Some(guard),
                keeper: None,
            });
        }
        if !cfg!(target_os = "macos") {
            eprintln!("skipped: CMESH_TEST_SMALL_DISK is not set");
            return None;
        }
        let (image, dir) = (tmp.join("small.dmg"), tmp.join("small"));
        std::fs::create_dir(&dir).unwrap();
        let hdiutil = |args: &[&std::ffi::OsStr]| {
            // "Resource busy" happens now and then on a busy machine.
            for _ in 0..5 {
                let out = std::process::Command::new("hdiutil")
                    .args(args)
                    .output()
                    .unwrap();
                if out.status.success() {
                    return;
                }
                eprintln!("{}", String::from_utf8_lossy(&out.stderr));
                std::thread::sleep(Duration::from_secs(1));
            }
            panic!("hdiutil {args:?} keeps failing");
        };
        let s = std::ffi::OsStr::new;
        hdiutil(&[
            s("create"),
            s("-quiet"),
            s("-size"),
            s("24m"),
            s("-fs"),
            s("HFS+"),
            s("-volname"),
            s("cmesh-test"),
            image.as_os_str(),
        ]);
        hdiutil(&[
            s("attach"),
            s("-quiet"),
            s("-nobrowse"),
            s("-mountpoint"),
            dir.as_os_str(),
            image.as_os_str(),
        ]);
        Some(Self {
            dir,
            shared: None,
            keeper: None,
        })
    }

    fn filler(&self) -> PathBuf {
        self.dir.join("filler")
    }

    /// Takes every byte that is left, now and until [`Self::free`]: a file
    /// system may give back the space of deleted files a little later.
    fn fill(&mut self) {
        let file = self.filler();
        take_all(&file);
        if self.keeper.is_none() {
            let (stop, stopped) = std::sync::mpsc::channel();
            let keep = std::thread::spawn(move || {
                let pause = Duration::from_millis(5);
                while stopped.recv_timeout(pause) == Err(RecvTimeoutError::Timeout) {
                    take_all(&file);
                }
            });
            self.keeper = Some((stop, keep));
        }
    }

    /// Fills the disk except for about `bytes`.
    fn fill_except(&mut self, bytes: u64) {
        self.free();
        // Again if the space of deleted files comes back only now.
        for _ in 0..5 {
            take_all(&self.filler());
            std::thread::sleep(Duration::from_millis(20));
        }
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(self.filler())
            .unwrap();
        f.set_len(f.metadata().unwrap().len() - bytes).unwrap();
    }

    fn free(&mut self) {
        self.remove_filler();
        // The space may come back a little later. Until then SQLite cannot
        // even open the database, because it has to create its log.
        let probe = self.dir.join("probe");
        let deadline = Instant::now() + Duration::from_secs(20);
        while let Err(e) = std::fs::write(&probe, vec![0u8; 4 << 20]) {
            assert!(Instant::now() < deadline, "the disk stays full: {e}");
            std::thread::sleep(Duration::from_millis(5));
        }
        std::fs::remove_file(&probe).unwrap();
    }

    fn remove_filler(&mut self) {
        if let Some((stop, keep)) = self.keeper.take() {
            drop(stop);
            let _ = keep.join();
        }
        let _ = std::fs::remove_file(self.filler());
    }
}

fn take_all(file: &Path) {
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(file)
        .unwrap();
    for size in [1 << 20, 4096, 1] {
        let block = vec![0u8; size];
        let e = loop {
            if let Err(e) = f.write_all(&block) {
                break e;
            }
        };
        assert_eq!(e.kind(), std::io::ErrorKind::StorageFull, "{e}");
    }
}

impl Drop for SmallDisk {
    fn drop(&mut self) {
        self.remove_filler();
        if self.shared.is_some() {
            let _ = std::fs::remove_dir_all(self.dir.join("state"));
        } else {
            let _ = std::process::Command::new("hdiutil")
                .args(["detach", "-quiet", "-force"])
                .arg(&self.dir)
                .status();
        }
    }
}

/// Submits until the disk is really full for the database too: its log
/// keeps the space it has, so the first few still fit. Returns the names of
/// the refused jobs.
async fn submit_until_full(disk: &mut SmallDisk, c: &mut Client, marker: &Path) -> Vec<String> {
    let mut refused = Vec::new();
    let mut in_a_row = 0;
    for i in 0..5000 {
        disk.fill();
        let name = format!("refused-{}-{i}", starts(marker));
        let command = format!("echo {name} >> {}", marker.display());
        match c.submit(job(&name, &command, 1)).await {
            Ok(_) => in_a_row = 0,
            Err(e) => {
                let e = format!("{e:#}");
                assert!(e.contains("job not saved, nothing was run"), "{e}");
                refused.push(name);
                in_a_row += 1;
                if in_a_row == 3 {
                    return refused;
                }
            }
        }
    }
    panic!("the disk never got full");
}

/// The coordinator's disk fills up while a job runs. Submits are refused,
/// the job finishes but is not reported durable, and once there is space
/// everything is saved without a restart. With a kill instead, unsaved
/// results are lost, and those tasks run again.
#[tokio::test(flavor = "multi_thread")]
async fn full_disk_loses_nothing_that_was_confirmed() {
    const TASKS: usize = 16;
    let tmp = tempfile::tempdir().unwrap();
    let Some(mut disk) = SmallDisk::new(tmp.path()) else {
        return;
    };
    let dir = disk.dir.join("state");
    let marker = tmp.path().join("ran");
    let m = Mesh::new(&dir).await;
    let mut coord = m.coordinator().await;
    let _w = m.worker_with(node("w", 4), Some(&tmp.path().join("worker")));
    let mut c = m.client().await;
    let mut all_refused = Vec::new();

    for kill in [false, true] {
        let x = tmp.path().join(format!("x{kill}"));
        std::fs::create_dir(&x).unwrap();
        // Much more output than the space a refused submit can leave free.
        let big = "head -c 8000 /dev/zero | tr '\\0' x";
        let spec = job(
            "big",
            &format!(
                "while [ ! -f {x}/gate ]; do sleep 0.05; done; \
                 echo r >> {x}/runs{{i}}; {big}; {big} >&2",
                x = x.display()
            ),
            TASKS as i64,
        );
        let (id, _) = c.submit(spec).await.unwrap();
        until(&mut c, id, |v| v.running == 4).await;
        let refused = submit_until_full(&mut disk, &mut c, &marker).await;
        all_refused.extend(refused);
        std::fs::write(x.join("gate"), "").unwrap();
        until(&mut c, id, |v| v.finished).await;
        // Longer than the retry interval.
        tokio::time::sleep(Duration::from_millis(2500)).await;
        let v = c.job(id).await.unwrap();
        assert_eq!((v.succeeded, v.durable), (TASKS, false));

        let ran = |i: usize| starts(&x.join(format!("runs{i}")));
        let mut expect = vec![1; TASKS];
        if kill {
            crash(coord).await;
            disk.free();
            let on_disk = saved(&dir, id);
            assert!(on_disk.len() < TASKS, "nothing was lost");
            for (slot, n) in expect.iter_mut().enumerate() {
                *n = if on_disk.contains(&(slot as i64)) {
                    1
                } else {
                    2
                };
            }
            coord = m.coordinator().await;
            c = m.client().await;
        } else {
            disk.free();
        }
        let v = until(&mut c, id, |v| v.durable).await;
        assert_eq!(v.succeeded, TASKS);
        let got: Vec<usize> = (1..=TASKS).map(ran).collect();
        assert_eq!(got, expect, "runs per task");

        // Reported durable, so a kill changes nothing.
        crash(coord).await;
        assert_eq!(saved(&dir, id).len(), TASKS);
        coord = m.coordinator().await;
        c = m.client().await;
        let v = c.job(id).await.unwrap();
        assert!(v.durable && v.succeeded == TASKS, "{v:?}");
        assert_eq!((1..=TASKS).map(ran).collect::<Vec<_>>(), expect);
    }

    // Submits work again, and no refused job exists or ever ran.
    let (id, _) = c.submit(job("after", "true", 1)).await.unwrap();
    until(&mut c, id, |v| v.durable).await;
    crash(coord).await;
    let db = rusqlite::Connection::open(dir.join("state.db")).unwrap();
    let ok: String = db
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ok, "ok");
    let ran = std::fs::read_to_string(&marker).unwrap_or_default();
    for name in &all_refused {
        assert!(!ran.lines().any(|l| l == name), "{name} ran");
        let n: i64 = db
            .query_row(
                "SELECT count(*) FROM jobs WHERE json_extract(spec_json, '$.name') = ?1",
                [name],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 0, "{name} exists");
    }
}

/// Outputs that do not fit wait for space instead of using up attempts. The
/// task ran once, its time limit does not run while it waits, and the job
/// says why it waits. Meanwhile inputs can be read, smaller outputs get the
/// space that is there, and a cancel ends the wait.
#[tokio::test(flavor = "multi_thread")]
async fn outputs_wait_for_space_on_a_full_disk() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(mut disk) = SmallDisk::new(tmp.path()) else {
        return;
    };
    let dir = disk.dir.join("state");
    let m = Mesh::new(&dir).await;
    let coord = m.coordinator().await;
    let mut c = m.client().await;
    let _w = m.worker_with(node("w", 2), Some(&tmp.path().join("worker")));
    let runs = tmp.path().join("runs");
    let gated = |name: &str, command: &str| {
        let gate = tmp.path().join(format!("gate-{name}"));
        let command = format!(
            "echo {name} >> {}; while [ ! -f {} ]; do sleep 0.05; done; {command}",
            runs.display(),
            gate.display()
        );
        (gate, job(name, &command, 1))
    };
    let waits = |v: &JobView| {
        v.running == 1
            && v.blocked_reasons
                .iter()
                .any(|r| r.contains("disk space on the coordinator"))
    };
    let partial = || {
        std::fs::read_dir(dir.join("artifacts/tmp"))
            .unwrap()
            .count()
    };

    let input = tmp.path().join("input");
    std::fs::write(&input, "from the coordinator").unwrap();
    let prepared =
        transfer::prepare_inputs(&[transfer::parse_input_arg(input.to_str().unwrap()).unwrap()])
            .unwrap();
    let mut conn = c.data_connector().connect().await.unwrap();
    let up = transfer::upload_inputs(&mut conn, &prepared, &mut |_, _| {})
        .await
        .unwrap();
    drop(conn);

    // `big` and `quick` take both slots; the others start on the full disk.
    let (big_gate, mut big) = gated("big", "head -c 4000000 /dev/zero > out.bin");
    big.collect = vec!["out.bin".into()];
    big.timeout_secs = Some(3);
    let (quick_gate, quick) = gated("quick", "true");
    let mut reader = job(
        "reader",
        &format!("cat input > {}", tmp.path().join("read").display()),
        1,
    );
    reader.inputs = Some(up.manifest);
    let mut small = job("small", "echo small > out.txt", 1);
    small.collect = vec!["out.txt".into()];
    let (big, _) = c.submit(big).await.unwrap();
    until(&mut c, big, |v| v.running == 1).await;
    let (quick, _) = c.submit(quick).await.unwrap();
    until(&mut c, quick, |v| v.running == 1).await;
    let (reader, _) = c.submit(reader).await.unwrap();
    let (small, _) = c.submit(small).await.unwrap();

    // Part of it fits: what was sent does not keep the space.
    disk.fill_except(2_500_000);
    std::fs::write(&big_gate, "").unwrap();
    until(&mut c, big, waits).await;
    assert_eq!(partial(), 0, "a partial upload holds space");

    disk.fill();
    std::fs::write(&quick_gate, "").unwrap();
    let v = until(&mut c, reader, |v| v.finished).await;
    let (_, tasks, _) = c.job_tasks(reader, false, false, None).await.unwrap();
    let error = tasks[0].last.as_ref().unwrap().error.as_ref();
    assert_eq!((v.succeeded, error), (1, None));
    let read = std::fs::read_to_string(tmp.path().join("read")).unwrap();
    assert_eq!(read, "from the coordinator");
    until(&mut c, small, waits).await;
    // Past the time limit of `big`.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let v = c.job(big).await.unwrap();
    assert!(waits(&v), "{v:?}");

    disk.fill_except(2_500_000);
    let v = until(&mut c, small, |v| v.durable).await;
    assert_eq!(v.succeeded, 1);
    assert!(waits(&c.job(big).await.unwrap()));

    // Stored outputs can be fetched from a full disk.
    disk.fill();
    let out = tmp.path().join("out-small");
    transfer::fetch_job(&mut c, small, &out, None, false)
        .await
        .unwrap();
    let got = std::fs::read_to_string(out.join("1/out.txt")).unwrap();
    assert_eq!(got, "small\n");

    disk.free();
    let v = until(&mut c, big, |v| v.durable).await;
    assert_eq!((v.succeeded, v.blocked_reasons.len()), (1, 0));
    let (_, tasks, _) = c.job_tasks(big, false, false, None).await.unwrap();
    assert_eq!(tasks[0].attempts, 0, "a failed attempt was counted");
    let ran = std::fs::read_to_string(&runs).unwrap();
    assert_eq!(ran.lines().filter(|l| *l == "big").count(), 1, "ran again");
    let out = tmp.path().join("out");
    transfer::fetch_job(&mut c, big, &out, None, false)
        .await
        .unwrap();
    assert!(std::fs::read(out.join("1/out.bin")).unwrap() == vec![0; 4_000_000]);

    // A cancel ends the wait and frees the slot.
    let (gate, mut spec) = gated("cancelled", "head -c 3000000 /dev/urandom > out.bin");
    spec.collect = vec!["out.bin".into()];
    spec.cpus = 2;
    let (id, _) = c.submit(spec).await.unwrap();
    until(&mut c, id, |v| v.running == 1).await;
    let mut next = job("next", "true", 1);
    next.cpus = 2;
    let (next, _) = c.submit(next).await.unwrap();
    disk.fill();
    std::fs::write(&gate, "").unwrap();
    until(&mut c, id, waits).await;
    // Refused or not saved is fine, it takes effect at once.
    let _ = c.cancel(id).await;
    let v = until(&mut c, id, |v| v.finished).await;
    assert_eq!((v.cancelled, v.blocked_reasons.len()), (1, 0));
    assert_eq!(until(&mut c, next, |v| v.finished).await.succeeded, 1);
    crash(coord).await;
}

/// A coordinator that cannot write refuses to start, and changes nothing by
/// trying.
#[tokio::test(flavor = "multi_thread")]
async fn full_disk_refuses_a_start() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(mut disk) = SmallDisk::new(tmp.path()) else {
        return;
    };
    let dir = disk.dir.join("state");
    let m = Mesh::new(&dir).await;
    let coord = m.coordinator().await;
    let mut c = m.client().await;
    let _w = m.worker(node("w", 1));
    let (id, _) = c.submit(job("before", "true", 1)).await.unwrap();
    until(&mut c, id, |v| v.durable).await;
    crash(coord).await;

    let epoch = || -> String {
        let db = rusqlite::Connection::open(dir.join("state.db")).unwrap();
        db.query_row("SELECT value FROM meta WHERE key = 'epoch'", [], |r| {
            r.get(0)
        })
        .unwrap()
    };
    let before = epoch();
    disk.fill();
    let mut start = Command::new(env!("CARGO_BIN_EXE_cmesh"));
    start
        .args(["coordinator", "--listen", &m.addr, "--state-dir"])
        .arg(&dir)
        .kill_on_drop(true);
    let out = tokio::time::timeout(Duration::from_secs(20), start.output())
        .await
        .expect("started on a full disk")
        .unwrap();
    assert!(!out.status.success());
    let e = String::from_utf8_lossy(&out.stderr);
    assert!(e.contains("cannot start coordinator"), "{e}");
    disk.free();
    assert_eq!(epoch(), before);
    let coord = m.coordinator().await;
    let mut c = m.client().await;
    assert!(c.job(id).await.unwrap().durable);
    crash(coord).await;
}
