//! What a task's processes really used: CPU time and peak memory.
//!
//! `--cpus` and `--mem` are reservations that nothing checks. These numbers
//! let people compare them with what a task needed. They are observations,
//! never limits, and placement does not use them.
//!
//! The system's own accounting of a finished process is not enough: it gives
//! the memory of the *largest single* process, so two processes of 300 MiB
//! at the same time count as 300. Hence the memory of the whole tree is
//! added up while it runs:
//!
//! * **Unix:** one thread per worker process looks at all tasks' process
//!   groups once a second. A peak between two looks is missed, so the result
//!   is a lower bound. Processes that left the group are not seen.
//! * **Windows:** the task's Job Object counts everything exactly
//!   ([`crate::winjob::Job::usage`]).

#[cfg(unix)]
use crate::protocol::TaskUsage;

/// Bytes to MiB, rounded up: something used is never 0.
pub(crate) fn mib(bytes: u64) -> u64 {
    bytes.div_ceil(1 << 20)
}

#[cfg(unix)]
pub(crate) use unix::Meter;

#[cfg(unix)]
mod unix {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Condvar, Mutex, MutexGuard};
    use std::time::{Duration, Instant};

    use super::{mib, TaskUsage};

    /// Time between two looks at the running tasks.
    const EVERY: Duration = Duration::from_secs(1);

    /// The same in the first second of a task, where the system says nothing
    /// useful about a finished one (macOS).
    const EARLY: Option<Duration> = if cfg!(target_os = "macos") {
        Some(Duration::from_millis(100))
    } else {
        None
    };

    /// One look at a process group.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub(super) struct Sample {
        pub cpu_ms: u64,
        pub mem: u64,
    }

    /// The highest values seen so far.
    #[derive(Debug, Clone, Copy)]
    struct Seen {
        pgid: i32,
        since: Instant,
        last: Option<Instant>,
        max: Option<Sample>,
    }

    impl Seen {
        fn add(&mut self, s: Sample) {
            let m = self.max.get_or_insert_default();
            m.cpu_ms = m.cpu_ms.max(s.cpu_ms);
            m.mem = m.mem.max(s.mem);
        }

        /// When to look next.
        fn due(&self) -> Instant {
            let every = match EARLY {
                Some(e) if self.since.elapsed() < EVERY => e,
                _ => EVERY,
            };
            self.last.unwrap_or(self.since) + every
        }
    }

    /// The running tasks. The key is not the process group: the system can
    /// give its number to the next task while this one is still finishing.
    static GROUPS: Mutex<Option<HashMap<u64, Seen>>> = Mutex::new(None);
    static ADDED: Condvar = Condvar::new();

    fn groups() -> MutexGuard<'static, Option<HashMap<u64, Seen>>> {
        GROUPS.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The sampling thread. It sleeps while no task runs.
    fn sampler() {
        let mut g = groups();
        loop {
            let map = g.get_or_insert_default();
            let now = Instant::now();
            let Some(next) = map.values().map(Seen::due).min() else {
                g = ADDED.wait(g).unwrap_or_else(|e| e.into_inner());
                continue;
            };
            if next > now {
                g = ADDED
                    .wait_timeout(g, next - now)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
                continue;
            }
            // Everyone who is due soon goes along, so that tasks started at
            // different times share a look.
            let due: Vec<(u64, i32)> = map
                .iter_mut()
                .filter(|(_, s)| s.due() <= now + EVERY / 20)
                .map(|(&key, s)| {
                    s.last = Some(now);
                    (key, s.pgid)
                })
                .collect();
            drop(g);
            let pgids: Vec<i32> = due.iter().map(|d| d.1).collect();
            let samples = super::sys::sample(&pgids);
            g = groups();
            let map = g.get_or_insert_default();
            for (key, pgid) in due {
                if let (Some(seen), Some(&s)) = (map.get_mut(&key), samples.get(&pgid)) {
                    seen.add(s);
                }
            }
        }
    }

    /// Measures one task. `pid` leads its own process group.
    pub(crate) struct Meter {
        pid: Option<i32>,
        key: u64,
        /// What the system said about the leader after it exited.
        end: Option<Sample>,
    }

    impl Meter {
        pub(crate) fn start(pid: Option<u32>) -> Self {
            static THREAD: std::sync::Once = std::sync::Once::new();
            THREAD.call_once(|| {
                let t = std::thread::Builder::new().name("task-usage".into());
                if let Err(e) = t.spawn(sampler) {
                    tracing::warn!("cannot measure what tasks use: {e}");
                }
            });
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let key = NEXT.fetch_add(1, Ordering::Relaxed);
            let pid = pid.and_then(|p| i32::try_from(p).ok());
            if let Some(pid) = pid {
                let seen = Seen {
                    pgid: pid,
                    since: Instant::now(),
                    last: None,
                    max: None,
                };
                groups().get_or_insert_default().insert(key, seen);
                ADDED.notify_one();
            }
            Self {
                pid,
                key,
                end: None,
            }
        }

        /// Returns once the leader has exited, without reaping it: its
        /// numbers are gone afterwards. The caller reaps it. Can be dropped
        /// and called again at any time.
        pub(crate) async fn exited(&mut self) {
            use tokio::signal::unix::{signal, SignalKind};
            let Some(pid) = self.pid else { return };
            // Listening before looking, so that no exit is missed.
            let Ok(mut chld) = signal(SignalKind::child()) else {
                return;
            };
            loop {
                match super::sys::exited(pid) {
                    Ok(None) => {}
                    Ok(Some(end)) => {
                        self.end = end;
                        return;
                    }
                    Err(_) => return,
                }
                // The timeout is only a safety net.
                let _ = tokio::time::timeout(EVERY, chld.recv()).await;
            }
        }

        /// The result. `running`: the task is about to be killed, so take a
        /// last look.
        pub(crate) fn finish(self, running: bool) -> Option<TaskUsage> {
            let pid = self.pid?;
            let mut seen = groups().get_or_insert_default().remove(&self.key)?;
            if running {
                if let Some(&s) = super::sys::sample(&[pid]).get(&pid) {
                    seen.add(s);
                }
            }
            summary(seen.max, self.end)
        }
    }

    impl Drop for Meter {
        fn drop(&mut self) {
            groups().get_or_insert_default().remove(&self.key);
        }
    }

    /// CPU: the higher number, since each side misses something (looking: the
    /// time after the last look; the system: processes nobody waited for).
    /// Memory: the looks, which see the whole tree.
    pub(super) fn summary(seen: Option<Sample>, end: Option<Sample>) -> Option<TaskUsage> {
        let cpu_ms = seen.map(|s| s.cpu_ms).max(end.map(|s| s.cpu_ms));
        let mem = seen
            .map(|s| s.mem)
            .filter(|&m| m > 0)
            .or(end.map(|s| s.mem).filter(|&m| m > 0));
        (cpu_ms.is_some() || mem.is_some()).then(|| TaskUsage {
            cpu_ms,
            peak_mem_mb: mem.map(mib),
        })
    }
}

/// `Ok(None)`: process `pid` still runs. Otherwise it has exited and was not
/// reaped. `info` is filled in by `waitid`.
#[cfg(unix)]
fn has_exited(rc: libc::c_long, info: &libc::siginfo_t) -> std::io::Result<bool> {
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `waitid` succeeded, so `info` is zeroed (nothing to report) or
    // describes a child; the pid is readable in both cases.
    Ok(unsafe { info.si_pid() } != 0)
}

#[cfg(target_os = "macos")]
mod sys {
    use super::unix::Sample;
    use std::collections::HashMap;

    const PROC_PGRP_ONLY: u32 = 2;

    /// `ri_*_time` are in ticks of this many ns (numerator, denominator).
    #[allow(deprecated)] // the replacement is another crate
    fn timebase() -> (u64, u64) {
        static BASE: std::sync::OnceLock<(u64, u64)> = std::sync::OnceLock::new();
        *BASE.get_or_init(|| {
            let mut t = libc::mach_timebase_info { numer: 0, denom: 0 };
            // SAFETY: writes to the struct passed in.
            let rc = unsafe { libc::mach_timebase_info(&mut t) };
            if rc == 0 && t.denom > 0 {
                (t.numer.into(), t.denom.into())
            } else {
                (1, 1)
            }
        })
    }

    fn rusage(pid: i32) -> Option<libc::rusage_info_v4> {
        // SAFETY: the struct holds only integers, so zeroes are valid.
        let mut r: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
        // SAFETY: flavour V4 writes exactly a `rusage_info_v4`.
        let rc = unsafe { libc::proc_pid_rusage(pid, libc::RUSAGE_INFO_V4, (&raw mut r).cast()) };
        (rc == 0).then_some(r)
    }

    /// CPU time of a process and of the children it waited for.
    fn cpu_ms(r: &libc::rusage_info_v4) -> u64 {
        let (n, d) = timebase();
        let ticks =
            r.ri_user_time + r.ri_system_time + r.ri_child_user_time + r.ri_child_system_time;
        (u128::from(ticks) * u128::from(n) / u128::from(d) / 1_000_000) as u64
    }

    fn members(pgid: i32) -> Vec<i32> {
        let mut pids = vec![0i32; 64];
        loop {
            let size = std::mem::size_of_val(&pids[..]);
            // SAFETY: the buffer is writable and `size` bytes long.
            let n = unsafe {
                libc::proc_listpids(
                    PROC_PGRP_ONLY,
                    pgid as u32,
                    pids.as_mut_ptr().cast(),
                    size as i32,
                )
            };
            let n = usize::try_from(n).unwrap_or(0) / size_of::<i32>();
            if n < pids.len() || n >= 1 << 16 {
                pids.truncate(n);
                pids.retain(|&p| p > 0);
                // Parents first, as in `/proc`: a child that ends meanwhile
                // would otherwise count twice, also through its parent.
                pids.sort_unstable();
                return pids;
            }
            pids = vec![0; pids.len() * 4];
        }
    }

    pub(super) fn sample(pgids: &[i32]) -> HashMap<i32, Sample> {
        let mut out = HashMap::new();
        for &pgid in pgids {
            let mut s = Sample::default();
            let mut single = 0;
            for r in members(pgid).into_iter().filter_map(rusage) {
                s.cpu_ms += cpu_ms(&r);
                // What Activity Monitor shows: without shared libraries.
                s.mem += r.ri_phys_footprint;
                single = single.max(r.ri_lifetime_max_phys_footprint);
            }
            // The system remembers the peak of each process.
            s.mem = s.mem.max(single);
            if s != Sample::default() {
                out.insert(pgid, s);
            }
        }
        out
    }

    pub(super) fn exited(pid: i32) -> std::io::Result<Option<Option<Sample>>> {
        // SAFETY: plain data, zeroes are valid.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let flags = libc::WEXITED | libc::WNOWAIT | libc::WNOHANG;
        // SAFETY: `info` is writable; WNOWAIT leaves the child to be reaped.
        let rc = unsafe { libc::waitid(libc::P_PID, pid as libc::id_t, &mut info, flags) };
        if !super::has_exited(rc.into(), &info)? {
            return Ok(None);
        }
        // The memory would be that of the shell alone.
        Ok(Some(rusage(pid).map(|r| Sample {
            cpu_ms: cpu_ms(&r),
            mem: 0,
        })))
    }
}

/// The parts of `/proc` that are read, kept apart to be tested anywhere.
#[cfg(any(target_os = "linux", test))]
mod procfs {
    /// From `/proc/<pid>/stat`: the process group, and the CPU ticks of the
    /// process and the children it waited for. The name in the second field
    /// can contain anything, also spaces and `)`.
    pub(super) fn stat(s: &str) -> Option<(i32, u64)> {
        let mut f = s[s.rfind(')')? + 1..].split_ascii_whitespace();
        let pgid = f.nth(2)?.parse().ok()?;
        let mut ticks = 0u64;
        for t in [f.nth(8), f.next(), f.next(), f.next()] {
            ticks = ticks.saturating_add(t?.parse().ok()?);
        }
        Some((pgid, ticks))
    }

    /// From `/proc/<pid>/status`: bytes of private and of shared memory.
    /// Mapped files are left out, since the system can drop them.
    pub(super) fn memory(s: &str) -> Option<(u64, u64)> {
        let get = |key: &str| -> Option<u64> {
            let line = s.lines().find_map(|l| l.strip_prefix(key))?;
            let kib: u64 = line.split_ascii_whitespace().next()?.parse().ok()?;
            kib.checked_mul(1024)
        };
        Some((get("RssAnon:")?, get("RssShmem:").unwrap_or(0)))
    }
}

#[cfg(target_os = "linux")]
mod sys {
    use super::{procfs, unix::Sample};
    use std::collections::HashMap;

    fn ms_per_tick() -> f64 {
        // SAFETY: only reads a constant of the system.
        let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        1000.0 / if hz > 0 { hz as f64 } else { 100.0 }
    }

    pub(super) fn sample(pgids: &[i32]) -> HashMap<i32, Sample> {
        // Ticks, private memory, and the largest shared memory: processes of
        // one task usually share the same.
        let mut sums: HashMap<i32, (u64, u64, u64)> = HashMap::new();
        for e in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
            let name = e.file_name();
            if !name.as_encoded_bytes()[0].is_ascii_digit() {
                continue;
            }
            // Processes come and go while this looks.
            let read = |file: &str| {
                let b = std::fs::read(e.path().join(file)).ok()?;
                Some(String::from_utf8_lossy(&b).into_owned())
            };
            let Some((pgid, ticks)) = read("stat").and_then(|s| procfs::stat(&s)) else {
                continue;
            };
            if !pgids.contains(&pgid) {
                continue;
            }
            let sum = sums.entry(pgid).or_default();
            sum.0 += ticks;
            if let Some((private, shared)) = read("status").and_then(|s| procfs::memory(&s)) {
                sum.1 += private;
                sum.2 = sum.2.max(shared);
            }
        }
        let per_tick = ms_per_tick();
        sums.into_iter()
            .map(|(pgid, (ticks, private, shared))| {
                let s = Sample {
                    cpu_ms: (ticks as f64 * per_tick) as u64,
                    mem: private + shared,
                };
                (pgid, s)
            })
            .collect()
    }

    pub(super) fn exited(pid: i32) -> std::io::Result<Option<Option<Sample>>> {
        // SAFETY: plain data, zeroes are valid.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: as above.
        let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
        let flags = libc::WEXITED | libc::WNOWAIT | libc::WNOHANG;
        // The system call has a fifth argument that `libc::waitid` hides.
        // SAFETY: both structs are writable and have the kernel's layout on
        // 64-bit systems (elsewhere none is passed); WNOWAIT leaves the
        // child to be reaped.
        let rc = unsafe {
            let ru: *mut libc::rusage = if cfg!(target_pointer_width = "64") {
                &mut ru
            } else {
                std::ptr::null_mut()
            };
            libc::syscall(
                libc::SYS_waitid,
                libc::P_PID,
                pid,
                &mut info as *mut libc::siginfo_t,
                flags,
                ru,
            )
        };
        if !super::has_exited(rc, &info)? {
            return Ok(None);
        }
        if cfg!(not(target_pointer_width = "64")) {
            return Ok(Some(None));
        }
        let ms = |t: libc::timeval| t.tv_sec as u64 * 1000 + t.tv_usec as u64 / 1000;
        let peak = ru.ru_maxrss as u64 * 1024;
        Ok(Some(Some(Sample {
            cpu_ms: ms(ru.ru_utime) + ms(ru.ru_stime),
            // Of the largest process, so only used if the task was too short
            // for a look. A process started by this one begins with this
            // one's peak, so a number up to that says nothing.
            mem: if peak > own_peak() { peak } else { 0 },
        })))
    }

    fn own_peak() -> u64 {
        // SAFETY: plain data, zeroes are valid.
        let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: writes to the struct passed in.
        unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
        ru.ru_maxrss as u64 * 1024
    }
}

/// Other Unix systems: nothing is known.
#[cfg(all(unix, not(any(target_os = "macos", target_os = "linux"))))]
mod sys {
    use super::unix::Sample;
    use std::collections::HashMap;

    pub(super) fn sample(_: &[i32]) -> HashMap<i32, Sample> {
        HashMap::new()
    }

    pub(super) fn exited(_: i32) -> std::io::Result<Option<Option<Sample>>> {
        Ok(Some(None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_proc() {
        let stat = "4711 (a) b (x) S 4700 4699 4699 0 -1 4194304 1 2 3 4 150 50 30 20 20 0 1 0 9";
        assert_eq!(procfs::stat(stat), Some((4699, 250)));
        assert_eq!(procfs::stat("4711 (sh) S 1"), None);
        assert_eq!(procfs::stat(""), None);
        let status = "Name:\tsh\nVmHWM:\t  999 kB\nVmRSS:\t  30 kB\nRssAnon:\t      10 kB\nRssFile:\t  20 kB\nRssShmem:\t       4 kB\n";
        assert_eq!(procfs::memory(status), Some((10240, 4096)));
        // A finished process has no memory lines.
        assert_eq!(procfs::memory("Name:\tsh\nState:\tZ (zombie)\n"), None);
    }

    #[test]
    fn rounds_up() {
        assert_eq!(
            [mib(0), mib(1), mib(1 << 20), mib((1 << 20) + 1)],
            [0, 1, 1, 2]
        );
    }

    #[cfg(unix)]
    #[test]
    fn combines_looks_and_the_end() {
        use super::unix::{summary, Sample};
        let s = |cpu_ms, mb: u64| {
            Some(Sample {
                cpu_ms,
                mem: mb << 20,
            })
        };
        let u = |cpu_ms, peak_mem_mb| {
            Some(TaskUsage {
                cpu_ms,
                peak_mem_mb,
            })
        };
        assert_eq!(summary(None, None), None);
        // The looks see the whole tree, the end only the largest process.
        assert_eq!(summary(s(900, 600), s(1000, 300)), u(Some(1000), Some(600)));
        assert_eq!(summary(s(900, 200), s(100, 300)), u(Some(900), Some(200)));
        assert_eq!(summary(None, s(10, 300)), u(Some(10), Some(300)));
        assert_eq!(summary(None, s(10, 0)), u(Some(10), None));
    }

    /// A shell in its own process group. It says `ready` after `setup`.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn ready(setup: &str) -> std::process::Child {
        use std::io::Read;
        use std::os::unix::process::CommandExt;
        let mut child = std::process::Command::new("sh")
            .args(["-c", setup])
            .process_group(0)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut buf = [0; 5];
        let out = child.stdout.as_mut().unwrap();
        out.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ready");
        child
    }

    /// What was not seen before a kill is lost, so there is a last look.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn looks_once_more_before_a_kill() {
        let mut child = ready(
            "perl -e '$| = 1; $n = 150 << 20; $x = \"a\" x $n; print \"ready\"; sleep 60'; true",
        );
        // Right after the start, no other look has happened.
        let usage = Meter::start(Some(child.id())).finish(true);
        // SAFETY: only sends a signal, to the group made above.
        unsafe { libc::killpg(child.id() as i32, libc::SIGKILL) };
        child.wait().unwrap();
        let mb = usage.unwrap().peak_mem_mb.unwrap();
        assert!((150..200).contains(&mb), "{mb} MiB");
    }

    /// Processes that ended before the look count through their parent.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn counts_cpu_of_children_that_have_ended() {
        // Computing, since asking for the time is mostly system time.
        let burn = "perl -e 'do { $i++ for 1..100000 } while (times)[0] < 0.4';";
        let mut child = ready(&format!("{burn} {burn} printf ready; sleep 60; true"));
        let usage = Meter::start(Some(child.id())).finish(true);
        // SAFETY: as above.
        unsafe { libc::killpg(child.id() as i32, libc::SIGKILL) };
        child.wait().unwrap();
        let ms = usage.unwrap().cpu_ms.unwrap();
        assert!((750..2000).contains(&ms), "{ms} ms");
    }
}
