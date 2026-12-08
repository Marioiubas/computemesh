//! Machine discovery (1.3): what a worker reports about itself beyond its
//! GPUs (see [`crate::gpu`]), and the helpers `cmesh doctor` uses.
//!
//! * **CPU model:** `/proc/cpuinfo` on Linux, `sysctl` on macOS, the
//!   registry on Windows.
//! * **Memory:** `/proc/meminfo`, `sysctl hw.memsize`, or
//!   `GlobalMemoryStatusEx` on Windows (before 1.3 Windows workers reported
//!   0, unknown).
//! * **Model runtimes:** whether `llama-server`, `vllm` and `mlx_lm.server`
//!   are on the worker's `PATH`. A worker tags itself with each runtime it
//!   finds (`llama.cpp`, `vllm`, `mlx`), and runtime adapters require that
//!   tag, so a model service is only placed where its server can start.
//!
//! Nothing here installs anything, and every external command runs with a
//! timeout so a wedged tool cannot stall worker start-up.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// A model server ComputeMesh has an adapter for (or will have, see
/// [`crate::runtime`]), found by its executable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeBinary {
    /// The worker tag announcing it, which runtime adapters require.
    pub tag: &'static str,
    /// The executable looked for on `PATH`.
    pub program: &'static str,
    /// Arguments that print its version (stdout or stderr).
    pub version_args: &'static [&'static str],
}

/// Tag of a worker with llama.cpp's `llama-server` on its `PATH`.
pub const TAG_LLAMA_CPP: &str = "llama.cpp";

/// Runtimes a worker looks for at start-up.
pub const RUNTIMES: &[RuntimeBinary] = &[
    RuntimeBinary {
        tag: TAG_LLAMA_CPP,
        program: "llama-server",
        version_args: &["--version"],
    },
    RuntimeBinary {
        tag: "vllm",
        program: "vllm",
        version_args: &["--version"],
    },
    RuntimeBinary {
        tag: "mlx",
        program: "mlx_lm.server",
        version_args: &["--version"],
    },
];

/// The runtimes on this machine's `PATH`, with where each was found.
pub fn detect_runtimes() -> Vec<(RuntimeBinary, PathBuf)> {
    RUNTIMES
        .iter()
        .filter_map(|r| find_executable(r.program).map(|p| (*r, p)))
        .collect()
}

/// Adds the tag of every runtime found on `PATH` to `tags`, unless present.
pub fn add_runtime_tags(tags: &mut Vec<String>) {
    for (r, _) in detect_runtimes() {
        if !tags.iter().any(|t| t == r.tag) {
            tags.push(r.tag.to_string());
        }
    }
}

/// The first `program` on `PATH` that is an executable file (on Windows
/// also trying each `PATHEXT` extension), like `which`.
pub fn find_executable(program: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .filter(|dir| !dir.as_os_str().is_empty())
        .find_map(|dir| executable_in(&dir, program))
}

fn executable_in(dir: &Path, program: &str) -> Option<PathBuf> {
    #[cfg(windows)]
    {
        let exts = std::env::var("PATHEXT").unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".into());
        for ext in exts.split(';').filter(|e| !e.is_empty()) {
            let p = dir.join(format!("{program}{ext}"));
            if p.is_file() {
                return Some(p);
            }
        }
        None
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join(program);
        let meta = std::fs::metadata(&p).ok()?;
        (meta.is_file() && meta.permissions().mode() & 0o111 != 0).then_some(p)
    }
}

/// The first line of `program version_args` that looks like a version
/// (stdout and stderr both count: `llama-server` prints it on stderr).
/// Up to `timeout`: `vllm --version` imports PyTorch and can take seconds.
pub fn runtime_version(program: &Path, args: &[&str], timeout: Duration) -> Option<String> {
    let out = run(program.as_os_str(), args, timeout, true)?;
    out.lines()
        .map(str::trim)
        .find(|l| l.chars().any(|c| c.is_ascii_digit()))
        .map(|l| truncate(l, 80))
}

/// Model name of the CPU, if the OS reports one.
pub fn cpu_model() -> Option<String> {
    let model = cpu_model_raw()?;
    // Some x86 firmware pads the brand string with runs of spaces.
    let model = model.split_whitespace().collect::<Vec<_>>().join(" ");
    (!model.is_empty()).then(|| truncate(&model, crate::protocol::MAX_CPU_MODEL))
}

#[cfg(target_os = "linux")]
fn cpu_model_raw() -> Option<String> {
    parse_cpuinfo(&std::fs::read_to_string("/proc/cpuinfo").ok()?)
}

#[cfg(target_os = "macos")]
fn cpu_model_raw() -> Option<String> {
    run_with_timeout(
        "sysctl",
        &["-n", "machdep.cpu.brand_string"],
        Duration::from_secs(2),
    )
}

#[cfg(windows)]
fn cpu_model_raw() -> Option<String> {
    use windows_sys::Win32::System::Registry::{RegGetValueW, HKEY_LOCAL_MACHINE, RRF_RT_REG_SZ};
    let wide = |s: &str| s.encode_utf16().chain([0]).collect::<Vec<u16>>();
    let key = wide(r"HARDWARE\DESCRIPTION\System\CentralProcessor\0");
    let value = wide("ProcessorNameString");
    let mut buf = [0u16; 256];
    let mut len = (buf.len() * 2) as u32;
    // SAFETY: the key and value names are NUL-terminated UTF-16; `buf` is
    // writable for `len` bytes, and RegGetValueW writes at most that many.
    let rc = unsafe {
        RegGetValueW(
            HKEY_LOCAL_MACHINE,
            key.as_ptr(),
            value.as_ptr(),
            RRF_RT_REG_SZ,
            std::ptr::null_mut(),
            buf.as_mut_ptr().cast(),
            &mut len,
        )
    };
    if rc != 0 {
        return None;
    }
    let chars = (len as usize / 2).min(buf.len());
    let s = String::from_utf16_lossy(&buf[..chars]);
    Some(s.trim_end_matches('\0').to_string())
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn cpu_model_raw() -> Option<String> {
    None
}

/// The CPU model in `/proc/cpuinfo`: `model name` (x86, most ARM servers),
/// else `Model` (Raspberry Pi and other boards, which name the board).
pub fn parse_cpuinfo(cpuinfo: &str) -> Option<String> {
    let field = |name: &str| {
        cpuinfo.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            (k.trim() == name && !v.trim().is_empty()).then(|| v.trim().to_string())
        })
    };
    field("model name").or_else(|| field("Model"))
}

/// Total physical memory in MiB, if the OS reports it.
pub fn total_memory_mb() -> Option<u64> {
    total_memory_bytes().map(|b| b / (1024 * 1024))
}

#[cfg(target_os = "linux")]
fn total_memory_bytes() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let line = meminfo.lines().find(|l| l.starts_with("MemTotal:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

#[cfg(target_os = "macos")]
fn total_memory_bytes() -> Option<u64> {
    run_with_timeout("sysctl", &["-n", "hw.memsize"], Duration::from_secs(2))?
        .trim()
        .parse()
        .ok()
}

#[cfg(windows)]
fn total_memory_bytes() -> Option<u64> {
    use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};
    // SAFETY: MEMORYSTATUSEX is plain data; dwLength must be set before the
    // call, which fills in the rest.
    unsafe {
        let mut st: MEMORYSTATUSEX = std::mem::zeroed();
        st.dwLength = std::mem::size_of::<MEMORYSTATUSEX>() as u32;
        (GlobalMemoryStatusEx(&mut st) != 0).then_some(st.ullTotalPhys)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn total_memory_bytes() -> Option<u64> {
    None
}

/// `s` cut to at most `max` bytes on a character boundary.
pub fn truncate(s: &str, max: usize) -> String {
    let mut end = s.len().min(max);
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

/// Runs `program args` and returns its stdout if it exits successfully
/// within `timeout`; kills it otherwise. See [`run`].
pub fn run_with_timeout(program: &str, args: &[&str], timeout: Duration) -> Option<String> {
    run(program.as_ref(), args, timeout, false)
}

/// Runs `program args` and returns its stdout (followed by its stderr when
/// `with_stderr`) if it exits successfully within `timeout`; kills it
/// otherwise. The bound is real: this never waits past `timeout` for the
/// child, its exit status or its output.
///
/// On Unix the child gets its own process group and the whole group is
/// killed at the deadline, so a wrapper (a shell shim, as `nvidia-smi`
/// often is in containers) cannot leave a grandchild holding a pipe open.
/// Output is read on helper threads that report through channels, and
/// after a kill the child is reaped on a detached thread: a process stuck
/// in the kernel (a wedged driver, the case the timeout is for) may never
/// die, and must not block worker start-up either.
pub fn run(
    program: &std::ffi::OsStr,
    args: &[&str],
    timeout: Duration,
    with_stderr: bool,
) -> Option<String> {
    let deadline = Instant::now() + timeout;
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(if with_stderr {
            Stdio::piped()
        } else {
            Stdio::null()
        });
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let mut child = cmd.spawn().ok()?;
    // Read concurrently so a chatty child can't block on a full pipe while
    // we poll for its exit.
    let mut readers = Vec::new();
    let pipes: Vec<Box<dyn Read + Send>> = [
        child
            .stdout
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>),
        child
            .stderr
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>),
    ]
    .into_iter()
    .flatten()
    .collect();
    for mut pipe in pipes {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = tx.send(
                pipe.read_to_end(&mut buf)
                    .map(|_| String::from_utf8_lossy(&buf).into_owned()),
            );
        });
        readers.push((rx, None::<std::io::Result<String>>));
    }
    let mut status = None;
    loop {
        for (rx, out) in &mut readers {
            if out.is_none() {
                match rx.try_recv() {
                    Ok(r) => *out = Some(r),
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        *out = Some(Err(std::io::ErrorKind::BrokenPipe.into()))
                    }
                    Err(std::sync::mpsc::TryRecvError::Empty) => {}
                }
            }
        }
        if status.is_none() {
            match child.try_wait() {
                Ok(Some(st)) => status = Some(st),
                Ok(None) => {}
                Err(_) => break,
            }
        }
        if let Some(st) = status {
            if readers.iter().all(|(_, o)| o.is_some()) {
                if !st.success() {
                    return None;
                }
                let mut all = String::new();
                for (_, out) in readers {
                    all.push_str(&out?.ok()?);
                }
                return Some(all);
            }
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    // Timed out (or `try_wait` failed): kill everything it started and
    // let the reaping happen in the background.
    kill_tree(&mut child, status.is_none());
    if status.is_none() {
        std::thread::spawn(move || {
            let _ = child.wait();
        });
    }
    None
}

/// Kills `child` and, on Unix, every process in its process group (it is
/// the group leader, see [`run`]). `alive`: the child itself has not been
/// reaped yet.
fn kill_tree(child: &mut std::process::Child, alive: bool) {
    #[cfg(unix)]
    {
        if let Ok(pgid) = libc::pid_t::try_from(child.id()) {
            // SAFETY: plain syscall; a negative pid names the process group
            // the child leads. Its id cannot have been reused while the
            // child is unreaped, nor while any process of its group lives.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }
    if alive {
        let _ = child.kill();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpuinfo_x86_and_boards() {
        let x86 = "processor\t: 0\nvendor_id\t: GenuineIntel\nmodel name\t: Intel(R) Core(TM) i7-8700 CPU @ 3.20GHz\n";
        assert_eq!(
            parse_cpuinfo(x86).as_deref(),
            Some("Intel(R) Core(TM) i7-8700 CPU @ 3.20GHz")
        );
        let pi = "processor\t: 0\nBogoMIPS\t: 108.00\n\nHardware\t: BCM2835\nModel\t\t: Raspberry Pi 4 Model B Rev 1.4\n";
        assert_eq!(
            parse_cpuinfo(pi).as_deref(),
            Some("Raspberry Pi 4 Model B Rev 1.4")
        );
        assert_eq!(parse_cpuinfo("model name\t:\nModel :  \n"), None);
        assert_eq!(parse_cpuinfo(""), None);
    }

    #[test]
    fn this_machine_reports_memory_and_cpu() {
        // CI runs on Linux, macOS and Windows, all of which report both.
        if cfg!(any(target_os = "linux", target_os = "macos", windows)) {
            assert!(total_memory_mb().is_some_and(|m| m > 0));
            #[cfg(not(target_os = "linux"))]
            assert!(cpu_model().is_some());
        }
    }

    #[test]
    fn truncates_on_char_boundaries() {
        assert_eq!(truncate("héllo", 2), "h");
        assert_eq!(truncate("abc", 10), "abc");
    }

    #[cfg(unix)]
    #[test]
    fn finds_executables_on_path_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("cmesh-which-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let exe = dir.join("cmesh-fake-tool");
        std::fs::write(&exe, "#!/bin/sh\necho 'version: 4321 (abc)' >&2\n").unwrap();
        std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
        let plain = dir.join("cmesh-not-exec");
        std::fs::write(&plain, "").unwrap();
        assert_eq!(executable_in(&dir, "cmesh-fake-tool"), Some(exe.clone()));
        assert_eq!(executable_in(&dir, "cmesh-not-exec"), None);
        assert_eq!(executable_in(&dir, "cmesh-missing"), None);
        // The version is read from stderr.
        assert_eq!(
            runtime_version(&exe, &["--version"], Duration::from_secs(5)).as_deref(),
            Some("version: 4321 (abc)")
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn run_collects_stdout_then_stderr() {
        let out = run(
            "sh".as_ref(),
            &["-c", "echo out; echo err >&2"],
            Duration::from_secs(5),
            true,
        )
        .unwrap();
        assert_eq!(out, "out\nerr\n");
        assert_eq!(
            run_with_timeout(
                "sh",
                &["-c", "echo out; echo err >&2"],
                Duration::from_secs(5)
            )
            .as_deref(),
            Some("out\n")
        );
        assert!(run_with_timeout("sh", &["-c", "exit 3"], Duration::from_secs(5)).is_none());
    }
}
