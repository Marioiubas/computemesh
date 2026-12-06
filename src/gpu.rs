//! GPU detection for workers (1.2).
//!
//! * **NVIDIA**: `nvidia-smi --query-gpu=index,uuid,name,memory.total
//!   --format=csv,noheader,nounits`, bounded by [`NVIDIA_SMI_TIMEOUT`]. No
//!   NVML/CUDA library is linked; a machine without `nvidia-smi` (or where it
//!   fails) simply has no NVIDIA GPUs.
//! * **Apple Silicon**: one `metal` GPU named after the chip, with VRAM 0
//!   (unknown). Its memory is the machine's unified memory, which is already
//!   offered to the mesh as worker RAM (`mem_mb`); it is deliberately *not*
//!   reported a second time as VRAM. A job with a `--vram` requirement
//!   therefore never runs on it; reserve memory with `--mem` instead.
//! * Anything else (AMD, Intel, …) can be declared by hand with
//!   `cmesh worker --gpus N` / `--gpu-ids`, which creates `generic` devices
//!   with unknown VRAM when nothing was detected.

use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::protocol::{GpuInfo, NodeInfo, MAX_GPUS};

/// Longest `nvidia-smi` may run before it is killed and ignored (a wedged
/// driver can make it hang).
pub const NVIDIA_SMI_TIMEOUT: Duration = Duration::from_secs(5);

/// `GpuInfo::kind` of an NVIDIA device.
pub const KIND_CUDA: &str = "cuda";
/// `GpuInfo::kind` of an Apple Silicon GPU.
pub const KIND_METAL: &str = "metal";
/// `GpuInfo::kind` of a device declared by hand (`--gpus` / `--gpu-ids`
/// with nothing detected).
pub const KIND_GENERIC: &str = "generic";

/// Parses the output of `nvidia-smi --query-gpu=index,uuid,name,memory.total
/// --format=csv,noheader,nounits`. Tolerates surrounding whitespace, CRLF,
/// blank lines, commas inside the name and `[N/A]` / `N/A` memory (reported
/// as 0). Lines whose index does not parse (e.g. an error message printed
/// on stdout) are skipped, as are repeated indices.
pub fn parse_nvidia_smi(out: &str) -> Vec<GpuInfo> {
    let mut gpus: Vec<GpuInfo> = Vec::new();
    for line in out.lines() {
        let fields: Vec<&str> = line.split(',').map(str::trim).collect();
        if fields.len() < 4 {
            continue;
        }
        let Ok(index) = fields[0].parse::<u32>() else {
            continue;
        };
        if gpus.iter().any(|g| g.index == index) {
            continue;
        }
        // index, uuid, name (may itself contain commas), memory.total
        let name = fields[2..fields.len() - 1].join(", ");
        let vram_mb = parse_mib(fields[fields.len() - 1]);
        gpus.push(GpuInfo {
            index,
            name: if name.is_empty() {
                "NVIDIA GPU".into()
            } else {
                name
            },
            vram_mb,
            kind: KIND_CUDA.into(),
        });
    }
    gpus.truncate(MAX_GPUS);
    gpus
}

/// A MiB figure from `nvidia-smi` (`nounits`), or 0 for `[N/A]` and other
/// non-numbers. A fractional value is truncated.
fn parse_mib(s: &str) -> u64 {
    let s = s.trim();
    s.parse::<u64>()
        .ok()
        .or_else(|| {
            s.parse::<f64>()
                .ok()
                .filter(|f| f.is_finite() && *f >= 0.0)
                .map(|f| f as u64)
        })
        .unwrap_or(0)
}

/// Runs `program args` and returns its stdout if it exits successfully
/// within `timeout`; kills it otherwise. The bound is real: this never
/// waits past `timeout` for the child, its exit status or its stdout.
///
/// On Unix the child gets its own process group and the whole group is
/// killed at the deadline, so a wrapper (a shell shim, as `nvidia-smi`
/// often is in containers) cannot leave a grandchild holding stdout open.
/// Stdout is read on a helper thread that reports through a channel, and
/// after a kill the child is reaped on a detached thread: a process stuck
/// in the kernel (a wedged driver, the case the timeout is for) may never
/// die, and must not block worker start-up either.
fn run_with_timeout(program: &str, args: &[&str], timeout: Duration) -> Option<String> {
    let deadline = Instant::now() + timeout;
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let mut child = cmd.spawn().ok()?;
    // Read concurrently so a chatty child can't block on a full pipe while
    // we poll for its exit.
    let mut stdout = child.stdout.take()?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut s = String::new();
        let _ = tx.send(stdout.read_to_string(&mut s).map(|_| s));
    });
    let mut out: Option<std::io::Result<String>> = None;
    let mut status = None;
    loop {
        if out.is_none() {
            match rx.try_recv() {
                Ok(r) => out = Some(r),
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    out = Some(Err(std::io::ErrorKind::BrokenPipe.into()))
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
            }
        }
        if status.is_none() {
            match child.try_wait() {
                Ok(Some(st)) => status = Some(st),
                Ok(None) => {}
                Err(_) => break,
            }
        }
        if let (Some(_), Some(st)) = (&out, status) {
            return out.take().and_then(|r| r.ok()).filter(|_| st.success());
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
/// the group leader, see [`run_with_timeout`]). `alive`: the child itself
/// has not been reaped yet.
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

/// NVIDIA GPUs reported by `nvidia-smi` (empty if it is missing, fails or
/// times out).
pub fn detect_nvidia() -> Vec<GpuInfo> {
    run_with_timeout(
        "nvidia-smi",
        &[
            "--query-gpu=index,uuid,name,memory.total",
            "--format=csv,noheader,nounits",
        ],
        NVIDIA_SMI_TIMEOUT,
    )
    .map(|out| parse_nvidia_smi(&out))
    .unwrap_or_default()
}

/// The integrated GPU of an Apple Silicon Mac (empty elsewhere).
pub fn detect_apple() -> Vec<GpuInfo> {
    if !(cfg!(target_os = "macos") && cfg!(target_arch = "aarch64")) {
        return Vec::new();
    }
    let chip = run_with_timeout(
        "sysctl",
        &["-n", "machdep.cpu.brand_string"],
        Duration::from_secs(2),
    )
    .map(|s| s.trim().to_string())
    .filter(|s| !s.is_empty())
    .unwrap_or_else(|| "Apple Silicon".into());
    vec![GpuInfo {
        index: 0,
        name: format!("{chip} GPU"),
        vram_mb: 0,
        kind: KIND_METAL.into(),
    }]
}

/// Every GPU this machine has that ComputeMesh can detect: NVIDIA devices,
/// else the Apple Silicon GPU, else none.
pub fn detect() -> Vec<GpuInfo> {
    let nvidia = detect_nvidia();
    if !nvidia.is_empty() {
        return nvidia;
    }
    detect_apple()
}

fn generic(index: u32) -> GpuInfo {
    GpuInfo {
        index,
        name: "gpu".into(),
        vram_mb: 0,
        kind: KIND_GENERIC.into(),
    }
}

/// Applies the worker's `--gpus` (`count`: `None` = everything detected,
/// `Some(0)` = none) and `--gpu-ids` (`ids`) to the `detected` inventory.
///
/// * With GPUs detected, `--gpu-ids` keeps exactly those (each must exist)
///   and `--gpus N` keeps the first N (at least N must exist).
/// * With nothing detected, they *declare* devices ComputeMesh cannot see
///   (`generic`, unknown VRAM): `--gpu-ids 0,1` or `--gpus 2`.
pub fn select(
    detected: Vec<GpuInfo>,
    count: Option<u32>,
    ids: Option<&[u32]>,
) -> Result<Vec<GpuInfo>, String> {
    if count == Some(0) {
        if ids.is_some_and(|i| !i.is_empty()) {
            return Err("--gpus none cannot be combined with --gpu-ids".into());
        }
        return Ok(Vec::new());
    }
    let mut gpus = detected;
    if let Some(ids) = ids {
        let mut seen = std::collections::HashSet::new();
        if let Some(d) = ids.iter().find(|i| !seen.insert(**i)) {
            return Err(format!("--gpu-ids lists GPU {d} twice"));
        }
        gpus = if gpus.is_empty() {
            ids.iter().map(|&i| generic(i)).collect()
        } else {
            ids.iter()
                .map(|&i| {
                    gpus.iter().find(|g| g.index == i).cloned().ok_or_else(|| {
                        format!(
                            "--gpu-ids: no GPU {i} on this machine (detected: {})",
                            gpus.iter()
                                .map(|g| g.index.to_string())
                                .collect::<Vec<_>>()
                                .join(", ")
                        )
                    })
                })
                .collect::<Result<_, _>>()?
        };
    }
    if let Some(n) = count {
        let n = n as usize;
        if gpus.is_empty() {
            gpus = (0..n as u32).map(generic).collect();
        } else if gpus.len() < n {
            return Err(format!(
                "--gpus {n}: only {} GPU(s) available on this machine",
                gpus.len()
            ));
        } else {
            gpus.truncate(n);
        }
    }
    if gpus.len() > MAX_GPUS {
        return Err(format!("at most {MAX_GPUS} GPUs per worker"));
    }
    Ok(gpus)
}

/// Tags implied by a GPU inventory: `gpu` and `cuda` for NVIDIA, `metal`
/// for Apple Silicon, `gpu` for devices declared by hand. Apple's GPU does
/// *not* get `gpu`: in 1.x `--require gpu` was used for CUDA machines, and
/// an upgraded Mac must not start receiving those jobs.
pub fn auto_tags(gpus: &[GpuInfo]) -> Vec<&'static str> {
    let mut tags = Vec::new();
    let mut add = |t| {
        if !tags.contains(&t) {
            tags.push(t);
        }
    };
    for g in gpus {
        match g.kind.as_str() {
            KIND_CUDA => {
                add("gpu");
                add("cuda");
            }
            KIND_METAL => add("metal"),
            _ => add("gpu"),
        }
    }
    tags
}

/// Detects (unless `count == Some(0)`) and selects this worker's GPUs into
/// `info.gpus`, and adds the implied tags ([`auto_tags`]) that are not
/// already present. Tags the operator passed are kept as they are.
pub fn configure(
    info: &mut NodeInfo,
    count: Option<u32>,
    ids: Option<&[u32]>,
) -> Result<(), String> {
    let detected = if count == Some(0) {
        Vec::new()
    } else {
        detect()
    };
    info.gpus = select(detected, count, ids)?;
    for t in auto_tags(&info.gpus) {
        if !info.tags.iter().any(|x| x == t) {
            info.tags.push(t.into());
        }
    }
    Ok(())
}

/// Parses `--gpus`: a count, or `none` (= 0).
pub fn parse_count(s: &str) -> Result<u32, String> {
    let s = s.trim();
    if s.eq_ignore_ascii_case("none") {
        return Ok(0);
    }
    let n: u32 = s
        .parse()
        .map_err(|_| format!("expected a number of GPUs or `none`, got {s:?}"))?;
    if n as usize > MAX_GPUS {
        return Err(format!("at most {MAX_GPUS} GPUs per worker"));
    }
    Ok(n)
}

/// Parses `--gpu-ids`: comma-separated device indices, e.g. `0,2`.
pub fn parse_ids(s: &str) -> Result<Vec<u32>, String> {
    s.split(',')
        .map(|p| {
            p.trim()
                .parse::<u32>()
                .map_err(|_| format!("bad GPU index {p:?} in {s:?} (example: 0,2)"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cuda(index: u32, name: &str, vram_mb: u64) -> GpuInfo {
        GpuInfo {
            index,
            name: name.into(),
            vram_mb,
            kind: KIND_CUDA.into(),
        }
    }

    #[test]
    fn parses_single_gpu() {
        let out = "0, GPU-8f6e3c52-1b2a-4c3d-9e8f-0a1b2c3d4e5f, NVIDIA GeForce RTX 4090, 24564\n";
        assert_eq!(
            parse_nvidia_smi(out),
            vec![cuda(0, "NVIDIA GeForce RTX 4090", 24564)]
        );
    }

    #[test]
    fn parses_multiple_gpus_with_odd_whitespace_and_na() {
        let out = "\
0, GPU-aaaaaaaa-0000-0000-0000-000000000000, NVIDIA A100-SXM4-80GB, 81920\r
  1 ,GPU-bbbbbbbb-0000-0000-0000-000000000000,   NVIDIA A100-SXM4-80GB  ,81920   \r

2, GPU-cccccccc-0000-0000-0000-000000000000, NVIDIA A100 MIG 1g.10gb, [N/A]
3, GPU-dddddddd-0000-0000-0000-000000000000, Tesla T4, N/A
\t4,\tGPU-eeeeeeee-0000-0000-0000-000000000000,\tQuadro RTX 6000, 24576.0
";
        assert_eq!(
            parse_nvidia_smi(out),
            vec![
                cuda(0, "NVIDIA A100-SXM4-80GB", 81920),
                cuda(1, "NVIDIA A100-SXM4-80GB", 81920),
                cuda(2, "NVIDIA A100 MIG 1g.10gb", 0),
                cuda(3, "Tesla T4", 0),
                cuda(4, "Quadro RTX 6000", 24576),
            ]
        );
    }

    #[test]
    fn skips_garbage_and_handles_commas_in_names() {
        let out = "\
NVIDIA-SMI has failed because it couldn't communicate with the NVIDIA driver.
0, GPU-x, Weird, Name, With Commas, 8192
0, GPU-y, Duplicate index, 1
not-a-number, GPU-z, X, 1
1, GPU-q, , 4096
2, too-short
";
        assert_eq!(
            parse_nvidia_smi(out),
            vec![
                cuda(0, "Weird, Name, With Commas", 8192),
                cuda(1, "NVIDIA GPU", 4096),
            ]
        );
        assert!(parse_nvidia_smi("").is_empty());
        assert!(parse_nvidia_smi("No devices were found\n").is_empty());
    }

    #[test]
    fn selection_restricts_or_declares() {
        let det = vec![cuda(0, "a", 1), cuda(1, "b", 2), cuda(2, "c", 3)];
        assert_eq!(select(det.clone(), None, None).unwrap(), det);
        assert!(select(det.clone(), Some(0), None).unwrap().is_empty());
        assert_eq!(select(det.clone(), Some(2), None).unwrap(), det[..2]);
        assert!(select(det.clone(), Some(4), None).is_err());
        let picked = select(det.clone(), None, Some(&[2, 0])).unwrap();
        assert_eq!(picked, vec![det[2].clone(), det[0].clone()]);
        assert!(select(det.clone(), None, Some(&[5])).is_err());
        assert!(select(det.clone(), None, Some(&[1, 1])).is_err());
        assert!(select(det.clone(), Some(0), Some(&[1])).is_err());
        assert_eq!(
            select(det.clone(), Some(1), Some(&[2, 0])).unwrap(),
            vec![det[2].clone()]
        );
        // Nothing detected: declare generic devices.
        let declared = select(vec![], Some(2), None).unwrap();
        assert_eq!(declared.iter().map(|g| g.index).collect::<Vec<_>>(), [0, 1]);
        assert!(declared
            .iter()
            .all(|g| g.kind == KIND_GENERIC && g.vram_mb == 0));
        let declared = select(vec![], None, Some(&[3, 5])).unwrap();
        assert_eq!(declared.iter().map(|g| g.index).collect::<Vec<_>>(), [3, 5]);
        assert!(select(vec![], None, None).unwrap().is_empty());
    }

    #[test]
    fn tags_follow_the_hardware() {
        assert_eq!(
            auto_tags(&[cuda(0, "a", 1), cuda(1, "b", 1)]),
            ["gpu", "cuda"]
        );
        let mac = GpuInfo {
            index: 0,
            name: "Apple M2 GPU".into(),
            vram_mb: 0,
            kind: KIND_METAL.into(),
        };
        assert_eq!(auto_tags(&[mac]), ["metal"]);
        assert_eq!(auto_tags(&[generic(0)]), ["gpu"]);
        assert!(auto_tags(&[]).is_empty());
    }

    #[test]
    fn cli_values_parse() {
        assert_eq!(parse_count("none"), Ok(0));
        assert_eq!(parse_count("NONE"), Ok(0));
        assert_eq!(parse_count("3"), Ok(3));
        assert!(parse_count("-1").is_err());
        assert!(parse_count("1000").is_err());
        assert_eq!(parse_ids("0,2"), Ok(vec![0, 2]));
        assert_eq!(parse_ids(" 1 , 3 "), Ok(vec![1, 3]));
        assert!(parse_ids("0,,2").is_err());
        assert!(parse_ids("a").is_err());
    }

    #[test]
    fn missing_tool_means_no_gpus() {
        assert!(run_with_timeout("cmesh-no-such-tool-xyz", &[], Duration::from_secs(1)).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn hung_tool_is_killed() {
        let t = Instant::now();
        assert!(run_with_timeout("sleep", &["30"], Duration::from_millis(200)).is_none());
        assert!(t.elapsed() < Duration::from_secs(5));
    }

    /// Review 1.2: the timeout only kills the direct child. When it is a
    /// wrapper (a shell script shim, as `nvidia-smi` often is in containers)
    /// or leaves a helper holding stdout, `reader.join()` waits for the
    /// grandchild, so the "killed after 5 s" bound does not hold and
    /// `cmesh worker` start-up blocks. (A process stuck in the kernel on a
    /// wedged driver, the case the timeout is meant for, cannot be reaped by
    /// SIGKILL either, so `child.wait()` blocks the same way.)
    #[cfg(unix)]
    #[test]
    fn timeout_bounds_a_wrapper_that_forks() {
        let t = Instant::now();
        let r = run_with_timeout("sh", &["-c", "sleep 4; true"], Duration::from_millis(200));
        assert!(r.is_none());
        assert!(
            t.elapsed() < Duration::from_secs(2),
            "run_with_timeout(200 ms) returned after {:?}",
            t.elapsed()
        );
    }
}
