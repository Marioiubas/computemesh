//! `cmesh doctor` (1.3): checks a machine's setup and, optionally, its
//! connection to a coordinator, and says what to fix.
//!
//! Every check has a level: `ok`, `info` (nothing wrong, but worth
//! knowing), `warn` (works, but probably not as intended) or `fail` (will not
//! work). `cmesh doctor` exits 1 if any check failed, else 0. `--json`
//! prints the [`Report`] as JSON for scripts.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Serialize;

use crate::protocol::{features, GpuInfo};

/// How long `<runtime> --version` may take (`vllm` imports PyTorch).
pub const VERSION_TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Ok,
    Info,
    Warn,
    Fail,
}

#[derive(Debug, Clone, Serialize)]
pub struct Check {
    pub section: &'static str,
    pub level: Level,
    pub name: String,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    /// Version of the `cmesh` that ran the checks.
    pub version: String,
    pub checks: Vec<Check>,
}

impl Default for Report {
    fn default() -> Self {
        Self::new()
    }
}

impl Report {
    pub fn new() -> Self {
        Self {
            version: env!("CARGO_PKG_VERSION").to_string(),
            checks: Vec::new(),
        }
    }

    fn add(&mut self, section: &'static str, level: Level, name: &str, detail: impl Into<String>) {
        self.checks.push(Check {
            section,
            level,
            name: name.to_string(),
            detail: detail.into(),
        });
    }

    /// Did any check fail?
    pub fn failed(&self) -> bool {
        self.checks.iter().any(|c| c.level == Level::Fail)
    }

    /// The report as text, one line per check, grouped by section.
    pub fn to_text(&self) -> String {
        let mut out = format!("ComputeMesh {} doctor\n", self.version);
        let mut section = "";
        for c in &self.checks {
            if c.section != section {
                section = c.section;
                out.push_str(&format!("\n{section}\n"));
            }
            let level = match c.level {
                Level::Ok => "ok  ",
                Level::Info => "--  ",
                Level::Warn => "WARN",
                Level::Fail => "FAIL",
            };
            out.push_str(&format!("  {level}  {:<12} {}\n", c.name, c.detail));
        }
        let (warn, fail) = self.checks.iter().fold((0, 0), |(w, f), c| match c.level {
            Level::Warn => (w + 1, f),
            Level::Fail => (w, f + 1),
            _ => (w, f),
        });
        out.push_str(&format!(
            "\n{}\n",
            match (warn, fail) {
                (0, 0) => "No problems found.".to_string(),
                (w, 0) => format!("{w} warning(s)."),
                (w, f) => format!("{f} failed check(s), {w} warning(s)."),
            }
        ));
        out
    }

    /// This machine: platform, CPU, memory, GPUs and model runtimes.
    pub fn check_machine(&mut self) {
        const S: &str = "Machine";
        self.add(
            S,
            Level::Ok,
            "platform",
            format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH),
        );
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
        match crate::hardware::cpu_model() {
            Some(m) => self.add(S, Level::Ok, "cpu", format!("{m}, {cpus} logical CPUs")),
            None => self.add(
                S,
                Level::Info,
                "cpu",
                format!("model unknown, {cpus} logical CPUs"),
            ),
        }
        match crate::hardware::total_memory_mb() {
            Some(mb) if mb > 0 => self.add(
                S,
                Level::Ok,
                "memory",
                format!("{:.1} GiB", mb as f64 / 1024.0),
            ),
            _ => self.add(
                S,
                Level::Warn,
                "memory",
                "unknown: this worker offers no memory to jobs that reserve it \
                 (set it with `cmesh worker --memory <MiB>`)",
            ),
        }

        const G: &str = "GPUs";
        let gpus = crate::gpu::detect();
        for g in &gpus {
            self.add(G, Level::Ok, &format!("gpu {}", g.index), gpu_text(g));
        }
        let smi = crate::hardware::find_executable("nvidia-smi");
        if gpus.is_empty() {
            if let Some(p) = &smi {
                self.add(
                    G,
                    Level::Warn,
                    "nvidia",
                    format!(
                        "{} is installed but reported no GPUs (driver not loaded?): \
                         run it by hand to see why",
                        p.display()
                    ),
                );
            } else {
                self.add(
                    G,
                    Level::Info,
                    "none",
                    "no NVIDIA or Apple Silicon GPU detected; declare others \
                     (e.g. AMD) with `cmesh worker --gpus N`",
                );
            }
        }

        const R: &str = "Runtimes";
        let found = crate::hardware::detect_runtimes();
        // `--version` can be slow (vllm imports PyTorch): ask all at once.
        let versions: Vec<_> = found
            .iter()
            .map(|(r, path)| {
                let (path, args) = (path.clone(), r.version_args);
                std::thread::spawn(move || {
                    crate::hardware::runtime_version(&path, args, VERSION_TIMEOUT)
                })
            })
            .collect();
        let mut versions = versions.into_iter().map(|h| h.join().ok().flatten());
        for r in crate::hardware::RUNTIMES {
            match found.iter().find(|(f, _)| f.tag == r.tag) {
                Some((_, path)) => {
                    let version = versions.next().flatten();
                    self.add(
                        R,
                        Level::Ok,
                        r.tag,
                        format!(
                            "{}{} (worker tag `{}`)",
                            path.display(),
                            version.map(|v| format!(", {v}")).unwrap_or_default(),
                            r.tag
                        ),
                    );
                }
                None => self.add(
                    R,
                    Level::Info,
                    r.tag,
                    if r.tag == crate::hardware::TAG_LLAMA_CPP {
                        format!(
                            "`{}` not on PATH: `cmesh service run --runtime llama.cpp` \
                             replicas are not placed on this worker",
                            r.program
                        )
                    } else {
                        format!(
                            "`{}` not on PATH (adapter planned for a later release)",
                            r.program
                        )
                    },
                ),
            }
        }
    }

    /// The worker state directory `dir` and whether a worker's tasks could
    /// read a coordinator's credentials (`readable_credentials`, found by
    /// the caller).
    pub fn check_worker(&mut self, dir: &Path, readable_credentials: Option<PathBuf>) {
        const S: &str = "Worker";
        #[cfg(unix)]
        {
            // SAFETY: geteuid has no preconditions and cannot fail.
            if unsafe { libc::geteuid() } == 0 {
                self.add(
                    S,
                    Level::Warn,
                    "user",
                    "running as root: a worker started here runs every task as root; \
                     use a dedicated unprivileged user",
                );
            }
        }
        match std::fs::metadata(dir) {
            Ok(m) if !m.is_dir() => self.add(
                S,
                Level::Fail,
                "state dir",
                format!("{} exists but is not a directory", dir.display()),
            ),
            Ok(m) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mode = m.permissions().mode() & 0o777;
                    if mode & 0o077 != 0 {
                        self.add(
                            S,
                            Level::Warn,
                            "state dir",
                            format!(
                                "{} has mode {mode:o}: other users can look into it; \
                                 `chmod 700` it",
                                dir.display()
                            ),
                        );
                    } else {
                        self.add(
                            S,
                            Level::Ok,
                            "state dir",
                            format!("{} (private)", dir.display()),
                        );
                    }
                }
                #[cfg(not(unix))]
                {
                    let _ = m;
                    self.add(S, Level::Ok, "state dir", dir.display().to_string());
                }
            }
            Err(_) => self.add(
                S,
                Level::Info,
                "state dir",
                format!(
                    "{} does not exist yet; the worker creates it (private)",
                    dir.display()
                ),
            ),
        }
        match readable_credentials {
            Some(c) => self.add(
                S,
                Level::Warn,
                "isolation",
                format!(
                    "a worker run as this user lets its tasks read the coordinator \
                     credentials in {}: run workers as a separate OS user",
                    c.display()
                ),
            ),
            None => self.add(
                S,
                Level::Ok,
                "isolation",
                "no coordinator credentials readable in the usual places",
            ),
        }
    }

    /// Connects to the coordinator at `addr`, pinning `fingerprint`, and,
    /// with an admin `token`, logs in and lists its features.
    pub async fn check_coordinator(&mut self, addr: &str, fingerprint: &str, token: Option<&str>) {
        const S: &str = "Coordinator";
        let fp = match crate::transport::parse_fingerprint(fingerprint) {
            Ok(fp) => fp,
            Err(e) => {
                self.add(S, Level::Fail, "fingerprint", format!("{e:#}"));
                return;
            }
        };
        match crate::transport::connect(addr, &fp).await {
            Ok(_) => self.add(
                S,
                Level::Ok,
                "connection",
                format!("reached {addr} over TLS 1.3; certificate fingerprint matches"),
            ),
            Err(e) => {
                self.add(S, Level::Fail, "connection", format!("{e:#}"));
                return;
            }
        }
        let Some(token) = token else {
            self.add(
                S,
                Level::Info,
                "admin token",
                "not given; pass --token (or CMESH_ADMIN_TOKEN) to also check it \
                 and the coordinator's features",
            );
            return;
        };
        match crate::client::Client::connect(addr, &fp, token).await {
            Ok(c) => {
                self.add(
                    S,
                    Level::Ok,
                    "admin token",
                    format!("accepted; features: {}", c.features().join(", ")),
                );
                for (f, what) in [
                    (features::SERVICES, "services (1.3)"),
                    (features::GPUS, "GPU scheduling (1.2)"),
                    (features::DEPENDENCIES, "job dependencies (1.2)"),
                ] {
                    if !c.supports(f) {
                        self.add(
                            S,
                            Level::Warn,
                            "version",
                            format!("coordinator does not support {what}: upgrade it"),
                        );
                    }
                }
            }
            Err(e) => self.add(S, Level::Fail, "admin token", format!("{e:#}")),
        }
    }
}

fn gpu_text(g: &GpuInfo) -> String {
    let mut parts = vec![g.kind.clone()];
    parts.push(if g.vram_mb == 0 {
        "VRAM unknown/shared".to_string()
    } else {
        format!("{:.0} GiB", g.vram_mb as f64 / 1024.0)
    });
    if let Some(d) = &g.driver {
        parts.push(format!("driver {d}"));
    }
    if let Some(c) = &g.compute_capability {
        parts.push(format!("compute {c}"));
    }
    format!("{} ({})", g.name, parts.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_levels_and_text() {
        let mut r = Report::new();
        r.add("A", Level::Ok, "one", "fine");
        r.add("A", Level::Warn, "two", "hmm");
        assert!(!r.failed());
        let t = r.to_text();
        assert!(t.contains("\nA\n  ok    one          fine\n"), "{t}");
        assert!(t.contains("WARN  two"), "{t}");
        assert!(t.ends_with("1 warning(s).\n"), "{t}");
        r.add("B", Level::Fail, "three", "broken");
        assert!(r.failed());
        let j = serde_json::to_value(&r).unwrap();
        assert_eq!(j["checks"][2]["level"], "fail");
        assert_eq!(j["checks"][2]["section"], "B");
    }

    #[test]
    fn machine_checks_run_here() {
        let mut r = Report::new();
        r.check_machine();
        assert!(r.checks.iter().any(|c| c.name == "platform"));
        assert!(r.checks.iter().any(|c| c.section == "Runtimes"));
        assert!(!r.failed());
    }

    #[cfg(unix)]
    #[test]
    fn worker_state_dir_modes() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("cmesh-doctor-{}", std::process::id()));
        let level = |r: &Report| {
            r.checks
                .iter()
                .find(|c| c.name == "state dir")
                .unwrap()
                .level
        };
        let mut r = Report::new();
        r.check_worker(&dir, None);
        assert_eq!(level(&r), Level::Info);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut r = Report::new();
        r.check_worker(&dir, Some(PathBuf::from("/x/credentials.json")));
        assert_eq!(level(&r), Level::Warn);
        assert!(r
            .checks
            .iter()
            .any(|c| c.name == "isolation" && c.level == Level::Warn));
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut r = Report::new();
        r.check_worker(&dir, None);
        assert_eq!(level(&r), Level::Ok);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn unreachable_coordinator_fails() {
        let mut r = Report::new();
        r.check_coordinator("127.0.0.1:1", &"ab".repeat(32), None)
            .await;
        assert!(r.failed());
        let mut r = Report::new();
        r.check_coordinator("127.0.0.1:1", "not-a-fingerprint", None)
            .await;
        assert_eq!(r.checks[0].name, "fingerprint");
    }
}
