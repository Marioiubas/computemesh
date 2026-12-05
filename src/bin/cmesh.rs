use std::path::PathBuf;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use computemesh::client::{Client, ServerError};
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{features, generate_token, JobSpec, JobView, MAX_REQUEST_ID};
use computemesh::transport::parse_fingerprint;
use computemesh::worker::{self, WorkerConfig};

#[derive(Parser)]
#[command(
    name = "cmesh",
    version,
    about = "Turn the computers you own into one compute cluster",
    long_about = None
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Args, Clone)]
struct Conn {
    /// Coordinator address.
    #[arg(
        short,
        long,
        env = "CMESH_COORDINATOR",
        default_value = "127.0.0.1:7878"
    )]
    coordinator: String,
    /// Coordinator certificate fingerprint (`sha256:…`) printed by
    /// `cmesh coordinator`. The connection is refused if it doesn't match.
    #[arg(short, long, env = "CMESH_FINGERPRINT")]
    fingerprint: String,
    /// Admin token printed by `cmesh coordinator`.
    #[arg(short, long, env = "CMESH_ADMIN_TOKEN", hide_env_values = true)]
    token: String,
}

fn default_state_dir() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".computemesh")
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the coordinator (one per mesh).
    Coordinator {
        #[arg(short, long, default_value = "0.0.0.0:7878")]
        listen: String,
        /// Where the TLS identity, credentials and job database live
        /// (default: ~/.computemesh).
        #[arg(long, env = "CMESH_STATE_DIR")]
        state_dir: Option<PathBuf>,
        /// Seconds without a heartbeat before a worker is declared dead.
        #[arg(long, default_value_t = 15)]
        heartbeat_timeout: u64,
        /// Replace both tokens, locking out every existing worker and client.
        #[arg(long)]
        rotate_credentials: bool,
        /// Finished jobs to keep (older ones are deleted).
        #[arg(long, default_value_t = 1000)]
        max_finished_jobs: usize,
        /// Delete finished jobs after this many hours.
        #[arg(long, default_value_t = 168)]
        finished_ttl_hours: u64,
        /// fsync every commit so acknowledged jobs survive power loss.
        #[arg(long)]
        durable_fsync: bool,
    },
    /// Join this machine to a mesh as a worker.
    Worker {
        /// Coordinator address.
        #[arg(
            short,
            long,
            env = "CMESH_COORDINATOR",
            default_value = "127.0.0.1:7878"
        )]
        coordinator: String,
        /// Coordinator certificate fingerprint printed by `cmesh coordinator`.
        #[arg(short, long, env = "CMESH_FINGERPRINT")]
        fingerprint: String,
        /// Worker token printed by `cmesh coordinator`.
        #[arg(short, long, env = "CMESH_WORKER_TOKEN", hide_env_values = true)]
        token: String,
        /// Memory (MiB) to offer to the mesh (default: all physical memory).
        #[arg(long)]
        memory: Option<u64>,
        /// Concurrent task slots (default: logical CPU count).
        #[arg(short, long)]
        slots: Option<u32>,
        /// Capability tags, e.g. --tag gpu --tag blender.
        #[arg(long = "tag")]
        tags: Vec<String>,
        /// Display name (default: hostname).
        #[arg(short, long)]
        name: Option<String>,
    },
    /// Submit a batch job: one task per index in --range.
    Submit {
        #[command(flatten)]
        conn: Conn,
        /// Inclusive index range, e.g. 1:300. Each index becomes one task.
        #[arg(short, long, default_value = "0:0")]
        range: String,
        #[arg(long, default_value_t = 1)]
        step: i64,
        #[arg(short, long)]
        name: Option<String>,
        /// Slots each task occupies.
        #[arg(long, default_value_t = 1)]
        cpus: u32,
        /// Memory (MiB) reserved per running task; a machine only runs as
        /// many tasks as its memory allows. Bookkeeping, not an OS limit.
        #[arg(long, default_value_t = 0)]
        mem: u64,
        /// Only use machines with at least this much total memory (MiB).
        #[arg(long, default_value_t = 0)]
        min_mem: u64,
        /// Only run on workers that have this tag (repeatable).
        #[arg(long = "require")]
        require_tags: Vec<String>,
        /// Attempts per task before it is marked failed.
        #[arg(long, default_value_t = 3)]
        attempts: u32,
        /// Kill a task after this many seconds.
        #[arg(long)]
        timeout: Option<u64>,
        /// Working directory on the worker.
        #[arg(long)]
        cwd: Option<String>,
        /// Extra environment variables, KEY=VALUE (repeatable).
        #[arg(short, long = "env")]
        env: Vec<String>,
        /// Block until the job finishes, showing progress.
        #[arg(short, long)]
        wait: bool,
        /// Idempotency key (up to 128 bytes). Submitting again with the same
        /// key returns the existing job instead of creating a duplicate, for
        /// as long as that job is retained. Default: a random key per
        /// invocation, used to retry once safely if the connection fails
        /// after the request was sent.
        #[arg(long)]
        request_id: Option<String>,
        /// Command template; `{i}` is the task index, `{job}` the job id.
        #[arg(required = true, trailing_var_arg = true)]
        command: Vec<String>,
    },
    /// Show workers and jobs.
    Status {
        #[command(flatten)]
        conn: Conn,
    },
    /// Show one job's tasks and their output.
    Job {
        #[command(flatten)]
        conn: Conn,
        id: u64,
        /// Only show failed tasks.
        #[arg(long)]
        failed: bool,
        /// Print each task's captured stdout/stderr tail.
        #[arg(short, long)]
        output: bool,
        /// Show at most this many tasks.
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Wait for a job to finish.
    Wait {
        #[command(flatten)]
        conn: Conn,
        id: u64,
    },
    /// Cancel a job: drop its pending tasks and kill its running ones.
    Cancel {
        #[command(flatten)]
        conn: Conn,
        id: u64,
    },
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("CMESH_LOG")
                .unwrap_or_else(|_| "info".into()),
        )
        .with_target(false)
        .init();
    match run(Cli::parse()).await {
        Ok(code) => std::process::exit(code),
        Err(e) => {
            eprintln!("error: {e:#}");
            std::process::exit(1);
        }
    }
}

async fn run(cli: Cli) -> Result<i32> {
    match cli.cmd {
        Cmd::Coordinator {
            listen,
            state_dir,
            heartbeat_timeout,
            rotate_credentials,
            max_finished_jobs,
            finished_ttl_hours,
            durable_fsync,
        } => {
            let state_dir = state_dir.unwrap_or_else(default_state_dir);
            let mut cfg = CoordinatorConfig::new(&state_dir);
            cfg.heartbeat_timeout = Duration::from_secs(heartbeat_timeout.max(1));
            cfg.rotate_credentials = rotate_credentials;
            cfg.max_finished_jobs = max_finished_jobs;
            cfg.finished_job_ttl = Duration::from_secs(finished_ttl_hours.saturating_mul(3600));
            cfg.durable_fsync = durable_fsync;
            let coord = Coordinator::bind(&listen, cfg)
                .await
                .with_context(|| format!("cannot start coordinator on {listen}"))?;
            let port = coord.local_addr().port();
            let fp = coord.fingerprint();
            let creds = coord.credentials();
            println!(
                "ComputeMesh coordinator listening on {} (TLS, epoch {}, state in {})\n",
                coord.local_addr(),
                coord.epoch(),
                state_dir.display()
            );
            println!("  fingerprint:  {fp}");
            println!("  worker token: {}", creds.worker_token);
            println!("  admin token:  {}\n", creds.admin_token);
            println!(
                "Join a machine:\n  cmesh worker -c <this-host>:{port} -f {fp} -t {}\n",
                creds.worker_token
            );
            println!("Use the mesh:\n  export CMESH_COORDINATOR=<this-host>:{port} CMESH_FINGERPRINT={fp} CMESH_ADMIN_TOKEN={}", creds.admin_token);
            println!("  cmesh submit -r 1:100 --wait -- echo {{i}}\n");
            tokio::select! {
                r = coord.run() => r?,
                _ = tokio::signal::ctrl_c() => println!("shutting down"),
            }
            Ok(0)
        }
        Cmd::Worker {
            coordinator,
            fingerprint,
            token,
            memory,
            slots,
            tags,
            name,
        } => {
            let fingerprint = parse_fingerprint(&fingerprint)?;
            let mut info = worker::detect_node_info(name, slots, tags);
            if let Some(m) = memory {
                info.mem_mb = if info.mem_mb == 0 {
                    m
                } else {
                    m.min(info.mem_mb)
                };
            }
            println!(
                "worker {} ({} {}, {} cpus, {} slots, {} MiB) -> {}",
                info.name, info.os, info.arch, info.cpus, info.slots, info.mem_mb, coordinator
            );
            let cfg = WorkerConfig::new(coordinator, fingerprint, token, info);
            tokio::select! {
                r = worker::run(cfg) => r?,
                _ = tokio::signal::ctrl_c() => println!("worker stopped"),
            }
            Ok(0)
        }
        Cmd::Submit {
            conn,
            range,
            step,
            name,
            cpus,
            mem,
            min_mem,
            require_tags,
            attempts,
            timeout,
            cwd,
            env,
            wait,
            request_id,
            command,
        } => {
            let (start, end) = parse_range(&range)?;
            let command = command.join(" ");
            let env = env
                .iter()
                .map(|kv| match kv.split_once('=') {
                    Some((k, v)) => Ok((k.to_string(), v.to_string())),
                    None => bail!("--env expects KEY=VALUE, got {kv:?}"),
                })
                .collect::<Result<Vec<_>>>()?;
            let job = JobSpec {
                name: name.unwrap_or_else(|| command.chars().take(40).collect()),
                command,
                start,
                end,
                step,
                cpus,
                min_mem_mb: min_mem,
                mem_mb: mem,
                require_tags,
                max_attempts: attempts,
                timeout_secs: timeout,
                cwd,
                env,
            };
            if let Some(r) = &request_id {
                if r.is_empty() || r.len() > MAX_REQUEST_ID {
                    bail!("--request-id must be 1 to {MAX_REQUEST_ID} bytes long");
                }
            }
            let (mut client, id, tasks) = submit_job(&conn, job, request_id).await?;
            println!("submitted job {id} ({tasks} tasks)");
            if wait {
                return wait_job(&mut client, id).await;
            }
            Ok(0)
        }
        Cmd::Status { conn } => {
            let mut client = connect(&conn).await?;
            let (workers, jobs, jobs_omitted) = client.status().await?;
            let total: u32 = workers.iter().map(|w| w.info.slots).sum();
            let busy: u32 = workers.iter().map(|w| w.busy_slots).sum();
            let mem: u64 = workers.iter().map(|w| w.info.mem_mb).sum();
            println!(
                "WORKERS  {}   slots {busy}/{total} busy   memory {:.1} GiB",
                workers.len(),
                mem as f64 / 1024.0
            );
            if workers.is_empty() {
                println!("  (none connected)");
            } else {
                println!("  ID   NAME                 PLATFORM         SLOTS       MEM   DONE   FAIL  TAGS");
                for w in &workers {
                    println!(
                        "  {:<4} {:<20} {:<14} {:>7} {:>9} {:>6} {:>6}  {}",
                        w.id,
                        truncate(&w.info.name, 20),
                        format!("{}/{}", w.info.os, w.info.arch),
                        format!("{}/{}", w.busy_slots, w.info.slots),
                        format!(
                            "{:.0}/{:.0}G",
                            w.reserved_mem_mb as f64 / 1024.0,
                            w.info.mem_mb as f64 / 1024.0
                        ),
                        w.completed,
                        w.failed,
                        w.info.tags.join(",")
                    );
                }
            }
            if jobs_omitted > 0 {
                println!(
                    "\nJOBS  {} shown ({jobs_omitted} older finished jobs omitted; use `cmesh job <id>`)",
                    jobs.len()
                );
            } else {
                println!("\nJOBS  {}", jobs.len());
            }
            if jobs.is_empty() {
                println!("  (none)");
            } else {
                println!("  ID   NAME                     PROGRESS                 DONE  RUNNING   FAIL   ELAPSED");
                for j in &jobs {
                    println!(
                        "  {:<4} {:<24} {:<22} {:>6} {:>8} {:>6} {:>9}",
                        j.id,
                        truncate(&j.name, 24),
                        bar(j, 20),
                        format!("{}/{}", j.succeeded, j.total),
                        j.running,
                        j.failed,
                        fmt_ms(j.elapsed_ms)
                    );
                    print_blocked(j, "       ^ ");
                }
            }
            Ok(0)
        }
        Cmd::Job {
            conn,
            id,
            failed,
            output,
            limit,
        } => {
            let mut client = connect(&conn).await?;
            let (job, tasks, truncated) = client.job_tasks(id, failed, output, limit).await?;
            print_summary(&job);
            print_blocked(&job, "  ");
            for t in &tasks {
                let (code, ms) = t
                    .last
                    .as_ref()
                    .map(|r| {
                        (
                            r.exit_code
                                .map(|c| c.to_string())
                                .unwrap_or_else(|| "-".into()),
                            fmt_ms(r.duration_ms),
                        )
                    })
                    .unwrap_or(("-".into(), "-".into()));
                println!(
                    "  task {:<6} {:<10} failures {:<2} exit {:<4} {:>8}  {}",
                    t.index,
                    format!("{:?}", t.status).to_lowercase(),
                    t.attempts,
                    code,
                    ms,
                    t.worker.as_deref().unwrap_or("")
                );
                if let Some(r) = &t.last {
                    if let Some(e) = &r.error {
                        println!("      error: {e}");
                    }
                    if output {
                        for (label, text) in
                            [("stdout", &r.stdout_tail), ("stderr", &r.stderr_tail)]
                        {
                            if !text.trim().is_empty() {
                                println!("      {label}:");
                                for line in text.trim_end().lines() {
                                    println!("        {line}");
                                }
                            }
                        }
                    }
                }
            }
            if truncated {
                println!(
                    "  … showing the first {} matching tasks (use --limit / --failed)",
                    tasks.len()
                );
            }
            Ok(0)
        }
        Cmd::Wait { conn, id } => {
            let mut client = connect(&conn).await?;
            wait_job(&mut client, id).await
        }
        Cmd::Cancel { conn, id } => {
            let mut client = connect(&conn).await?;
            client.cancel(id).await?;
            println!("cancelled job {id} (pending tasks dropped, running tasks killed)");
            Ok(0)
        }
    }
}

/// Submits `job` under an idempotency key (the given one, or a random one).
/// If the connection fails after the request may have reached the
/// coordinator, reconnects and retries **once** with the same key: the
/// coordinator then returns the job if the first attempt was committed,
/// instead of creating a second one. Not retried against a 1.0.0
/// coordinator, which ignores the key.
async fn submit_job(
    conn: &Conn,
    job: JobSpec,
    request_id: Option<String>,
) -> Result<(Client, u64, usize)> {
    let explicit = request_id.is_some();
    let rid = request_id.unwrap_or_else(|| format!("cli-{}", generate_token()));
    let mut client = connect(conn).await?;
    let idempotent = client.supports(features::IDEMPOTENT_SUBMIT);
    if explicit && !idempotent {
        eprintln!("warning: this coordinator predates 1.0.1 and ignores --request-id");
    }
    match client.submit_with_id(job.clone(), Some(rid.clone())).await {
        Ok((id, tasks)) => Ok((client, id, tasks)),
        Err(e) if idempotent && e.downcast_ref::<ServerError>().is_none() => {
            eprintln!("warning: submit interrupted ({e:#}); retrying with request id {rid}");
            let mut client = connect(conn).await?;
            let (id, tasks) = client.submit_with_id(job, Some(rid)).await?;
            Ok((client, id, tasks))
        }
        Err(e) => Err(e),
    }
}

async fn wait_job(client: &mut Client, id: u64) -> Result<i32> {
    use std::io::Write;
    let mut shown_reasons: Vec<String> = Vec::new();
    let mut said_committing = false;
    loop {
        let job = client.job(id).await?;
        if job.blocked_reasons != shown_reasons {
            if !job.blocked_reasons.is_empty() {
                println!();
                print_blocked(&job, "");
            }
            shown_reasons = job.blocked_reasons.clone();
        }
        print!(
            "\r{} {}/{} done, {} running, {} failed, {}   ",
            bar(&job, 30),
            job.succeeded,
            job.total,
            job.running,
            job.failed,
            fmt_ms(job.elapsed_ms)
        );
        std::io::stdout().flush().ok();
        // With a 1.0.1+ coordinator, wait until the outcome is committed
        // (`durable`), so it survives a coordinator crash.
        if client.is_complete(&job) {
            println!();
            print_summary(&job);
            return Ok(if job.failed > 0 { 2 } else { 0 });
        }
        if job.finished && !said_committing {
            println!("\nfinished; waiting for the coordinator to commit the outcome to disk…");
            said_committing = true;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Why a job is not making progress: the coordinator's reasons, or the
/// generic 1.0.0 flag when talking to an older coordinator.
fn print_blocked(job: &JobView, prefix: &str) {
    if !job.blocked_reasons.is_empty() {
        for r in &job.blocked_reasons {
            println!("{prefix}waiting: {r}");
        }
    } else if job.no_eligible_worker {
        println!(
            "{prefix}waiting: no connected worker meets this job's --cpus/--mem/--min-mem/--require"
        );
    }
}

fn print_summary(job: &JobView) {
    println!(
        "job {} \"{}\": {} succeeded, {} failed, {}{} running, {} pending of {} ({})",
        job.id,
        job.name,
        job.succeeded,
        job.failed,
        if job.cancelled > 0 {
            format!("{} cancelled, ", job.cancelled)
        } else {
            String::new()
        },
        job.running,
        job.pending,
        job.total,
        if job.finished {
            format!("finished in {}", fmt_ms(job.elapsed_ms))
        } else {
            format!("running for {}", fmt_ms(job.elapsed_ms))
        }
    );
    if job.failed > 0 && job.finished {
        println!("  inspect failures: cmesh job {} --failed --output", job.id);
    }
}

async fn connect(conn: &Conn) -> Result<Client> {
    let fp = parse_fingerprint(&conn.fingerprint)?;
    Client::connect(&conn.coordinator, &fp, &conn.token).await
}

fn parse_range(s: &str) -> Result<(i64, i64)> {
    let parse = |x: &str| {
        x.trim()
            .parse::<i64>()
            .with_context(|| format!("bad range {s:?}"))
    };
    match s.split_once(':') {
        Some((a, b)) => Ok((parse(a)?, parse(b)?)),
        None => {
            let n = parse(s)?;
            Ok((n, n))
        }
    }
}

fn bar(j: &JobView, width: usize) -> String {
    let done = j.succeeded + j.failed;
    let filled = (done * width).checked_div(j.total).unwrap_or(0);
    format!("[{}{}]", "#".repeat(filled), "-".repeat(width - filled))
}

fn fmt_ms(ms: u64) -> String {
    if ms < 1000 {
        format!("{ms}ms")
    } else if ms < 60_000 {
        format!("{:.1}s", ms as f64 / 1000.0)
    } else {
        format!("{}m{:02}s", ms / 60_000, (ms / 1000) % 60)
    }
}

fn truncate(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        let mut t: String = s.chars().take(n.saturating_sub(1)).collect();
        t.push('…');
        t
    }
}
