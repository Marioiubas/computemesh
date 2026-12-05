use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{generate_token, JobSpec, JobView};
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
    /// Shared secret printed by `cmesh coordinator`.
    #[arg(short, long, env = "CMESH_TOKEN", hide_env_values = true)]
    token: String,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the coordinator (one per mesh).
    Coordinator {
        #[arg(short, long, default_value = "0.0.0.0:7878")]
        listen: String,
        /// Shared secret; generated and printed if omitted.
        #[arg(short, long, env = "CMESH_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Seconds without a heartbeat before a worker is declared dead.
        #[arg(long, default_value_t = 15)]
        heartbeat_timeout: u64,
    },
    /// Join this machine to a mesh as a worker.
    Worker {
        #[command(flatten)]
        conn: Conn,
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
        /// Minimum worker memory in MiB.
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
    /// Cancel a job's pending tasks.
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
            token,
            heartbeat_timeout,
        } => {
            let generated = token.is_none();
            let token = token.unwrap_or_else(generate_token);
            let mut cfg = CoordinatorConfig::new(token.clone());
            cfg.heartbeat_timeout = Duration::from_secs(heartbeat_timeout.max(1));
            let coord = Coordinator::bind(&listen, cfg)
                .await
                .with_context(|| format!("cannot listen on {listen}"))?;
            println!(
                "ComputeMesh coordinator listening on {}",
                coord.local_addr()
            );
            if generated {
                println!("\n  token: {token}\n");
                println!(
                    "Join a machine:   cmesh worker -c <this-host>:{} -t {token}",
                    coord.local_addr().port()
                );
                println!("Submit work:      cmesh submit -c <this-host>:{} -t {token} -r 1:100 -- echo {{i}}\n", coord.local_addr().port());
            }
            tokio::select! {
                r = coord.run() => r?,
                _ = tokio::signal::ctrl_c() => println!("shutting down"),
            }
            Ok(0)
        }
        Cmd::Worker {
            conn,
            slots,
            tags,
            name,
        } => {
            let info = worker::detect_node_info(name, slots, tags);
            println!(
                "worker {} ({} {}, {} cpus, {} slots, {} MiB) -> {}",
                info.name, info.os, info.arch, info.cpus, info.slots, info.mem_mb, conn.coordinator
            );
            let cfg = WorkerConfig::new(conn.coordinator, conn.token, info);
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
            min_mem,
            require_tags,
            attempts,
            timeout,
            cwd,
            env,
            wait,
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
                mem_mb: 0,
                require_tags,
                max_attempts: attempts,
                timeout_secs: timeout,
                cwd,
                env,
            };
            let mut client = Client::connect(&conn.coordinator, &conn.token).await?;
            let (id, tasks) = client.submit(job).await?;
            println!("submitted job {id} ({tasks} tasks)");
            if wait {
                return wait_job(&mut client, id).await;
            }
            Ok(0)
        }
        Cmd::Status { conn } => {
            let mut client = Client::connect(&conn.coordinator, &conn.token).await?;
            let (workers, jobs) = client.status().await?;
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
                        format!("{:.1}G", w.info.mem_mb as f64 / 1024.0),
                        w.completed,
                        w.failed,
                        w.info.tags.join(",")
                    );
                }
            }
            println!("\nJOBS  {}", jobs.len());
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
            let mut client = Client::connect(&conn.coordinator, &conn.token).await?;
            let (job, tasks, truncated) = client.job_tasks(id, failed, output, limit).await?;
            print_summary(&job);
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
                    "  task {:<6} {:<10} attempts {:<2} exit {:<4} {:>8}  {}",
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
            let mut client = Client::connect(&conn.coordinator, &conn.token).await?;
            wait_job(&mut client, id).await
        }
        Cmd::Cancel { conn, id } => {
            let mut client = Client::connect(&conn.coordinator, &conn.token).await?;
            client.cancel(id).await?;
            println!("cancelled pending tasks of job {id}");
            Ok(0)
        }
    }
}

async fn wait_job(client: &mut Client, id: u64) -> Result<i32> {
    use std::io::Write;
    loop {
        let job = client.job(id).await?;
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
        if job.finished {
            println!();
            print_summary(&job);
            return Ok(if job.failed > 0 { 2 } else { 0 });
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

fn print_summary(job: &JobView) {
    println!(
        "job {} \"{}\": {} succeeded, {} failed, {} running, {} pending of {} ({})",
        job.id,
        job.name,
        job.succeeded,
        job.failed,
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
