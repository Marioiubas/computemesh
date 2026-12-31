use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use clap::error::ErrorKind;
use clap::{Args, CommandFactory, Parser, Subcommand, ValueEnum};
use computemesh::cli_json::{self as out, Envelope};
use computemesh::client::{Client, ServerError};
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::env_guard::{looks_secret, InheritedEnv};
use computemesh::gpu;
use computemesh::isolation::{BrokerGrants, Isolation};
use computemesh::protocol::{
    features, generate_token, JobSpec, JobView, TaskResult, WorkerView, MAX_REQUEST_ID,
};
use computemesh::tokens::{parse_duration_secs, WorkerTokenInfo};
use computemesh::transfer::{self, fmt_bytes};
use computemesh::transport::parse_fingerprint;
use computemesh::worker::{self, WorkerConfig};

/// Set when the command was asked for `--json`: a failure is then also
/// reported as a JSON document on stdout.
static JSON_OUTPUT: AtomicBool = AtomicBool::new(false);

/// Prints one `computemesh.cli/v1` document on stdout.
fn emit<T: serde::Serialize>(kind: &'static str, body: T) {
    println!("{}", Envelope::new(kind, body).to_line());
}

/// Whether `cmd` asked for JSON output.
fn wants_json(cmd: &Cmd) -> bool {
    match cmd {
        Cmd::Submit { json, .. }
        | Cmd::Doctor { json, .. }
        | Cmd::Status { json, .. }
        | Cmd::Job { json, .. }
        | Cmd::Wait { json, .. }
        | Cmd::Cancel { json, .. } => *json,
        Cmd::Service {
            cmd:
                ServiceCmd::Run { json, .. }
                | ServiceCmd::List { json, .. }
                | ServiceCmd::Stop { json, .. },
        } => *json,
        _ => false,
    }
}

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

/// `--isolation`: where a job's tasks run (1.3).
#[derive(Clone, Copy, Debug, ValueEnum)]
enum IsolationArg {
    Native,
    Broker,
}

impl From<IsolationArg> for Isolation {
    fn from(a: IsolationArg) -> Self {
        match a {
            IsolationArg::Native => Isolation::Native,
            IsolationArg::Broker => Isolation::Broker,
        }
    }
}

fn default_state_dir() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".computemesh")
}

/// Parses a byte count: plain bytes, or with a K/M/G/T suffix (binary
/// units, optional trailing `B`/`iB`), e.g. `50G`, `512MiB`.
fn parse_bytes(s: &str) -> Result<u64, String> {
    let t = s.trim();
    let t = t
        .strip_suffix("iB")
        .or_else(|| t.strip_suffix('B'))
        .unwrap_or(t);
    let (num, mult) = match t.char_indices().last() {
        Some((i, c)) if c.is_ascii_alphabetic() => {
            let m: u64 = match c.to_ascii_uppercase() {
                'K' => 1 << 10,
                'M' => 1 << 20,
                'G' => 1 << 30,
                'T' => 1 << 40,
                _ => return Err(format!("unknown size suffix in {s:?}")),
            };
            (&t[..i], m)
        }
        _ => (t, 1),
    };
    let n: u64 = num
        .trim()
        .parse()
        .map_err(|_| format!("bad size {s:?} (examples: 1048576, 512M, 50G)"))?;
    n.checked_mul(mult)
        .ok_or_else(|| format!("size {s:?} is too large"))
}

/// What to do about `--env` names that look like secrets.
#[derive(clap::Args)]
struct SecretEnv {
    /// Send this --env variable without a warning or refusal although its
    /// name looks like a secret (repeatable).
    #[arg(long, value_name = "NAME")]
    allow_secret_env: Vec<String>,
    /// Refuse --env names that look like secrets (*_KEY, *_TOKEN, *SECRET*,
    /// *PASSWORD*, AWS_*, ...) instead of only warning about them.
    #[arg(long, env = "CMESH_REFUSE_SECRET_ENV",
          value_parser = clap::builder::FalseyValueParser::new())]
    refuse_secret_env: bool,
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)] // parsed once per run; boxing would only add noise
enum Cmd {
    /// Run the coordinator (one per mesh).
    Coordinator {
        #[arg(short, long, default_value = "0.0.0.0:7878")]
        listen: String,
        /// Where the TLS identity, credentials and job database live
        /// (default: ~/.computemesh).
        #[arg(long, env = "CMESH_STATE_DIR")]
        state_dir: Option<PathBuf>,
        /// Seconds without a heartbeat before a worker is declared dead (at
        /// least 5: workers send one every 3 seconds).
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
        /// Size limit of the artifact store (job inputs and outputs) in
        /// <state-dir>/artifacts, e.g. 200G.
        #[arg(long, value_parser = parse_bytes, default_value = "256G")]
        artifacts_max_bytes: u64,
        /// Largest single artifact file accepted, e.g. 64G.
        #[arg(long, value_parser = parse_bytes, default_value = "64G")]
        artifacts_max_blob_bytes: u64,
        /// Send large new input files to this many workers at a time, so
        /// that the first ones can start sooner; to more if the link has
        /// room (0: to all at once). Tasks with --timeout never wait.
        #[arg(long, value_name = "N", default_value_t = computemesh::turns::DEFAULT_INPUT_WORKERS)]
        input_workers: usize,
        /// Refuse the shared worker token: only per-worker tokens
        /// (`cmesh token create`) can join.
        #[arg(long)]
        no_shared_worker_token: bool,
        /// Most task slots one worker may claim (1 to 1024). Workers report
        /// their own capacity; set this to your largest machine's core
        /// count so a leaked worker token cannot take the whole queue.
        #[arg(long, default_value_t = computemesh::protocol::MAX_WORKER_SLOTS,
              value_parser = clap::value_parser!(u32).range(1..=computemesh::protocol::MAX_WORKER_SLOTS as i64))]
        max_worker_slots: u32,
        /// Print the stored fingerprint and tokens, then exit. On restarts
        /// the coordinator does not print its tokens (they would end up in
        /// service logs); use this to see them again.
        #[arg(long)]
        show_credentials: bool,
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
        /// Worker token: the shared one printed by `cmesh coordinator`, or a
        /// per-worker one from `cmesh token create`.
        #[arg(short, long, env = "CMESH_WORKER_TOKEN", hide_env_values = true)]
        token: String,
        /// Memory (MiB) to offer to the mesh (default: all physical memory).
        #[arg(long)]
        memory: Option<u64>,
        /// Concurrent task slots (default: logical CPU count).
        #[arg(short, long)]
        slots: Option<u32>,
        /// Capability tags, e.g. --tag gpu --tag blender. Added
        /// automatically: `gpu`/`cuda`/`metal` for detected GPUs, and
        /// `llama.cpp`, `vllm`, `mlx` for model servers on the PATH.
        #[arg(long = "tag")]
        tags: Vec<String>,
        /// Display name (default: hostname).
        #[arg(short, long)]
        name: Option<String>,
        /// Where the artifact cache and task workspaces live
        /// (default: ~/.computemesh/worker).
        #[arg(long, env = "CMESH_WORKER_STATE_DIR")]
        state_dir: Option<PathBuf>,
        /// Size limit of the local artifact cache, e.g. 50G (least recently
        /// used inputs are evicted beyond it).
        #[arg(long, value_parser = parse_bytes, default_value = "50G")]
        cache_max_bytes: u64,
        /// Keep each task's workspace after it finishes (debugging).
        #[arg(long)]
        keep_workspaces: bool,
        /// Run `--isolation broker` jobs with this Sandbox `broker` binary
        /// (probed at start: the worker does not start if it is unusable).
        #[arg(long, value_name = "PATH")]
        broker: Option<PathBuf>,
        /// Tasks inherit only these of this worker's environment variables,
        /// e.g. PATH,HOME,LANG (default: all but CMESH_*). Names in full,
        /// comma-separated or repeated. A job's own --env is not affected.
        #[arg(long, value_name = "NAME,...", value_delimiter = ',')]
        env_allow: Option<Vec<String>>,
        /// GPUs to offer: a count (the first N detected) or `none`.
        /// Default: every NVIDIA GPU `nvidia-smi` reports, or the Apple
        /// Silicon GPU. If nothing is detected, declares N generic devices
        /// (for GPUs ComputeMesh cannot detect, e.g. AMD).
        #[arg(long, value_name = "N|none", value_parser = gpu::parse_count)]
        gpus: Option<u32>,
        /// Only offer these GPU indices (as numbered by nvidia-smi), e.g.
        /// 0,2. Declares them if nothing is detected.
        #[arg(long, value_name = "IDS")]
        gpu_ids: Option<String>,
    },
    /// Submit a batch job: one task per index in --range.
    Submit {
        #[command(flatten)]
        conn: Conn,
        /// Print one JSON document (schema computemesh.cli/v1) instead of text.
        #[arg(long)]
        json: bool,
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
        /// Whole GPUs reserved per task; the task sees only its devices
        /// (CUDA_VISIBLE_DEVICES, CMESH_GPUS). Needs a 1.2+ coordinator.
        #[arg(long, default_value_t = 0)]
        gpus: u32,
        /// Minimum VRAM (MiB) of every GPU given to a task (needs --gpus).
        #[arg(long, value_name = "MiB", default_value_t = 0)]
        vram: u64,
        /// Only run on workers that have this tag (repeatable).
        #[arg(long = "require")]
        require_tags: Vec<String>,
        /// Where tasks run: `native` (the worker's user; trusted work) or
        /// `broker` (Sandbox's process sandbox, brokered egress and
        /// credentials). A broker job waits for a worker that offers it.
        /// A broker task without --timeout is ended after 24 hours.
        #[arg(long, value_enum, default_value = "native")]
        isolation: IsolationArg,
        /// Broker policy digest the job is authorised against (from
        /// `broker capabilities` on the workers; needed with --isolation broker).
        #[arg(long, value_name = "sha256:…")]
        broker_policy: Option<String>,
        /// Egress entry id of the broker policy the tasks may use (repeatable).
        /// The --broker-* grants need --broker-policy and --isolation broker:
        /// without them the job would run natively, so they are refused.
        #[arg(long = "broker-network", value_name = "ID", requires = "broker_policy")]
        broker_network: Vec<String>,
        /// Credential name the selected egress entries use (repeatable).
        #[arg(
            long = "broker-credential",
            value_name = "NAME",
            requires = "broker_policy"
        )]
        broker_credentials: Vec<String>,
        /// Pinned MCP server of the broker policy (repeatable).
        #[arg(long = "broker-mcp", value_name = "NAME", requires = "broker_policy")]
        broker_mcp: Vec<String>,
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
        #[command(flatten)]
        secret_env: SecretEnv,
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
        /// Upload a file or directory and place it in every task's
        /// workspace at DEST (default: its name), e.g. --input
        /// ./scene.blend or --input ./tex:assets/textures (repeatable).
        /// Tasks then run in a fresh workspace instead of --cwd.
        #[arg(long = "input", value_name = "PATH[:DEST]")]
        inputs: Vec<String>,
        /// Bring back files matching this glob (relative to the workspace),
        /// e.g. 'renders/*.png' (repeatable). Retrieve with `cmesh fetch`.
        #[arg(long = "collect", value_name = "PATTERN")]
        collect: Vec<String>,
        /// Most bytes of outputs one task may produce, e.g. 2G (default 16G).
        #[arg(long, value_parser = parse_bytes)]
        max_output_bytes: Option<u64>,
        /// Start only after job ID has finished with every task succeeded
        /// (repeatable). If it fails or is cancelled, this job is cancelled.
        #[arg(long = "after", value_name = "JOB_ID")]
        after: Vec<u64>,
        /// Like --after, and place job ID's collected outputs in every
        /// task's workspace under deps/<JOB_ID>/<task index>/<path>
        /// (repeatable).
        #[arg(long = "inputs-from", value_name = "JOB_ID")]
        inputs_from: Vec<u64>,
        /// Command template; `{i}` is the task index, `{job}` the job id.
        /// cmesh options go before it: everything after its first word is
        /// passed to it. Unless the command follows `--`, --isolation and
        /// --broker-* there are refused, and other cmesh options are warned
        /// about.
        #[arg(required = true, trailing_var_arg = true)]
        command: Vec<String>,
    },
    /// Download a job's collected outputs to DIR/<task index>/<path>, or
    /// with --flatten to DIR/<file name>.
    Fetch {
        #[command(flatten)]
        conn: Conn,
        id: u64,
        /// Destination directory (default: ./cmesh-job-<id>).
        #[arg(short, long)]
        out: Option<PathBuf>,
        /// Only this task index.
        #[arg(long)]
        task: Option<i64>,
        /// Write every file to DIR/<file name>, without the task index and
        /// the directories of its path. Refused, with a list, if two outputs
        /// have the same file name.
        #[arg(long)]
        flatten: bool,
        /// Overwrite files that already exist. With --flatten also accept
        /// equal file names and keep the one from the highest task index.
        #[arg(long)]
        force: bool,
    },
    /// Run, list and stop services: long-running replicas that are
    /// restarted when they exit and health-checked (1.3).
    Service {
        #[command(subcommand)]
        cmd: ServiceCmd,
    },
    /// Inspect or clean the coordinator's artifact store.
    Artifacts {
        #[command(subcommand)]
        cmd: ArtifactsCmd,
    },
    /// Create, list or revoke per-worker tokens.
    Token {
        #[command(subcommand)]
        cmd: TokenCmd,
    },
    /// Show workers and jobs.
    Status {
        #[command(flatten)]
        conn: Conn,
        /// Also show each worker's CPU model and GPU details (1.3 workers
        /// report them).
        #[arg(long)]
        hardware: bool,
        /// Print one JSON document (schema computemesh.cli/v1) instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Check this machine's setup: hardware, GPUs, model runtimes, the
    /// worker state directory and, with --coordinator and --fingerprint, the
    /// connection to a coordinator. Exits 1 if a check failed.
    Doctor {
        /// Coordinator to test the connection to.
        #[arg(short, long, env = "CMESH_COORDINATOR")]
        coordinator: Option<String>,
        /// Its certificate fingerprint (needed with --coordinator).
        #[arg(short, long, env = "CMESH_FINGERPRINT")]
        fingerprint: Option<String>,
        /// Admin token, to also check it and list the coordinator's features.
        #[arg(short, long, env = "CMESH_ADMIN_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Worker state directory to check (default: ~/.computemesh/worker).
        #[arg(long, env = "CMESH_WORKER_STATE_DIR")]
        state_dir: Option<PathBuf>,
        /// Print the report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Show one job's tasks and their output.
    Job {
        #[command(flatten)]
        conn: Conn,
        /// Print one JSON document (schema computemesh.cli/v1) instead of text.
        #[arg(long)]
        json: bool,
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
        /// Print one JSON document (schema computemesh.cli/v1) instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Cancel a job: drop its pending tasks and kill its running ones.
    Cancel {
        #[command(flatten)]
        conn: Conn,
        id: u64,
        /// Print one JSON document (schema computemesh.cli/v1) instead of text.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)] // parsed once per run
enum ServiceCmd {
    /// Start a service. Each replica runs COMMAND (or a model server, with
    /// --runtime) until `cmesh service stop`; one that exits or fails its
    /// health check is started again.
    Run {
        #[command(flatten)]
        conn: Conn,
        /// Print one JSON document (schema computemesh.cli/v1) instead of text.
        #[arg(long)]
        json: bool,
        #[arg(short, long)]
        name: Option<String>,
        /// Number of replicas.
        #[arg(short, long, default_value_t = 1)]
        replicas: u32,
        /// Give each replica a free port: `{port}` in the command, PORT and
        /// CMESH_PORT in its environment. Its endpoint is worker:port.
        #[arg(long)]
        port: bool,
        /// Health check: http:/path, tcp or exec:<command>.
        #[arg(long, value_name = "CHECK")]
        health: Option<String>,
        /// Seconds a replica may take to start before failed checks count.
        #[arg(long, default_value_t = 60)]
        start_period: u64,
        /// Seconds between health checks.
        #[arg(long, default_value_t = 5)]
        health_interval: u64,
        /// Failed checks in a row that restart a replica.
        #[arg(long, default_value_t = 3)]
        health_threshold: u32,
        /// Longest wait between restarts of a crashing replica, in seconds.
        #[arg(long, default_value_t = 300)]
        max_backoff: u64,
        /// Serve a model with this runtime (llama.cpp); sets the command,
        /// port and health check. Needs --model.
        #[arg(long, requires = "model")]
        runtime: Option<String>,
        /// Model file for --runtime; shipped to the replicas' workers.
        #[arg(long, requires = "runtime")]
        model: Option<PathBuf>,
        /// Slots each replica occupies.
        #[arg(long, default_value_t = 1)]
        cpus: u32,
        /// Memory (MiB) reserved per replica.
        #[arg(long, default_value_t = 0)]
        mem: u64,
        /// Whole GPUs reserved per replica.
        #[arg(long, default_value_t = 0)]
        gpus: u32,
        /// Minimum VRAM (MiB) of every GPU given to a replica.
        #[arg(long, value_name = "MiB", default_value_t = 0)]
        vram: u64,
        /// Only run on workers that have this tag (repeatable).
        #[arg(long = "require")]
        require_tags: Vec<String>,
        /// Extra environment variables, KEY=VALUE (repeatable).
        #[arg(short, long = "env")]
        env: Vec<String>,
        #[command(flatten)]
        secret_env: SecretEnv,
        /// Upload a file or directory into every replica's workspace
        /// (PATH[:DEST], repeatable).
        #[arg(long = "input", value_name = "PATH[:DEST]")]
        inputs: Vec<String>,
        /// The replica command (with --runtime: extra server arguments).
        /// cmesh options go before it, as for `cmesh submit`.
        #[arg(trailing_var_arg = true)]
        command: Vec<String>,
    },
    /// List services, their replicas and endpoints.
    List {
        #[command(flatten)]
        conn: Conn,
        /// Print one JSON document (schema computemesh.cli/v1) instead of text.
        #[arg(long)]
        json: bool,
    },
    /// Stop a service: kill its replicas and never restart them.
    Stop {
        #[command(flatten)]
        conn: Conn,
        id: u64,
        /// Print one JSON document (schema computemesh.cli/v1) instead of text.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum ArtifactsCmd {
    /// Show the store's size and transfer counters.
    Status {
        #[command(flatten)]
        conn: Conn,
    },
    /// Delete every blob no job references (inputs and outputs of existing
    /// jobs are kept).
    Gc {
        #[command(flatten)]
        conn: Conn,
        /// Keep unreferenced blobs used within this many seconds (protects
        /// uploads of a submit that is in progress).
        #[arg(long, default_value_t = 300)]
        min_idle_secs: u64,
    },
}

#[derive(Subcommand)]
enum TokenCmd {
    /// Issue a worker token for one machine. It is printed once; only a
    /// hash is kept.
    Create {
        #[command(flatten)]
        conn: Conn,
        /// Label shown in `token list` and `status`; also accepted by
        /// `token revoke`.
        #[arg(long)]
        name: Option<String>,
        /// Lifetime, e.g. 12h, 30d, 2w (default: never expires).
        #[arg(long, value_parser = parse_duration_secs, value_name = "DURATION")]
        expires: Option<u64>,
    },
    /// List worker tokens and the workers using them (never secrets).
    List {
        #[command(flatten)]
        conn: Conn,
    },
    /// Revoke a worker token now: workers using it are disconnected and
    /// their running tasks requeued.
    Revoke {
        #[command(flatten)]
        conn: Conn,
        /// Token id or name.
        #[arg(value_name = "ID|NAME")]
        id_or_name: String,
    },
}

/// Stack of the thread that runs the CLI. `run` is one large state machine
/// over every command; in debug builds it outgrew Windows' 1 MiB main-thread
/// stack, so it runs on a thread of its own with room to spare.
const MAIN_STACK: usize = 16 * 1024 * 1024;

fn main() {
    // Behave like a normal Unix CLI when the reader of stdout goes away
    // (`cmesh status | head`): exit quietly instead of panicking in println!.
    #[cfg(unix)]
    // SAFETY: restoring the default disposition of SIGPIPE at startup, before
    // any other thread exists.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
    let main = std::thread::Builder::new()
        .name("cmesh".into())
        .stack_size(MAIN_STACK)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("starting the tokio runtime")
                .block_on(async_main())
        })
        .expect("starting the main thread");
    // `async_main` exits the process itself; reaching here means it panicked.
    let _ = main.join();
    std::process::exit(101);
}

async fn async_main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("CMESH_LOG")
                .unwrap_or_else(|_| "info".into()),
        )
        .with_target(false)
        .init();
    let cli = Cli::parse();
    if let Some(message) = misplaced_flag_error(&cli.cmd) {
        // A usage error, like clap's own: exit 2 before connecting.
        Cli::command()
            .error(ErrorKind::UnknownArgument, message)
            .exit();
    }
    if let Some(warning) = misplaced_option_warning(&cli.cmd) {
        eprintln!("{warning}");
    }
    match secret_env_problem(&cli.cmd) {
        Some((true, message)) => Cli::command()
            .error(ErrorKind::InvalidValue, message)
            .exit(),
        Some((false, message)) => eprintln!("warning: {message}"),
        None => {}
    }
    JSON_OUTPUT.store(wants_json(&cli.cmd), Ordering::Relaxed);
    match run(cli).await {
        Ok(code) => std::process::exit(code),
        Err(e) => {
            if JSON_OUTPUT.load(Ordering::Relaxed) {
                emit(
                    "error",
                    out::ErrorOut {
                        error: format!("{e:#}"),
                    },
                );
            }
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
            artifacts_max_bytes,
            artifacts_max_blob_bytes,
            input_workers,
            no_shared_worker_token,
            max_worker_slots,
            show_credentials,
        } => {
            let state_dir = state_dir.unwrap_or_else(default_state_dir);
            if show_credentials {
                return show_coordinator_credentials(&state_dir);
            }
            let mut cfg = CoordinatorConfig::new(&state_dir);
            cfg.artifacts.max_total_bytes = artifacts_max_bytes;
            cfg.artifacts.max_blob_bytes = artifacts_max_blob_bytes;
            cfg.hub.input_workers = input_workers;
            cfg.heartbeat_timeout =
                Duration::from_secs(usable_heartbeat_timeout(heartbeat_timeout));
            cfg.rotate_credentials = rotate_credentials;
            cfg.max_finished_jobs = max_finished_jobs;
            cfg.finished_job_ttl = Duration::from_secs(finished_ttl_hours.saturating_mul(3600));
            cfg.durable_fsync = durable_fsync;
            cfg.shared_worker_token = !no_shared_worker_token;
            cfg.max_worker_slots = max_worker_slots;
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
            // Secrets are printed only when they were just created (first
            // start or --rotate-credentials), so a coordinator run as a
            // service does not write them to its log on every restart.
            let show = coord.credentials_created();
            let hidden = "(unchanged; see `cmesh coordinator --show-credentials`)";
            let worker_token = if show {
                creds.worker_token.as_str()
            } else {
                "<worker-token>"
            };
            let admin_token = if show {
                creds.admin_token.as_str()
            } else {
                "<admin-token>"
            };
            if coord.shared_worker_token_enabled() {
                // The token stays alone on its line: scripts read it with
                // `sed 's/^  worker token: *//'` (see examples/), as in 1.0.
                if show {
                    println!("  worker token: {}", creds.worker_token);
                } else {
                    println!("  worker token: {hidden}");
                }
            } else {
                println!("  (shared worker token disabled: --no-shared-worker-token)");
            }
            if show {
                println!("  admin token:  {}\n", creds.admin_token);
            } else {
                println!("  admin token:  {hidden}\n");
            }
            // A coordinator bound to one address is reached at that address;
            // the hostname is only a guess for a wildcard bind.
            let bound = coord.local_addr().ip();
            let host = if bound.is_unspecified() {
                this_host_hint()
            } else if bound.is_ipv6() {
                format!("[{bound}]")
            } else {
                bound.to_string()
            };
            if coord.shared_worker_token_enabled() {
                println!(
                    "Join a machine:\n  cmesh worker -c {host}:{port} -f {fp} -t {worker_token}"
                );
                println!("  (or give each machine its own, revocable token: cmesh token create --name <machine>)");
                println!("  To also work on this machine, run its worker as a separate OS user.\n");
            } else {
                println!(
                    "Join a machine with its own token:\n  cmesh token create --name <machine>\n  cmesh worker -c {host}:{port} -f {fp} -t <that token>\n"
                );
            }
            println!("Use the mesh:\n  export CMESH_COORDINATOR={host}:{port} CMESH_FINGERPRINT={fp} CMESH_ADMIN_TOKEN={admin_token}");
            println!("  cmesh submit -r 1:100 --wait -- echo {{i}}\n");
            // A clean stop (Ctrl-C, or SIGTERM on Unix) waits for pending
            // writes, such as the batched `last_used` times of worker tokens.
            coord
                .run_until(async {
                    shutdown_signal().await;
                    println!("shutting down");
                })
                .await?;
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
            state_dir,
            cache_max_bytes,
            keep_workspaces,
            broker,
            env_allow,
            gpus,
            gpu_ids,
        } => {
            let fingerprint = parse_fingerprint(&fingerprint)?;
            let inherit_env = match env_allow {
                Some(names) => {
                    InheritedEnv::only(names).map_err(|e| anyhow::anyhow!("--env-allow: {e}"))?
                }
                None => InheritedEnv::default(),
            };
            let mut info = worker::detect_node_info(name, slots, tags);
            let ids = gpu_ids
                .as_deref()
                .map(gpu::parse_ids)
                .transpose()
                .map_err(anyhow::Error::msg)?;
            gpu::configure(&mut info, gpus, ids.as_deref()).map_err(anyhow::Error::msg)?;
            computemesh::hardware::add_runtime_tags(&mut info.tags);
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
            if let Some(cpu) = &info.cpu_model {
                println!("  cpu: {cpu}");
            }
            for g in &info.gpus {
                println!("  gpu {}", gpu_detail(g));
            }
            if !info.tags.is_empty() {
                println!("  tags: {}", info.tags.join(", "));
            }
            if let Some(names) = inherit_env.names() {
                println!("  tasks inherit only: {}", names.join(", "));
                let unset: Vec<_> = names
                    .iter()
                    .filter(|n| std::env::var_os(n).is_none())
                    .map(String::as_str)
                    .collect();
                if !unset.is_empty() {
                    println!("  not set in this environment: {}", unset.join(", "));
                }
            }
            let mut cfg = WorkerConfig::new(coordinator, fingerprint, token, info);
            cfg.inherit_env = inherit_env;
            let worker_dir = state_dir.unwrap_or_else(|| default_state_dir().join("worker"));
            warn_if_coordinator_readable(&worker_dir);
            cfg.state_dir = Some(worker_dir);
            cfg.cache_max_bytes = cache_max_bytes;
            cfg.keep_workspaces = keep_workspaces;
            cfg.broker = broker;
            // Ctrl-C or SIGTERM stops the worker cleanly: running tasks
            // (whole process trees) are killed and awaited before exiting.
            let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
            cfg.stop = Some(stop_rx);
            let mut run = tokio::spawn(worker::run(cfg));
            tokio::select! {
                r = &mut run => r??,
                _ = shutdown_signal() => {
                    let _ = stop_tx.send(true);
                    run.await??;
                    println!("worker stopped");
                }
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
            gpus,
            vram,
            require_tags,
            isolation,
            broker_policy,
            broker_network,
            broker_credentials,
            broker_mcp,
            attempts,
            timeout,
            cwd,
            env,
            secret_env: _, // checked in `async_main`
            wait,
            request_id,
            inputs,
            collect,
            max_output_bytes,
            after,
            inputs_from,
            command,
            json,
        } => {
            let (start, end) = parse_range(&range)?;
            if let Some(warning) = quoting_warning(&command) {
                eprintln!("{warning}");
            }
            let command = command.join(" ");
            let env = parse_env(&env)?;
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
                inputs: None,
                collect,
                max_output_bytes,
                gpus,
                vram_mb: vram,
                after,
                inputs_from,
                service: None,
                isolation: isolation.into(),
                broker: broker_policy.map(|policy_digest| BrokerGrants {
                    policy_digest,
                    network: broker_network,
                    credentials: broker_credentials,
                    mcp_servers: broker_mcp,
                }),
            };
            let mut job = job;
            if vram > 0 && gpus == 0 {
                bail!("--vram is the VRAM each assigned GPU must have; it needs --gpus");
            }
            if gpus > 0 {
                // Refuse before uploading anything: an older coordinator
                // would ignore --gpus and run the task anywhere.
                connect(&conn).await?.require_gpus()?;
            }
            if !job.isolation.is_native() || job.broker.is_some() {
                // An older coordinator would drop these and run natively.
                connect(&conn).await?.require_isolation()?;
            }
            if let Some(r) = &request_id {
                if r.is_empty() || r.len() > MAX_REQUEST_ID {
                    bail!("--request-id must be 1 to {MAX_REQUEST_ID} bytes long");
                }
            }
            if (!inputs.is_empty() || !job.inputs_from.is_empty()) && job.cwd.is_some() {
                bail!(
                    "--input and --inputs-from run each task in its own workspace; they cannot \
                     be combined with --cwd"
                );
            }
            if !inputs.is_empty() || job.uses_artifacts() || job.max_output_bytes.is_some() {
                // Refuse before uploading anything: a coordinator without
                // the `artifacts` feature would silently drop these fields.
                let mut client = connect(&conn).await?;
                client.require_artifacts()?;
                if !job.after.is_empty() || !job.inputs_from.is_empty() {
                    client.require_dependencies()?;
                }
                if !inputs.is_empty() {
                    job.inputs = Some(upload_inputs(&mut client, &inputs).await?);
                }
            }
            let (mut client, id, tasks) = submit_job(&conn, job, request_id).await?;
            if json {
                let (code, job) = if wait {
                    let job = wait_quiet(&mut client, id).await?;
                    (exit_code(&job), Some(out::Job::from(&job)))
                } else {
                    (0, None)
                };
                emit(
                    "submitted",
                    out::SubmittedOut {
                        job_id: id,
                        tasks,
                        job,
                    },
                );
                return Ok(code);
            }
            println!("submitted job {id} ({tasks} tasks)");
            if wait {
                return wait_job(&mut client, id).await;
            }
            Ok(0)
        }
        Cmd::Doctor {
            coordinator,
            fingerprint,
            token,
            state_dir,
            json,
        } => {
            let mut report = computemesh::doctor::Report::new();
            // Detection runs external tools and can block for seconds.
            let mut report = tokio::task::spawn_blocking(move || {
                report.check_machine();
                let dir = state_dir.unwrap_or_else(|| default_state_dir().join("worker"));
                let creds = readable_coordinator_credentials(&dir);
                report.check_worker(&dir, creds);
                report
            })
            .await?;
            match (coordinator, fingerprint) {
                (Some(c), Some(f)) => report.check_coordinator(&c, &f, token.as_deref()).await,
                (Some(_), None) => bail!("--coordinator needs --fingerprint"),
                _ => {}
            }
            if json {
                emit("doctor", &report);
            } else {
                print!("{}", report.to_text());
            }
            Ok(i32::from(report.failed()))
        }
        Cmd::Status {
            conn,
            hardware,
            json,
        } => {
            let mut client = connect(&conn).await?;
            let (workers, jobs, jobs_omitted) = client.status().await?;
            if json {
                emit("status", out::StatusOut::new(&workers, &jobs, jobs_omitted));
                return Ok(0);
            }
            let show_token = client.supports(features::WORKER_TOKENS);
            let total: u32 = workers.iter().map(|w| w.info.slots).sum();
            let busy: u32 = workers.iter().map(|w| w.busy_slots).sum();
            let mem: u64 = workers.iter().map(|w| w.info.mem_mb).sum();
            let gpus: usize = workers.iter().map(|w| w.info.gpus.len()).sum();
            let busy_gpus: usize = workers.iter().map(|w| w.busy_gpus.len()).sum();
            println!(
                "WORKERS  {}   slots {busy}/{total} busy   memory {:.1} GiB{}",
                workers.len(),
                mem as f64 / 1024.0,
                if gpus > 0 {
                    format!("   gpus {busy_gpus}/{gpus} busy")
                } else {
                    String::new()
                }
            );
            if workers.is_empty() {
                println!("  (none connected)");
            } else {
                println!(
                    "  ID   NAME                 PLATFORM         SLOTS       MEM   DONE   FAIL  {}TAGS",
                    if show_token { format!("{:<24} ", "TOKEN") } else { String::new() }
                );
                for w in &workers {
                    let token = if show_token {
                        let t = w.token.as_ref().map_or("shared".to_string(), |t| {
                            computemesh::tokens::label(&t.id, t.name.as_deref())
                        });
                        format!("{:<24} ", truncate(&t, 24))
                    } else {
                        String::new()
                    };
                    println!(
                        "  {:<4} {:<20} {:<14} {:>7} {:>9} {:>6} {:>6}  {token}{}",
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
                    if hardware {
                        println!(
                            "       cpu: {} ({} cpus)",
                            w.info.cpu_model.as_deref().unwrap_or("unknown"),
                            w.info.cpus
                        );
                        for g in &w.info.gpus {
                            println!(
                                "       gpu {}{}",
                                gpu_detail(g),
                                if w.busy_gpus.contains(&g.index) {
                                    " busy"
                                } else {
                                    ""
                                }
                            );
                        }
                    } else if let Some(line) = gpu_line(w) {
                        println!("       {line}");
                    }
                    if let Some(b) = &w.info.broker {
                        println!("       broker isolation, policy {}", b.policy_digest);
                    }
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
                    if j.isolation.as_deref().is_some_and(|i| i != "native") {
                        println!("       {}", isolation_line(j));
                    }
                    print_blocked(j, "       ^ ");
                    // While tasks run, `cmesh job` says what the rest waits for.
                    if j.running == 0 {
                        print_waiting(j, "       ^ ");
                    }
                    if let Some(r) = &j.cancel_reason {
                        println!("       ^ cancelled: {r}");
                    }
                }
            }
            Ok(0)
        }
        Cmd::Job {
            conn,
            json,
            id,
            failed,
            output,
            limit,
        } => {
            let mut client = connect(&conn).await?;
            let (job, tasks, truncated) = client.job_tasks(id, failed, output, limit).await?;
            if json {
                emit(
                    "job",
                    out::JobOut {
                        job: out::Job::from(&job),
                        tasks: tasks
                            .iter()
                            .map(|t| out::Task::from_view(t, output))
                            .collect(),
                        tasks_truncated: truncated,
                    },
                );
                return Ok(0);
            }
            print_summary(&job);
            println!("  {}", isolation_line(&job));
            print_blocked(&job, "  ");
            print_waiting(&job, "  ");
            // What `--mem` should have been, at least.
            let most = tasks
                .iter()
                .filter_map(|t| Some((t.last.as_ref()?.usage?.peak_mem_mb?, t.index)))
                .max_by_key(|&(mb, index)| (mb, std::cmp::Reverse(index)));
            if let Some((mb, index)) = most.filter(|_| tasks.len() > 1) {
                println!("  most memory used by a task shown here: {mb} MiB (task {index})");
            }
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
                    "  task {:<6} {:<10} failures {:<2} exit {:<4} {:>8}  {}{}",
                    t.index,
                    format!("{:?}", t.status).to_lowercase(),
                    t.attempts,
                    code,
                    ms,
                    t.worker.as_deref().unwrap_or(""),
                    t.last.as_ref().map(usage_text).unwrap_or_default()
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
        Cmd::Wait { conn, id, json } => {
            let mut client = connect(&conn).await?;
            if json {
                let job = wait_quiet(&mut client, id).await?;
                emit(
                    "job",
                    out::JobOut {
                        job: out::Job::from(&job),
                        tasks: vec![],
                        tasks_truncated: false,
                    },
                );
                return Ok(exit_code(&job));
            }
            wait_job(&mut client, id).await
        }
        Cmd::Service { cmd } => service_cmd(cmd).await,
        Cmd::Cancel { conn, id, json } => {
            let mut client = connect(&conn).await?;
            client.cancel(id).await?;
            if json {
                emit("cancelled", out::CancelledOut { job_id: id });
                return Ok(0);
            }
            println!(
                "cancelled job {id} (pending tasks dropped, running tasks killed, \
                 jobs depending on it cancelled)"
            );
            Ok(0)
        }
        Cmd::Fetch {
            conn,
            id,
            out,
            task,
            flatten,
            force,
        } => {
            let mut client = connect(&conn).await?;
            client.require_artifacts()?;
            let job = client.job(id).await?;
            let out = out.unwrap_or_else(|| PathBuf::from(format!("cmesh-job-{id}")));
            if !job.finished {
                eprintln!("note: job {id} is still running; fetching the outputs published so far");
            }
            let (r, left_out) = if flatten {
                let r = transfer::fetch_job_flat(&mut client, id, &out, task, force).await?;
                (r.fetched, r.left_out)
            } else {
                let r = transfer::fetch_job(&mut client, id, &out, task, force).await?;
                (r, 0)
            };
            println!(
                "fetched {} files ({}) from {} task(s) into {}",
                r.files,
                fmt_bytes(r.bytes),
                r.tasks,
                out.display()
            );
            if left_out > 0 {
                eprintln!(
                    "note: left out {left_out} file(s) whose name another output also has; \
                     kept the one from the highest task index (--force)"
                );
            }
            if r.without_outputs > 0 {
                println!(
                    "{} task(s) have no outputs (not finished, failed, cancelled, or the job collects nothing)",
                    r.without_outputs
                );
            }
            Ok(if r.tasks == 0 && r.without_outputs > 0 {
                2
            } else {
                0
            })
        }
        Cmd::Token {
            cmd:
                TokenCmd::Create {
                    conn,
                    name,
                    expires,
                },
        } => {
            let mut client = connect(&conn).await?;
            let (token, info) = client.token_create(name, expires).await?;
            eprintln!(
                "created worker token {}{}; it is shown only now, store it safely:",
                info.label(),
                info.expires_ms
                    .map(|e| format!(", expires {}", fmt_time(e)))
                    .unwrap_or_default()
            );
            println!("{token}");
            Ok(0)
        }
        Cmd::Token {
            cmd: TokenCmd::List { conn },
        } => {
            let mut client = connect(&conn).await?;
            let (tokens, shared_enabled, shared_workers) = client.token_list().await?;
            print_tokens(&tokens);
            println!(
                "\nshared worker token: {}{}",
                if shared_enabled {
                    "accepted"
                } else {
                    "disabled"
                },
                if shared_workers.is_empty() {
                    String::new()
                } else {
                    format!(
                        ", used by {}",
                        shared_workers
                            .iter()
                            .map(|w| format!("{} (#{})", w.name, w.id))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                }
            );
            Ok(0)
        }
        Cmd::Token {
            cmd: TokenCmd::Revoke { conn, id_or_name },
        } => {
            let mut client = connect(&conn).await?;
            let (info, disconnected) = client.token_revoke(&id_or_name).await?;
            println!(
                "revoked worker token {}; {disconnected} worker session(s) disconnected",
                info.label()
            );
            Ok(0)
        }
        Cmd::Artifacts {
            cmd: ArtifactsCmd::Status { conn },
        } => {
            let mut client = connect(&conn).await?;
            let s = client.artifact_status().await?;
            println!(
                "ARTIFACT STORE  {} blobs, {} of {} used{}",
                s.blob_count,
                fmt_bytes(s.total_bytes),
                fmt_bytes(s.max_total_bytes),
                if s.reserved_bytes > 0 {
                    format!(
                        ", {} reserved by {} upload(s) in progress",
                        fmt_bytes(s.reserved_bytes),
                        s.active_uploads
                    )
                } else {
                    String::new()
                }
            );
            println!(
                "  since start: uploaded {} in {} new blob(s), downloaded {}; {} data connection(s) open",
                fmt_bytes(s.uploaded_bytes),
                s.uploaded_blobs,
                fmt_bytes(s.downloaded_bytes),
                s.data_connections
            );
            Ok(0)
        }
        Cmd::Artifacts {
            cmd:
                ArtifactsCmd::Gc {
                    conn,
                    min_idle_secs,
                },
        } => {
            let mut client = connect(&conn).await?;
            let (deleted, freed, remaining) = client.artifact_gc(min_idle_secs).await?;
            println!(
                "deleted {deleted} unreferenced blob(s), freed {}; {} remain",
                fmt_bytes(freed),
                fmt_bytes(remaining)
            );
            Ok(0)
        }
    }
}

/// Hashes the `--input`s, uploads what the coordinator lacks and returns
/// the input manifest digest. Progress goes to stderr.
async fn upload_inputs(
    client: &mut Client,
    inputs: &[String],
) -> Result<computemesh::artifacts::Digest> {
    use std::io::Write;
    let args = inputs
        .iter()
        .map(|s| transfer::parse_input_arg(s))
        .collect::<Result<Vec<_>>>()?;
    eprint!("hashing inputs… ");
    let prepared = tokio::task::spawn_blocking(move || transfer::prepare_inputs(&args)).await??;
    eprintln!(
        "{} files, {}",
        prepared.manifest.len(),
        fmt_bytes(prepared.manifest.total_size())
    );
    let mut conn = client.data_connector().connect().await?;
    let mut last = std::time::Instant::now();
    let mut progress = |sent: u64, total: u64| {
        if last.elapsed() >= Duration::from_millis(200) || sent == total {
            last = std::time::Instant::now();
            eprint!("\ruploading {} / {}   ", fmt_bytes(sent), fmt_bytes(total));
            std::io::stderr().flush().ok();
        }
    };
    let r = transfer::upload_inputs(&mut conn, &prepared, &mut progress).await?;
    if r.uploaded_bytes > 0 {
        eprintln!();
    }
    eprintln!(
        "inputs {}: uploaded {}, skipped {} already on the coordinator (deduplicated per whole file)",
        r.manifest,
        fmt_bytes(r.uploaded_bytes),
        fmt_bytes(r.skipped_bytes)
    );
    Ok(r.manifest)
}

/// Submits `job` under an idempotency key (the given one, or a random one).
/// If the connection fails after the request may have reached the
/// coordinator, reconnects and retries **once** with the same key: the
/// coordinator then returns the job if the first attempt was committed,
/// instead of creating a second one. Not retried against a 1.0.0
/// coordinator, which ignores the key.
fn parse_env(env: &[String]) -> Result<Vec<(String, String)>> {
    env.iter()
        .map(|kv| match kv.split_once('=') {
            Some((k, v)) => Ok((k.to_string(), v.to_string())),
            None => bail!("--env expects KEY=VALUE, got {kv:?}"),
        })
        .collect()
}

async fn service_cmd(cmd: ServiceCmd) -> Result<i32> {
    match cmd {
        ServiceCmd::Run {
            conn,
            name,
            replicas,
            port,
            health,
            start_period,
            health_interval,
            health_threshold,
            max_backoff,
            runtime,
            model,
            cpus,
            mem,
            gpus,
            vram,
            mut require_tags,
            env,
            secret_env: _, // checked in `async_main`
            mut inputs,
            command,
            json,
        } => {
            if replicas == 0 || replicas as usize > computemesh::protocol::MAX_REPLICAS {
                bail!(
                    "--replicas must be 1 to {}",
                    computemesh::protocol::MAX_REPLICAS
                );
            }
            let (command, service) = match (runtime, model) {
                (Some(rt), Some(model)) => {
                    let rt: computemesh::runtime::Runtime =
                        rt.parse().map_err(|e: String| anyhow::anyhow!(e))?;
                    let m = computemesh::runtime::model_service(rt, &model, &command)
                        .map_err(|e| anyhow::anyhow!(e))?;
                    inputs.push(m.input);
                    require_tags.extend(m.require_tag);
                    (m.command, m.service)
                }
                _ => {
                    if command.is_empty() {
                        bail!("give the replica command after --, or --runtime and --model");
                    }
                    if let Some(warning) = quoting_warning(&command) {
                        eprintln!("{warning}");
                    }
                    let health = health
                        .map(|h| {
                            computemesh::protocol::HealthCheck::parse_probe(&h).map(|probe| {
                                computemesh::protocol::HealthCheck {
                                    probe,
                                    interval_secs: health_interval,
                                    timeout_secs: health_interval.clamp(1, 3),
                                    failure_threshold: health_threshold,
                                    start_period_secs: start_period,
                                }
                            })
                        })
                        .transpose()
                        .map_err(|e| anyhow::anyhow!(e))?;
                    (
                        command.join(" "),
                        computemesh::protocol::ServiceSpec {
                            port,
                            health,
                            max_backoff_secs: max_backoff,
                        },
                    )
                }
            };
            let mut job = JobSpec {
                name: name.unwrap_or_else(|| command.chars().take(40).collect()),
                command,
                start: 0,
                end: i64::from(replicas) - 1,
                step: 1,
                cpus,
                min_mem_mb: 0,
                mem_mb: mem,
                require_tags,
                max_attempts: 1,
                timeout_secs: None,
                cwd: None,
                env: parse_env(&env)?,
                inputs: None,
                collect: vec![],
                max_output_bytes: None,
                gpus,
                vram_mb: vram,
                after: vec![],
                inputs_from: vec![],
                isolation: Default::default(),
                broker: None,
                service: Some(service),
            };
            let mut client = connect(&conn).await?;
            client.require_services()?;
            if gpus > 0 {
                client.require_gpus()?;
            }
            if !inputs.is_empty() {
                client.require_artifacts()?;
                job.inputs = Some(upload_inputs(&mut client, &inputs).await?);
            }
            let (_, id, n) = submit_job(&conn, job, None).await?;
            if json {
                emit(
                    "submitted",
                    out::SubmittedOut {
                        job_id: id,
                        tasks: n,
                        job: None,
                    },
                );
                return Ok(0);
            }
            println!("started service {id} ({n} replicas); see `cmesh service list`");
            Ok(0)
        }
        ServiceCmd::List { conn, json } => {
            let mut client = connect(&conn).await?;
            let (_, jobs, _) = client.status().await?;
            let services: Vec<_> = jobs.iter().filter(|j| j.service && !j.finished).collect();
            if json {
                let services = services.into_iter().map(out::Service::from).collect();
                emit("services", out::ServicesOut { services });
                return Ok(0);
            }
            if services.is_empty() {
                println!("no services running");
                return Ok(0);
            }
            println!("  ID     NAME                 READY  RESTARTS  ENDPOINTS");
            for j in services {
                println!(
                    "  {:<6} {:<20} {:>2}/{:<2}  {:>8}  {}",
                    j.id,
                    truncate(&j.name, 20),
                    j.ready_replicas(),
                    j.total,
                    j.restarts,
                    if j.endpoints.is_empty() {
                        "-".to_string()
                    } else {
                        j.endpoints.join(" ")
                    }
                );
                print_blocked(j, "         ");
                print_waiting(j, "         ");
            }
            Ok(0)
        }
        ServiceCmd::Stop { conn, id, json } => {
            let mut client = connect(&conn).await?;
            if !client.job(id).await?.service {
                bail!("job {id} is not a service; use `cmesh cancel`");
            }
            client.cancel(id).await?;
            if json {
                emit("cancelled", out::CancelledOut { job_id: id });
                return Ok(0);
            }
            println!("stopped service {id}");
            Ok(0)
        }
    }
}

async fn submit_job(
    conn: &Conn,
    job: JobSpec,
    request_id: Option<String>,
) -> Result<(Client, u64, usize)> {
    let explicit = request_id.is_some();
    let rid = request_id.unwrap_or_else(|| format!("cli-{}", generate_token()));
    let mut client = connect(conn).await?;
    if job.uses_artifacts() || job.max_output_bytes.is_some() {
        client.require_artifacts()?;
    }
    if job.service.is_some() {
        client.require_services()?;
    }
    if !job.after.is_empty() || !job.inputs_from.is_empty() {
        // An older coordinator would ignore the dependencies and run the
        // job at once.
        client.require_dependencies()?;
    }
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

/// Waits, printing nothing, until job `id`'s outcome is complete (committed,
/// with a 1.0.1+ coordinator), and returns it.
async fn wait_quiet(client: &mut Client, id: u64) -> Result<JobView> {
    loop {
        let job = client.job(id).await?;
        if client.is_complete(&job) {
            return Ok(job);
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn wait_job(client: &mut Client, id: u64) -> Result<i32> {
    use std::io::Write;
    let mut shown_reasons: Vec<String> = Vec::new();
    let mut said_committing = false;
    let mut shown_wait: Option<(Instant, Vec<String>)> = None;
    loop {
        let job = client.job(id).await?;
        // These texts hold counts that change all the time.
        let due = shown_wait.as_ref().is_none_or(|(at, shown)| {
            at.elapsed() >= Duration::from_secs(60) && *shown != job.wait_reasons
        });
        if job.running == 0 && !job.wait_reasons.is_empty() && due {
            println!();
            print_waiting(&job, "");
            shown_wait = Some((Instant::now(), job.wait_reasons.clone()));
        }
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
            return Ok(exit_code(&job));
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
            if r.starts_with("waiting for") {
                println!("{prefix}{r}");
            } else {
                println!("{prefix}waiting: {r}");
            }
        }
    } else if job.no_eligible_worker {
        println!(
            "{prefix}waiting: no connected worker meets this job's --cpus/--mem/--min-mem/--require"
        );
    }
}

/// Why queued tasks do not run yet although some worker could run them.
fn print_waiting(job: &JobView, prefix: &str) {
    for r in &job.wait_reasons {
        println!("{prefix}queued: {r}");
    }
}

/// `  cpu 3.2s  mem 315 MiB`, or nothing if unknown.
fn usage_text(r: &TaskResult) -> String {
    let u = r.usage;
    let cpu = u
        .and_then(|u| u.cpu_ms)
        .map(|ms| format!("  cpu {}", fmt_ms(ms)));
    let mem = u
        .and_then(|u| u.peak_mem_mb)
        .map(|mb| format!("  mem {mb} MiB"));
    cpu.into_iter().chain(mem).collect()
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
    if !job.depends_on.is_empty() {
        let ids: Vec<String> = job.depends_on.iter().map(|d| d.to_string()).collect();
        println!("  depends on job {}", ids.join(", "));
    }
    if let Some(r) = &job.cancel_reason {
        println!("  cancelled: {r}");
    }
    if job.failed > 0 && job.finished {
        println!("  inspect failures: cmesh job {} --failed --output", job.id);
    }
}

/// Where a job's tasks run. An older coordinator does not say, and a guess
/// of "native" (or silence) would hide exactly what this line is for.
fn isolation_line(job: &JobView) -> String {
    match (job.isolation.as_deref(), &job.broker_policy) {
        (Some(i), Some(policy)) => format!("isolation: {i}, policy {policy}"),
        (Some(i), None) => format!("isolation: {i}"),
        (None, _) => "isolation: unknown (the coordinator is too old to report it)".into(),
    }
}

/// Resolves on Ctrl-C, or on SIGTERM on Unix (what service managers send).
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// Exit code of `cmesh wait` / `submit --wait` for a finished job: 0 only
/// if every task succeeded. A failed task, a job the coordinator cancelled
/// (a dependency failed) and, from 1.2.2, a job a user cancelled (or, from
/// 1.3, a stopped service) give 2, so neither a pipeline script nor an evidence
/// recorder mistakes unfinished work for success.
fn exit_code(job: &JobView) -> i32 {
    if out::job_state(job) == "succeeded" {
        0
    } else {
        2
    }
}

async fn connect(conn: &Conn) -> Result<Client> {
    let fp = parse_fingerprint(&conn.fingerprint)?;
    Client::connect(&conn.coordinator, &fp, &conn.token).await
}

/// The options that decide whether a job is sandboxed, and what it may reach.
const ISOLATION_FLAGS: [&str; 5] = [
    "--isolation",
    "--broker-policy",
    "--broker-network",
    "--broker-credential",
    "--broker-mcp",
];

/// The words of `command` that `cmesh` may have been meant to read (without
/// their `=value`): everything up to a `--`. Empty if `--` comes right before
/// the command, which says that all of it is the command's own.
///
/// `args` is the whole command line; `command` is always its tail.
fn unprotected_words<'a>(
    args: &[std::ffi::OsString],
    command: &'a [String],
) -> impl Iterator<Item = &'a str> {
    let before = args.len().checked_sub(command.len() + 1);
    let protected = before.is_some_and(|i| args[i] == "--");
    command
        .iter()
        .take_while(move |w| !protected && *w != "--")
        .map(|w| w.split_once('=').map_or(w.as_str(), |(flag, _)| flag))
}

/// An isolation option written after the command's first word, where it is
/// passed to the command instead of being applied: `cmesh submit ./tool.sh
/// --isolation broker` would run natively (broker acceptance F-6). Only words
/// that spell one of these options exactly are caught.
fn misplaced_isolation_flag<'a>(
    args: &[std::ffi::OsString],
    command: &'a [String],
) -> Option<&'a str> {
    unprotected_words(args, command).find(|flag| ISOLATION_FLAGS.contains(flag))
}

/// The long options of a subcommand, from its definition. `--help` is not
/// among them: after a command it is always the command's.
fn long_options(subcommand: &[&str]) -> Vec<String> {
    let root = Cli::command();
    let mut cmd = &root;
    for name in subcommand {
        cmd = cmd.find_subcommand(name).expect("a cmesh subcommand");
    }
    cmd.get_arguments()
        .filter_map(|a| a.get_long())
        .map(|l| format!("--{l}"))
        .collect()
}

/// Other cmesh options after the command's first word (broker acceptance
/// O-2), each once. They may well be the command's own (`python train.py
/// --timeout 5`), so this is a warning, and `--` silences it. Short options
/// are left out: `-r` or `-n` say too little about whose they are.
fn misplaced_options<'a>(
    args: &[std::ffi::OsString],
    command: &'a [String],
    known: &[String],
) -> Vec<&'a str> {
    let mut found = Vec::new();
    for word in unprotected_words(args, command) {
        if known.iter().any(|k| k == word) && !found.contains(&word) {
            found.push(word);
        }
    }
    found
}

fn misplaced_option_warning(cmd: &Cmd) -> Option<String> {
    let (command, path): (_, &[&str]) = match cmd {
        Cmd::Submit { command, .. } => (command, &["submit"]),
        Cmd::Service {
            cmd: ServiceCmd::Run { command, .. },
        } => (command, &["service", "run"]),
        _ => return None,
    };
    let args: Vec<_> = std::env::args_os().collect();
    let found = misplaced_options(&args, command, &long_options(path));
    if found.is_empty() {
        return None;
    }
    Some(format!(
        "warning: passed to the command, not applied by cmesh, because it comes after the \
         command: {}. Put cmesh options before the command. If it is the command's own, write \
         `--` before the command: cmesh {} [OPTIONS] -- <COMMAND>...",
        found.join(", "),
        path.join(" ")
    ))
}

/// `--env` names that look like secrets and were not allowed by name, and
/// whether to refuse them (issue #10). Values are never printed.
fn secret_env_problem(cmd: &Cmd) -> Option<(bool, String)> {
    let (env, opts) = match cmd {
        Cmd::Submit {
            env, secret_env, ..
        }
        | Cmd::Service {
            cmd: ServiceCmd::Run {
                env, secret_env, ..
            },
        } => (env, secret_env),
        _ => return None,
    };
    let mut found: Vec<&str> = Vec::new();
    for (name, _) in env.iter().filter_map(|kv| kv.split_once('=')) {
        if looks_secret(name)
            && !found.contains(&name)
            && !opts.allow_secret_env.iter().any(|a| a == name)
        {
            found.push(name);
        }
    }
    if found.is_empty() {
        return None;
    }
    let refuse = opts.refuse_secret_env;
    Some((
        refuse,
        format!(
            "secret-looking --env name{}: {}. The value is stored unencrypted in the \
             coordinator's database and sent to whichever worker runs the job. {}: --allow-secret-env {}",
            if refuse { " refused" } else { "" },
            found.join(", "),
            if refuse {
                "To send it anyway"
            } else {
                "If that is intended, add"
            },
            found.join(" --allow-secret-env "),
        ),
    ))
}

fn misplaced_flag_error(cmd: &Cmd) -> Option<String> {
    let (command, name, fix) = match cmd {
        Cmd::Submit { command, .. } => (
            command,
            "submit",
            "put it before the command to apply it to the job",
        ),
        Cmd::Service {
            cmd: ServiceCmd::Run { command, .. },
        } => (
            command,
            "service run",
            "services only run natively and have no such option",
        ),
        _ => return None,
    };
    let args: Vec<_> = std::env::args_os().collect();
    let flag = misplaced_isolation_flag(&args, command)?;
    Some(format!(
        "'{flag}' comes after the command, so it would be passed to the command and would \
         not isolate the job: {fix}. If it is the command's own option, write `--` before \
         the command: cmesh {name} [OPTIONS] -- <COMMAND>..."
    ))
}

/// The task command is one shell string: the words after `--` are joined
/// with spaces (as `ssh host cmd ...` does), so quotes the local shell
/// removed are not restored. When a word other than the first contains
/// whitespace, that is almost always a quoted argument that will be split
/// again on the worker, e.g. `sh -c 'sleep 1; echo hi'` runs `sh -c sleep`.
fn quoting_warning(words: &[String]) -> Option<String> {
    if words.len() < 2
        || !words[1..]
            .iter()
            .any(|w| w.chars().any(char::is_whitespace))
    {
        return None;
    }
    Some(format!(
        "warning: the command runs as one shell string, `{}`; quotes around \
         arguments are not kept. To keep them, pass the whole command as one \
         quoted argument, e.g. cmesh submit -- 'sh -c \"sleep 1; echo {{i}}\"'",
        words.join(" ")
    ))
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

fn print_tokens(tokens: &[WorkerTokenInfo]) {
    println!("WORKER TOKENS  {}", tokens.len());
    if tokens.is_empty() {
        println!("  (none; create one with `cmesh token create --name <machine>`)");
        return;
    }
    let now = computemesh::scheduler::now_unix_ms();
    println!(
        "  ID            NAME                 CREATED           LAST USED         EXPIRES           STATE     WORKERS"
    );
    for t in tokens {
        let state = if t.revoked_ms.is_some() {
            "revoked"
        } else if t.expires_ms.is_some_and(|e| e <= now) {
            "expired"
        } else {
            "active"
        };
        let workers = t
            .workers
            .iter()
            .map(|w| format!("{} (#{})", w.name, w.id))
            .collect::<Vec<_>>()
            .join(", ");
        println!(
            "  {:<13} {:<20} {:<17} {:<17} {:<17} {:<9} {}",
            t.id,
            truncate(t.name.as_deref().unwrap_or("-"), 20),
            fmt_time(t.created_ms),
            t.last_used_ms
                .map(fmt_time)
                .unwrap_or_else(|| "never".into()),
            t.expires_ms.map(fmt_time).unwrap_or_else(|| "never".into()),
            match t.revoked_ms {
                Some(r) => format!("{state} {}", fmt_time(r)),
                None => state.to_string(),
            },
            if workers.is_empty() {
                "-".into()
            } else {
                workers
            }
        );
    }
}

/// Unix milliseconds as `YYYY-MM-DD HH:MM` (UTC).
fn fmt_time(ms: u64) -> String {
    let secs = ms / 1000;
    let (days, rem) = (secs / 86_400, secs % 86_400);
    // Civil-from-days (Howard Hinnant's algorithm).
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}",
        rem / 3600,
        (rem % 3600) / 60
    )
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

/// `0: NVIDIA GeForce RTX 4090 (24 GiB, driver 550.54.15, compute 8.9)`.
fn gpu_detail(g: &computemesh::protocol::GpuInfo) -> String {
    let mut parts = vec![fmt_vram(g.vram_mb)];
    if let Some(d) = &g.driver {
        parts.push(format!("driver {d}"));
    }
    if let Some(c) = &g.compute_capability {
        parts.push(format!("compute {c}"));
    }
    format!("{}: {} ({})", g.index, g.name, parts.join(", "))
}

fn fmt_vram(mb: u64) -> String {
    if mb == 0 {
        "VRAM unknown/shared".into()
    } else {
        format!("{:.0} GiB", mb as f64 / 1024.0)
    }
}

/// `gpus 1/2 busy: 0 NVIDIA RTX 4090 24 GiB (busy), 1 …` for a worker with
/// GPUs.
fn gpu_line(w: &WorkerView) -> Option<String> {
    if w.info.gpus.is_empty() {
        return None;
    }
    let devices: Vec<String> = w
        .info
        .gpus
        .iter()
        .map(|g| {
            format!(
                "{} {} {}{}",
                g.index,
                truncate(&g.name, 32),
                fmt_vram(g.vram_mb),
                if w.busy_gpus.contains(&g.index) {
                    " (busy)"
                } else {
                    ""
                }
            )
        })
        .collect();
    Some(format!(
        "gpus {}/{} busy: {}",
        w.busy_gpus.len(),
        w.info.gpus.len(),
        devices.join(", ")
    ))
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

/// Workers send a heartbeat every 3 seconds, so a shorter timeout drops
/// healthy ones over and over until their tasks fail.
const MIN_HEARTBEAT_TIMEOUT_SECS: u64 = 5;

fn usable_heartbeat_timeout(secs: u64) -> u64 {
    if secs < MIN_HEARTBEAT_TIMEOUT_SECS {
        eprintln!(
            "warning: --heartbeat-timeout {secs} would drop healthy workers, which send a \
             heartbeat every 3 seconds; using {MIN_HEARTBEAT_TIMEOUT_SECS}"
        );
    }
    secs.max(MIN_HEARTBEAT_TIMEOUT_SECS)
}

/// `cmesh coordinator --show-credentials`: prints what a fresh start prints,
/// from the state directory, without starting.
fn show_coordinator_credentials(state_dir: &std::path::Path) -> Result<i32> {
    let creds = computemesh::coordinator::Credentials::load(state_dir)?.with_context(|| {
        format!(
            "no credentials in {} (start the coordinator once to create them)",
            state_dir.display()
        )
    })?;
    let fp = computemesh::transport::ServerIdentity::load_or_create(state_dir)?
        .fingerprint()
        .to_string();
    println!("  fingerprint:  {fp}");
    println!("  worker token: {}", creds.worker_token);
    println!("  admin token:  {}", creds.admin_token);
    Ok(0)
}

/// What to tell other machines to connect to: this machine's hostname
/// (resolvable on most home networks), or a placeholder.
fn this_host_hint() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .filter(|o| o.status.success())
                .and_then(|o| String::from_utf8(o.stdout).ok())
        })
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty() && h.len() <= 253)
        .unwrap_or_else(|| "<this-host>".to_string())
}

/// Warns when this worker's tasks could read a coordinator's credentials:
/// tasks run as the worker's OS user, so a worker sharing the coordinator's
/// user hands every task the admin token (1.2.1).
fn warn_if_coordinator_readable(worker_dir: &std::path::Path) {
    if let Some(creds) = readable_coordinator_credentials(worker_dir) {
        eprintln!(
            "WARNING: this worker's tasks can read the coordinator credentials in {}.\n\
             \x20        Any task could take the admin token and run commands on every machine.\n\
             \x20        Run the worker as a separate OS user (see README, \"Join every machine\").",
            creds.display()
        );
    }
}

/// A coordinator `credentials.json` this user can read, looked for in the
/// usual places around `worker_dir`.
fn readable_coordinator_credentials(worker_dir: &std::path::Path) -> Option<PathBuf> {
    let mut candidates = vec![default_state_dir()];
    if let Ok(d) = std::env::var("CMESH_STATE_DIR") {
        candidates.push(PathBuf::from(d));
    }
    if let Some(parent) = worker_dir.parent() {
        candidates.push(parent.to_path_buf());
        // Sibling layouts such as `$WORK/coord` next to `$WORK/w1`; a bounded
        // look, since the parent may be a large shared directory.
        if let Ok(entries) = std::fs::read_dir(parent) {
            candidates.extend(
                entries
                    .flatten()
                    .take(256)
                    .map(|e| e.path())
                    .filter(|p| p.as_path() != worker_dir && p.is_dir()),
            );
        }
    }
    candidates
        .into_iter()
        .map(|dir| dir.join("credentials.json"))
        .find(|creds| std::fs::File::open(creds).is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_timeout_has_a_floor() {
        for (asked, used) in [(0, 5), (2, 5), (5, 5), (15, 15), (3600, 3600)] {
            assert_eq!(usable_heartbeat_timeout(asked), used);
        }
    }

    fn finished(succeeded: usize, failed: usize, cancelled: usize) -> JobView {
        let mut j: JobView = serde_json::from_value(serde_json::json!({
            "id": 1, "name": "j", "total": succeeded + failed + cancelled,
            "pending": 0, "running": 0, "succeeded": succeeded, "failed": failed,
            "cancelled": cancelled, "elapsed_ms": 1, "finished": true
        }))
        .unwrap();
        j.durable = true;
        j
    }

    /// 1.2.2: exit 0 only when no task failed or was cancelled.
    #[test]
    fn wait_exits_nonzero_unless_every_task_succeeded() {
        assert_eq!(exit_code(&finished(3, 0, 0)), 0);
        assert_eq!(exit_code(&finished(2, 1, 0)), 2);
        // A user cancel (no cancel_reason) used to exit 0.
        assert_eq!(exit_code(&finished(0, 0, 2)), 2);
        assert_eq!(exit_code(&finished(1, 0, 1)), 2);
        let mut dep = finished(0, 0, 1);
        dep.cancel_reason = Some("dependency failed".into());
        assert_eq!(exit_code(&dep), 2);
    }

    #[test]
    fn isolation_flags_after_the_command_are_found() {
        // `line` after `cmesh submit`; `n` words of it are the command.
        let f = |line: &str, n: usize| {
            let words: Vec<String> = line.split(' ').map(String::from).collect();
            let args: Vec<std::ffi::OsString> = ["cmesh", "submit"]
                .into_iter()
                .map(Into::into)
                .chain(words.iter().map(Into::into))
                .collect();
            misplaced_isolation_flag(&args, &words[words.len() - n..]).map(String::from)
        };
        for flag in ISOLATION_FLAGS {
            assert_eq!(f(&format!("./t {flag} x"), 3).as_deref(), Some(flag));
            assert_eq!(
                f(&format!("-r 0:1 ./t a {flag}=x"), 3).as_deref(),
                Some(flag)
            );
            // `--` makes it the command's own.
            assert_eq!(f(&format!("-r 0:1 -- ./t {flag} x"), 3), None);
            assert_eq!(f(&format!("./t -- {flag} x"), 4), None);
        }
        // Other options after a command stay the command's; see below.
        assert_eq!(f("python train.py --timeout 5 --require x", 6), None);
        assert_eq!(f("kafka --broker-list h:9092 --isolation-level 1", 5), None);
        assert_eq!(f("true", 1), None);
    }

    #[test]
    fn other_options_after_the_command_are_found() {
        let f = |sub: &[&str], line: &str, n: usize| {
            let words: Vec<String> = line.split(' ').map(String::from).collect();
            let args: Vec<std::ffi::OsString> = ["cmesh"]
                .iter()
                .chain(sub)
                .map(Into::into)
                .chain(words.iter().map(Into::into))
                .collect();
            misplaced_options(&args, &words[words.len() - n..], &long_options(sub)).join(" ")
        };
        let submit: &[&str] = &["submit"];
        let service: &[&str] = &["service", "run"];
        assert_eq!(
            f(submit, "./t a --require gpu --timeout=5 --require x", 7),
            "--require --timeout"
        );
        // `--` makes them the command's own.
        assert_eq!(f(submit, "-r 0:1 -- ./t --timeout 5", 3), "");
        assert_eq!(f(submit, "./t --wait -- x --timeout 5", 6), "--wait");
        // Whole words only, and never --help.
        assert_eq!(f(submit, "./t --timeouts --help --version -r 3", 6), "");
        // Each subcommand has its own options.
        assert_eq!(f(service, "./t --timeout 5 --replicas 2", 5), "--replicas");
        // Every isolation option is a submit option, so a rename is noticed.
        for flag in ISOLATION_FLAGS {
            assert!(long_options(submit).iter().any(|o| o == flag), "{flag}");
        }
    }

    #[test]
    fn isolation_lines() {
        let mut j = finished(1, 0, 0);
        j.isolation = Some("native".into());
        assert_eq!(isolation_line(&j), "isolation: native");
        j.isolation = Some("broker".into());
        j.broker_policy = Some("sha256:ab".into());
        assert_eq!(isolation_line(&j), "isolation: broker, policy sha256:ab");
        (j.isolation, j.broker_policy) = (None, None);
        assert!(isolation_line(&j).starts_with("isolation: unknown"));
    }

    #[test]
    fn quoting_warning_only_for_split_arguments() {
        let w = |v: &[&str]| quoting_warning(&v.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        // One quoted string, or plain words: nothing is lost.
        assert_eq!(w(&["sleep 1; echo {i}"]), None);
        assert_eq!(w(&["blender", "-b", "scene.blend", "-f", "{i}"]), None);
        // A quoted argument with spaces is split again on the worker.
        let msg = w(&["sh", "-c", "sleep 1; echo {i}"]).unwrap();
        assert!(msg.contains("`sh -c sleep 1; echo {i}`"), "{msg}");
    }

    #[test]
    fn byte_sizes() {
        assert_eq!(parse_bytes("123"), Ok(123));
        assert_eq!(parse_bytes("2K"), Ok(2048));
        assert_eq!(parse_bytes("512M"), Ok(512 << 20));
        assert_eq!(parse_bytes("50G"), Ok(50 << 30));
        // The CLI's --cache-max-bytes default is the library's, which holds
        // at least one task's default output limit (asserted at compile
        // time in `worker`).
        assert_eq!(
            parse_bytes("50G"),
            Ok(computemesh::worker::DEFAULT_CACHE_MAX_BYTES)
        );
        assert_eq!(parse_bytes("1GiB"), Ok(1 << 30));
        assert_eq!(parse_bytes("3MB"), Ok(3 << 20));
        assert!(parse_bytes("x").is_err());
        assert!(parse_bytes("5Q").is_err());
        assert!(parse_bytes("99999999T").is_err());
    }

    #[test]
    fn status_shows_gpus() {
        let info: computemesh::protocol::NodeInfo = serde_json::from_value(serde_json::json!({
            "name": "n", "os": "linux", "arch": "x86_64", "cpus": 8, "slots": 8,
            "mem_mb": 0, "tags": [], "features": ["gpus"],
            "gpus": [
                {"index": 0, "name": "NVIDIA GeForce RTX 4090", "vram_mb": 24564, "kind": "cuda"},
                {"index": 1, "name": "Tesla T4", "vram_mb": 0, "kind": "cuda"}
            ]
        }))
        .unwrap();
        let mut w = WorkerView {
            id: 1,
            info,
            addr: String::new(),
            busy_slots: 0,
            reserved_mem_mb: 0,
            running: 0,
            completed: 0,
            failed: 0,
            connected_secs: 0,
            busy_gpus: vec![1],
            token: None,
        };
        assert_eq!(
            gpu_line(&w).unwrap(),
            "gpus 1/2 busy: 0 NVIDIA GeForce RTX 4090 24 GiB, 1 Tesla T4 VRAM unknown/shared (busy)"
        );
        w.info.gpus.clear();
        assert!(gpu_line(&w).is_none());
    }

    #[test]
    fn times_are_utc_dates() {
        assert_eq!(fmt_time(0), "1970-01-01 00:00");
        assert_eq!(fmt_time(951_782_400_000 + 3_660_000), "2000-02-29 01:01");
        assert_eq!(fmt_time(1_798_761_600_000), "2027-01-01 00:00");
    }

    #[test]
    fn cli_parses() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }
}
