# Architecture

ComputeMesh has one **coordinator** and any number of **workers**. Clients
(the `cmesh` CLI) talk to the coordinator only. Everything is one binary.
Since 1.1 the coordinator also hosts the **artifact hub** that carries job
inputs and outputs between clients and workers (see
[Artifacts](#artifacts-11) below).

```text
                         ┌──────────────────────── coordinator process ───────────────────────┐
                         │                                                                    │
 cmesh submit/status ──TLS──▶ client conn task ─┐                                             │
 (admin token)           │                     │   ┌───────────────────────────┐              │
                         │                     ├──▶│  Mutex<State>             │              │
 worker "laptop"  ◀──TLS──▶ worker conn task ──┤   │   Scheduler (pure, no I/O)│              │
 (worker token)          │   reader + writer   │   │   connections, finish     │              │
                         │                     │   │   marks                   │              │
 worker "tower"   ◀──TLS──▶ worker conn task ──┤   └─────────────┬─────────────┘              │
                         │                     │                 │ Vec<Op> (sent under lock,  │
                         │ housekeeping task ──┘                 │ so in transition order)    │
                         │ (heartbeat eviction, GC)              ▼                            │
                         │                         ┌──────────────────────────────┐           │
                         │                         │ "cmesh-storage" OS thread    │           │
                         │                         │ group commit ──▶ SQLite (WAL) │──▶ state.db
                         │                         └──────────────────────────────┘           │
                         └────────────────────────────────────────────────────────────────────┘
```

## Components

| Module | Role |
|---|---|
| `src/scheduler.rs` | Pure, synchronous state machine: jobs, tasks, workers, placement, leases, retries, cancel, retention, restore. No I/O, no clock reads except timestamps. |
| `src/coordinator.rs` | TLS listener, authentication, one task per connection, the `Mutex<State>` around the scheduler, heartbeat eviction and job GC. Turns scheduler decisions into `Assign`/`Abort` messages and storage ops. |
| `src/persist.rs` | Glue between scheduler and storage: maps transitions to `Op`s, owns the storage thread (`Persister`), rebuilds the scheduler on start (`restore`). |
| `src/storage.rs` | SQLite schema, migrations, atomic batch `apply`, `load_all`. Knows nothing about the scheduler types. |
| `src/transport.rs` | TLS 1.3 (rustls, *ring* provider) with a self-signed coordinator certificate pinned by SHA-256 fingerprint. |
| `src/protocol.rs` | Wire format: length-prefixed JSON frames, every message type, size limits, `PROTOCOL_VERSION`. See [protocol.md](protocol.md). |
| `src/worker.rs` | Connects, advertises hardware, runs each task with `sh -c` (`cmd /C` on Windows) in its own process group, keeps output tails, enforces timeouts, kills on abort or disconnect. |
| `src/client.rs`, `src/bin/cmesh.rs` | Request/response client and the CLI. |
| `src/artifacts/` | Content-addressed blob store, manifests, staging and collection (ADR 0001, [ARTIFACT_STORE.md](ARTIFACT_STORE.md)). One per node. |
| `src/hub.rs` | 1.1: the coordinator's artifact hub: data-connection server, authorization rules, output checks, lease-fenced publication, pin reconciliation at start. |
| `src/turns.rs` | Sends large new inputs to two workers at a time, or more if the link has room ([TRANSFER_PROTOCOL.md](TRANSFER_PROTOCOL.md#two-workers-at-a-time)). |
| `src/transfer.rs` | 1.1: client side of data connections: input upload (`submit --input`), output download (`fetch`), worker fetch into and upload from its local cache. |
| `src/dependencies.rs` | Job dependencies (`--inputs-from`): builds a dependent job's combined input manifest from its dependencies' published outputs (`deps/<job>/<index>/…`). The waiting / release / cascade logic itself is in the scheduler, which reports `DepEvent`s the coordinator persists. |

## Data flow of one task

1. `cmesh submit` connects (TLS, pinned fingerprint), sends `HelloClient`
   with the admin token, then `Submit { job }`.
2. The coordinator validates the spec, `Scheduler::submit` creates the job
   (all tasks `Pending`, in one per-job FIFO), and an `InsertJob` op plus the
   `next_job` counter go to the storage thread. The client gets
   `Submitted` **only after that batch commits**.
3. `Scheduler::schedule` places tasks on workers with free capacity. Each
   placement reserves the task's slots, memory and GPUs on that worker and issues
   a fresh **lease**. The coordinator sends `Assign { task }` (which carries
   the lease) to that worker's writer task.
4. The worker runs the command and replies `TaskDone { result }` with the
   same lease.
5. `Scheduler::complete` applies the result only if that worker holds the
   task under exactly that lease; otherwise it is stale and ignored. Success
   finishes the task; failure requeues it at the back of its job's queue
   until `max_attempts`. The new task row (status, counters, last result) is
   queued for storage, and `schedule` runs again to use the freed capacity.

## Artifacts (1.1)

```text
 cmesh submit --input ─┐ data conn (admin)       ┌───────── coordinator ─────────┐
 cmesh fetch ◀─────────┼────────────────────────▶│ hub.rs ── BlobStore           │
                       │                         │  <state_dir>/artifacts        │
 worker ── data conn (worker, one lease) ───────▶│  pins: job:<id>,              │
   local BlobStore cache                         │        candidate:<lease>      │
   workspaces/job-J/task-S/lease-L               └───────────────────────────────┘
```

* **Submit.** The CLI hashes the inputs into a manifest without copying
  them, asks the hub which blobs it lacks, uploads those and the manifest
  over a separate data connection, then submits the job with `inputs =
  <manifest digest>`. The coordinator rejects the job unless the manifest
  and every blob are in the hub, and pins them `job:<id>` before the job
  can run.
* **Placement.** A job with `inputs` or `collect` is only eligible on
  workers announcing `artifacts`; otherwise it waits with a blocked reason.
* **Run.** The worker opens a data connection for the lease, fetches what
  its cache lacks, stages a fresh workspace, runs the command there,
  collects the outputs, uploads them as `candidate:<lease>` and reports the
  output manifest in `TaskDone`. See
  [WORKSPACE_SEMANTICS.md](WORKSPACE_SEMANTICS.md).
* **Publish.** The coordinator checks the outputs against the hub (off the
  state lock), lets the scheduler apply its lease fencing, and only for an
  accepted success pins the outputs `job:<id>` once the result is
  committed. Every other outcome releases the lease's candidates. See
  [ADR 0002](decisions/0002-artifact-cli.md).
* **Fetch / GC.** `cmesh fetch` downloads blobs pinned by a job. Job GC
  unpins `job:<id>`, and blob GC (after job GC, hourly, or `cmesh
  artifacts gc`) deletes unpinned blobs idle for an hour.

Blocking store calls (SQLite, file I/O, hashing) run on tokio's blocking
pool, never under the scheduler lock. The coordinator's disk and network
carry every byte; there is no worker-to-worker transfer (see
[TRANSFER_PROTOCOL.md](TRANSFER_PROTOCOL.md#topology)).

## Why the scheduler is a pure state machine

`Scheduler` holds all scheduling state and has no sockets, no files, no
threads and no timers. Inputs are method calls (`add_worker`, `submit`,
`schedule`, `complete`, `remove_worker`, `cancel`, `gc`, `restore_job`);
outputs are return values (assignments, aborts, completion verdicts).

* **Testable in isolation.** Unit tests, plus a property test that runs 400
  random sequences of up to 150 operations (submits, schedules, successful,
  failed, stale and forged completions, worker joins and losses, cancels),
  check every structural invariant after every step
  (slot and memory accounting, one holder per running task, lease agreement,
  queue contents equal pending tasks). No sockets or sleeps.
* **Deterministic.** Placement ties break by lowest worker id, lost work
  is requeued in slot order, so the same inputs give the same decisions.
* **Persistence and networking stay outside.** The coordinator decides what
  to send and what to store from the scheduler's results; the scheduler
  never waits on I/O, so it can run under a plain mutex.
* **Benchmarkable.** `benches/scheduler.rs` measures it directly
  ([benchmarks.md](benchmarks.md)).

## Threading model

* **Coordinator**: one multi-threaded tokio runtime. Per connection there is
  a handler task; worker connections also get a dedicated reader task
  (frame reads are not cancel-safe) and a writer task fed by an mpsc
  channel, which also sends a ping every `heartbeat_timeout / 3` (clamped to
  50 ms..5 s). A `housekeeping` task evicts silent workers and runs GC every
  10 s.
* **One `std::sync::Mutex<State>`** guards the scheduler and the connection
  table. It is never held across an `.await`; every critical section is a
  short synchronous scheduler call plus channel sends. Poisoning is ignored
  because each scheduler mutation leaves it consistent.
* **One storage thread** (`cmesh-storage`) owns the only SQLite connection.
  Ops are sent to it through a std mpsc channel *while the state lock is
  held*, so they arrive in exactly the order the transitions happened. SQLite
  never blocks the async runtime.
* **Worker**: one tokio runtime; one task per running process plus reader
  and writer tasks for the connection.

## Complexity

`J` = jobs with pending work, `W` = connected workers, `A` = assignments
made by the call, `T` = tasks in a job.

| Operation | Cost | Notes |
|---|---|---|
| `schedule` | `O(J + (A + J) · W)` | Returns at once when no worker has a free slot. Never walks queued tasks it cannot place, so queue length does not matter. |
| `complete` | `O(1)` expected | Hash lookups, one queue push on retry. When it finishes a job: plus `O(dependencies + dependents)` of that job, once (dependents are indexed by dependency id; nothing scans all jobs). |
| `submit` | `O(T)` | Allocates one 56-byte `Task` and one queue entry per task. |
| `cancel` | `O(T)` | Drains the queue; scans tasks only if some are still running. |
| `remove_worker` | `O(H log H)` | `H` = tasks the worker held. |
| `gc` | `O(F log F)` | `F` = finished jobs. |
| `restore_job` | `O(T)` | Plus the stored rows of that job. |
| Status report | `O(W + jobs)` | Job report pages are capped at 10,000 tasks (500 with output). |

Measured: about 234 ns per complete+schedule round with 1,000,000 tasks
pending, versus about 15 ms in v0.1 ([benchmarks.md](benchmarks.md)).

Placement is "least loaded eligible worker" (most free slots, then lowest
id). A task that failed skips the workers it failed on while another one
could take it, now or once the batch work there ends. Such retries are
queued in groups that failed on the same workers, and only the head of each
group is looked at, so the cost grows with the number of groups, not of
retries. Jobs are served oldest first; if a job's head task fits nowhere, that
job is skipped for this round, so a younger job with smaller tasks can use
capacity an older job with big tasks is waiting for. This is a deliberate,
documented priority inversion that avoids head-of-line blocking.

`wait_reasons` ([`src/scheduler/wait.rs`](../src/scheduler/wait.rs)) explains
the result to people: what keeps a queued task off the workers that could run
it. It only reads the state. It looks at 256 older jobs at most, and a status
reply explains the 100 oldest waiting jobs, so its cost does not grow with the
queue.

## Resources: slots and memory

A worker offers `slots` (default: logical CPUs) and `mem_mb` (default: all
physical memory, lowered with `cmesh worker --memory`). A task holds `cpus`
slots and `--mem` MiB from assignment until its result is accepted or its
worker is removed.

* `--mem` is a **reservation**: the coordinator never places more than a
  machine's memory worth of reservations on it. It is bookkeeping, not an
  OS limit; a task that uses more is not stopped.
* `--min-mem` is an **eligibility filter** on a machine's *total* memory and
  reserves nothing.
* Workers that report unknown memory (0) only receive tasks with `--mem 0`.

## GPUs (1.2)

**Detection** happens on the worker at start (`src/gpu.rs`), without
linking any vendor library:

* NVIDIA: `nvidia-smi --query-gpu=index,uuid,name,memory.total
  --format=csv,noheader,nounits`, killed after 5 s (its whole process
  group on Unix, so a wrapper script cannot outlive the bound; detection
  never waits for the killed process to be reaped). A missing, failing or
  hung `nvidia-smi` means "no NVIDIA GPUs". The parser skips lines it does
  not understand, tolerates odd whitespace and commas in names, and maps
  `[N/A]` memory (e.g. MIG instances) to 0 = unknown.
* Apple Silicon: one `metal` GPU named after the chip, VRAM **0
  (unknown)**. Its memory is unified with the CPU's and is already offered
  to the mesh as the worker's `mem_mb`; reporting it again as VRAM would
  let the scheduler hand out the same bytes twice, so it is not. Jobs that
  need GPU memory on a Mac should reserve it with `--mem`; `--vram` never
  matches a Mac.
* `--gpus N` keeps the first N detected devices, `--gpus none` disables
  GPUs, `--gpu-ids 0,2` keeps exactly those. When nothing is detected the
  same flags declare `generic` devices with unknown VRAM, for hardware
  ComputeMesh cannot see (AMD, Intel).
* Tags are added for detected hardware and merged with `--tag`: `gpu` +
  `cuda` for NVIDIA, `gpu` for declared devices, but only `metal` for
  Apple, because 1.x users wrote `--require gpu` to mean "has CUDA" and an
  upgraded Mac must not start receiving those jobs. `--gpus` (any GPU) plus
  `--require cuda` is the precise way to ask for NVIDIA.

**Scheduling.** A worker's devices are identified by `GpuInfo.index`.
`Worker::busy_gpus` is the set of indices held by in-flight tasks and each
`InFlight` records the indices it holds, so GPUs follow exactly the same
life cycle as slots and memory: reserved at assignment, released when the
result is accepted (or `Released` for a cancelled task), and dropped with
the worker on disconnect or eviction; a `Stale` result releases nothing.
A task of a job with `gpus = N` fits a worker when N free devices have
`vram_mb ≥ JobSpec.vram_mb`; the scheduler picks the smallest such devices
(then lowest index), keeping large cards for jobs that need them. The
property tests check after every step that no index is held twice, that
`busy_gpus` equals the union of the reservations, that every reserved
device exists and is big enough, and that everything drains to zero.

Only workers announcing the `gpus` feature have usable GPUs (the scheduler
sanitizes `NodeInfo.gpus` in `add_worker`: cleared without the feature,
duplicate indices dropped, capped at 64). 1.0/1.1 workers therefore never
get GPU tasks, which matters because they would not restrict the devices.

**Exposure.** The worker sets `CUDA_VISIBLE_DEVICES` and `CMESH_GPUS` to
the assigned indices and `CUDA_DEVICE_ORDER=PCI_BUS_ID` (so CUDA numbers
devices like `nvidia-smi`), overriding inherited or job values. These are
set after the `CMESH_*` scrub, like `CMESH_CPUS`. As with `--mem`, this is
bookkeeping plus a convention, not isolation: a task without `--gpus` sees
the worker's environment unchanged and can still open any device, and a
task could ignore `CUDA_VISIBLE_DEVICES`.

## Persistence model

State lives in `<state-dir>/state.db` (SQLite, WAL mode).

* **Sparse task rows.** Submitting a job writes one `jobs` row with the spec
  as JSON, even for a million tasks. A `tasks` row is upserted only when a
  task leaves its initial state. A task without a row is pending with zero
  attempts; its index is recomputed from the spec on restore.
* **Running is never persisted.** A running task is stored as pending: after
  a restart its worker connection is gone, so it must run again. This is
  the at-least-once guarantee.
* **Epoch-prefixed leases.** Every start increments a persisted restart
  `epoch`. Leases are numbered `epoch << 40 | counter`, so a restarted
  coordinator can never re-issue a lease an earlier incarnation used,
  without writing every lease to disk.
* **Group commit.** The storage thread takes everything queued when it wakes
  up (up to 1,024 batches) and commits it as one transaction. If that
  transaction fails, each batch is written on its own. A state change that
  still fails is kept and tried again every second, and later changes of the
  same job wait behind it. Requests that a client is waiting for (submit,
  cancel, tokens) are not tried again: the client is told.
* **Acknowledgements.** `Submit` and `CancelJob` are answered only after
  their batch commits. Task completions are not acknowledged to anyone; a
  crash can lose the last few, and those tasks run again. The batch holding
  a job's finish mark is sent acknowledged, and only when it commits and
  the job's outputs are published does the job report `durable` (1.0.1+);
  the batches of a job commit in order, so its results are on disk by then.
* **One coordinator per state directory.** A running coordinator holds a
  lock on `coordinator.lock` in it until its last write is done.
* **Durability level.** Default `synchronous=NORMAL`: committed data
  survives a process crash or kill; the last transactions can be lost on
  power loss or kernel crash, but the database is never corrupted.
  `cmesh coordinator --durable-fsync` uses `synchronous=FULL` (fsync per
  commit) so acknowledged submissions also survive power loss.
* **Schema migrations** are versioned with `PRAGMA user_version`; a
  database written by a newer ComputeMesh is refused rather than misread.

What is persisted: job specs, creation time, cancel and finish marks; task
status, attempts, losses and the last result (exit code, duration, error,
stdout/stderr tails); the restart epoch and the next job id; submission
idempotency keys (schema v2, deleted with their job).

Since 1.1 the last result also carries the task's output manifest digest
(inside the same JSON, no new column). Artifact pins (`job:<id>`,
`candidate:<lease>`) live in the hub store's own SQLite index
(`<state-dir>/artifacts/index.db`, `synchronous=FULL`); since the two
databases cannot share a transaction, outputs are published after the
result commits and reconciled at start (ADR 0002).

What is **not** persisted: worker registrations and their counters,
in-flight assignments (persisted as pending), individual leases, and
anything about connections. Finished jobs are deleted after
`--finished-ttl-hours` (default 168) or beyond `--max-finished-jobs`
(default 1,000), on disk as well as in memory.

## Platform notes

On timeout, cancel or disconnect the worker kills the whole process tree a
task started: its process group on Unix, a Job Object on Windows, where
tasks run under `cmd /C`. See [platforms.md](platforms.md) for the limits.
CI runs the full test suite on Linux and macOS. On Windows it runs the unit
tests and `tests/windows.rs`, which covers the main paths end to end.

## Alternatives considered

**Raft / replicated coordinator.** A replicated coordinator would survive
the loss of the coordinator machine. It would also need three machines to
tolerate one failure, a consensus library, and membership management, all
for a tool whose typical cluster is "my laptop, my desktop and a Mac mini".
We chose one coordinator with durable local state: if it crashes, restart
it (workers reconnect on their own and unfinished work resumes); if its disk
dies, the jobs are lost. Trade-off: availability of the control plane is
that of one machine.

**gRPC / protobuf vs JSON frames.** gRPC brings schema-checked messages,
code generation and streaming, at the cost of a protoc toolchain or large
dependency tree and an opaque wire format. ComputeMesh messages are small
and infrequent relative to task run times, so encoding cost is negligible
(the end-to-end bench is dominated by fork/exec). JSON frames keep the
protocol debuggable, and serde defaults give us additive evolution. A
binary encoding would only matter for very many very short tasks.

**Postgres vs SQLite.** Postgres would allow several coordinator processes
to share state, but needs a server to install, configure and back up, which
contradicts "single binary, no dependencies". SQLite is embedded, a single
file, transactional, and fast enough: the sparse layout keeps a
million-task job to one row at submit time.

**mTLS vs tokens.** Client certificates per worker would give per-machine
identity and revocation, but would require a CA or certificate distribution
step for each machine. We use a pinned server certificate (the client
verifies the coordinator, SSH-style) plus bearer tokens inside TLS (the
coordinator verifies the client). Trade-off: revocation is all-or-nothing
per role (`--rotate-credentials`), and a token can be copied. Per-worker
credentials are a possible 1.x addition.

**Peer-to-peer artifact transfer.** Workers could fetch inputs from each
other (BitTorrent-style) and take the coordinator's link out of the data
path. That needs workers to accept connections, authorize each other, and
trust each other's caches; for a handful of machines on one LAN the hub
topology is simpler and its bottleneck is acceptable. Not planned for 1.x.

**ring vs aws-lc-rs.** rustls' default *aws-lc-rs* provider supports
post-quantum hybrid key exchange but needs cmake and a C toolchain to
build. We use *ring*, which builds everywhere with just cargo, and accept
classical (X25519) key exchange. See [security-model.md](security-model.md).
