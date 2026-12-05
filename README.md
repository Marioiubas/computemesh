# ComputeMesh

**Turn the computers you already own into one compute cluster for batch
jobs.**

Run a single binary on your laptop, your desktop tower and that Mac mini in
the corner. Submit a batch of work once; ComputeMesh spreads it across every
machine according to its hardware, survives machines (and itself) crashing,
and tells you what failed and why.

```bash
cmesh submit -r 1:300 --wait -- blender -b scene.blend -o //out/ -f {i}
```

Good fits: Blender/ffmpeg frame rendering, Monte Carlo simulations,
parameter sweeps and backtests, hyper-parameter search, batch inference,
large test matrices: workloads made of many **independent** tasks.

- **Single binary, no services.** No Kubernetes, Docker, Redis or database
  server. State is one SQLite file on the coordinator.
- **Encrypted and authenticated.** TLS 1.3 with the coordinator's
  certificate pinned by fingerprint, and separate tokens for workers and for
  admins.
- **Hardware-aware placement.** Tasks can ask for N CPU slots, a memory
  *reservation*, a minimum machine size, or tags such as `gpu`. Each task
  goes to the least-loaded machine that qualifies.
- **Fault tolerant.** Crashed, frozen or partitioned workers are detected
  and their tasks requeued. Every assignment carries a lease, so a late
  result from a run that no longer owns the task is ignored.
- **Durable.** Jobs survive a coordinator restart; workers reconnect on
  their own and unfinished work resumes.
- **Retries and cancellation.** Failed tasks retry up to `--attempts` times;
  `cmesh cancel` also kills tasks that are already running.
- **Scales to big jobs.** Up to 1,000,000 tasks per job; scheduling cost
  does not grow with queue length (the scheduler alone handles about 3.6
  million task completions per second on an Apple M4; end to end over TLS
  with real processes, about 1,800 tiny tasks per second on one machine. See
  [benchmarks](docs/benchmarks.md)).

Execution is **at-least-once**: a task can run twice, so make tasks
idempotent (write `frame_{i}.png`, don't append to a shared file). See
[failure semantics](docs/failure-semantics.md).

## Quick start

```bash
cargo install --path .          # or: cargo build --release (Rust 1.88+)
```

**1. Start a coordinator** on any one machine:

```console
$ cmesh coordinator
ComputeMesh coordinator listening on 0.0.0.0:7878 (TLS, epoch 1, state in /home/me/.computemesh)

  fingerprint:  sha256:d3a661fa9739a509af5527529d0be131723f6f286a8c5367075c2f60bfb98f7a
  worker token: w_<worker-token>
  admin token:  a_<admin-token>

Join a machine:
  cmesh worker -c <this-host>:7878 -f sha256:d3a661fa… -t w_<worker-token>

Use the mesh:
  export CMESH_COORDINATOR=<this-host>:7878 CMESH_FINGERPRINT=sha256:d3a661fa… CMESH_ADMIN_TOKEN=a_<admin-token>
  cmesh submit -r 1:100 --wait -- echo {i}
```

The identity, tokens and job database live in `--state-dir` (default
`~/.computemesh`), so the fingerprint and tokens stay the same across
restarts.

**2. Join every machine** (including the coordinator's, if it should work
too). The worker token lets a machine join; it cannot submit jobs.

```bash
export CMESH_COORDINATOR=192.168.1.10:7878
export CMESH_FINGERPRINT=sha256:d3a661fa9739a509af5527529d0be131723f6f286a8c5367075c2f60bfb98f7a
export CMESH_WORKER_TOKEN=w_<worker-token>

cmesh worker                                    # all cores, all memory
cmesh worker --slots 6 --memory 32000 --tag gpu # 6 slots, offer 32 GB, tagged
```

or, without environment variables:
`cmesh worker -c 192.168.1.10:7878 -f sha256:d3a6… -t w_<worker-token>`.

**3. Submit work** with the admin token. `{i}` is replaced by the task index
and `{job}` by the job id:

```bash
export CMESH_COORDINATOR=192.168.1.10:7878 CMESH_FINGERPRINT=sha256:d3a6… CMESH_ADMIN_TOKEN=a_<admin-token>

cmesh submit -r 1:300 --wait -- blender -b scene.blend -o //out/ -f {i}
cmesh submit -r 0:999 --cpus 2 --timeout 600 -- python sim.py --seed {i}
cmesh submit -r 1:8 --require gpu --mem 12000 -- python train.py --fold {i}
```

`--mem 12000` **reserves** 12 GB per running task, so a 32 GB machine runs
at most two of them at once. `--min-mem 64000` instead only *filters*
machines by total memory and reserves nothing. Neither is enforced by the
OS. `$CMESH_ATTEMPT`, `$CMESH_TASK_INDEX`, `$CMESH_JOB` and `$CMESH_CPUS`
are set for every task; every other `CMESH_*` variable (including the
tokens) is removed from task environments, and `--env` cannot set one.

If a job cannot be placed, `cmesh status` says why, e.g. `waiting: no
workers connected` or `waiting: requires tag gpu: no connected worker has
it`. `cmesh submit` sends an idempotency key and retries once on a dropped
connection without creating a duplicate; pass `--request-id <ID>` to make
your own retries safe too.

**4. Watch it.**

```text
$ cmesh status
WORKERS  2   slots 0/10 busy   memory 24.0 GiB
  ID   NAME                 PLATFORM         SLOTS       MEM   DONE   FAIL  TAGS
  1    tower                macos/aarch64      0/6      0/8G     16      6  gpu
  2    laptop               macos/aarch64      0/4     0/16G      8      0

JOBS  3
  ID   NAME                     PROGRESS                 DONE  RUNNING   FAIL   ELAPSED
  1    echo frame {i} of job {… [####################]  20/20        0      0     455ms
  2    echo gpu task {i}        [####################]    4/4        0      0       9ms
  3    echo attempt $CMESH_ATT… [####################]    0/3        0      3      14ms

$ cmesh job 3 --failed --output     # failures with their stderr tail
$ cmesh wait 3                      # exit code 2 if any task failed
$ cmesh cancel 3                    # drop pending tasks, kill running ones
```

The output above is from a real run with two workers on one machine (the
coordinator banner has its address and state path changed, and long values
shortened with `…`). The examples in [`examples/`](examples/) go further: a
[Monte Carlo estimate of pi](examples/monte-carlo-pi/) and a
[parameter sweep](examples/parameter-sweep/).

### Command reference

| Command | Purpose | Key options |
|---|---|---|
| `cmesh coordinator` | Run the coordinator (one per mesh) | `-l/--listen` (default `0.0.0.0:7878`), `--state-dir`, `--heartbeat-timeout` (15 s), `--rotate-credentials`, `--max-finished-jobs` (1000), `--finished-ttl-hours` (168), `--durable-fsync` |
| `cmesh worker` | Join as a worker | `-c`, `-f`, `-t` (worker token), `-s/--slots`, `--memory` (MiB offered), `--tag`, `-n/--name` |
| `cmesh submit` | Submit one task per index | `-r/--range a:b`, `--step`, `-n/--name`, `--cpus`, `--mem`, `--min-mem`, `--require`, `--attempts` (3), `--timeout`, `--cwd`, `-e/--env K=V`, `-w/--wait`, `--request-id` |
| `cmesh status` | Workers and jobs, and why stuck jobs wait | |
| `cmesh job <id>` | One job's tasks | `--failed`, `-o/--output`, `--limit` |
| `cmesh wait <id>` | Block until a job finishes and its outcome is committed | |
| `cmesh cancel <id>` | Cancel a job | |

Client commands take `-c/--coordinator` (`CMESH_COORDINATOR`, default
`127.0.0.1:7878`), `-f/--fingerprint` (`CMESH_FINGERPRINT`) and
`-t/--token` (`CMESH_ADMIN_TOKEN`). The worker takes the same `-c` and `-f`
and `-t` from `CMESH_WORKER_TOKEN`. `CMESH_STATE_DIR` sets the
coordinator's state directory and `CMESH_LOG=debug` turns on verbose logs.
`cmesh <command> --help` shows everything.

## How it works

```text
            ┌────────────────── coordinator ──────────────────┐
 cmesh  ─TLS▶ │ scheduler (pure state machine) ── SQLite (WAL) │ ─TLS─ Assign ──▶ worker: laptop (4 slots)
 submit       │   per-job queues, leases,                       │ ─TLS─ Assign ──▶ worker: tower  (6 slots, gpu)
              │   reservations, retries                         │ ◀──── TaskDone ─ worker: mac-mini
              └─────────────────────────────────────────────────┘ ◀──── Heartbeat
```

The scheduler is a synchronous state machine with no I/O, so every rule is
unit- and property-tested in isolation; the coordinator wraps it with TLS
connections and a storage thread that group-commits state changes to
SQLite. Workers run each task with `sh -c` in its own process group
(`cmd /C` in its own Job Object on Windows), keep the last 8 KiB of
stdout/stderr, and kill the whole process tree on timeout, cancel or
disconnect.

Read more:

- [Architecture](docs/architecture.md): components, threading, complexity,
  persistence, alternatives considered.
- [Protocol](docs/protocol.md): framing, every message, versioning and the
  1.x compatibility promise.
- [Failure semantics](docs/failure-semantics.md): exactly what happens on
  every kind of failure.
- [Security model](docs/security-model.md): trust model, TLS pinning,
  tokens, rotation, non-goals.
- [Benchmarks](docs/benchmarks.md): measured numbers and how to reproduce
  them.
- [Audit of the v0.1 review](docs/AUDIT.md): what 1.0 fixed and why.

## Failure semantics at a glance

| Event | What happens |
|---|---|
| Task exits non-zero | Retried (back of the queue) until `--attempts` failures, then `Failed` |
| Task exceeds `--timeout` | Process tree killed; counts as a failed attempt |
| Worker crashes / disconnects | Its tasks are requeued at the front; no attempt used; after 5 such losses a task fails |
| Worker freezes (no heartbeat for `--heartbeat-timeout`) | Evicted and treated like a disconnect |
| Network partition | Coordinator evicts after 15 s, worker kills its tasks after 20 s; a task can briefly run twice |
| Stale result (evicted worker, old attempt, before a restart) | Ignored: its lease no longer matches |
| `cmesh cancel` | Pending tasks dropped, running tasks killed; nothing is retried |
| Coordinator crash / restart | Acknowledged jobs survive; running tasks rerun; workers reconnect by themselves. A result accepted shortly before the crash may not be committed yet: its task reruns. `cmesh wait` returns only once the outcome is committed (`durable`) |
| Submit interrupted by a crash or network error | `cmesh submit` retries once with the same idempotency key: no duplicate job |
| Disk error on the coordinator | `submit` fails with "job not saved, nothing was run"; already-running work continues from memory |

Details and the reasoning: [docs/failure-semantics.md](docs/failure-semantics.md).

## Security

Anyone with the **admin token** can run any command on every worker, as the
user the worker runs as: treat it like an SSH key. The **worker token** only
lets a machine join (it then sees the commands it is given). All traffic is
TLS 1.3 and clients refuse a coordinator whose certificate doesn't match the
pinned fingerprint. There is no sandboxing and no multi-tenant isolation;
run workers under an account whose rights you are happy to hand to every
admin. Revoke leaked tokens with `cmesh coordinator --rotate-credentials`.
Full details, including the lack of post-quantum key exchange:
[docs/security-model.md](docs/security-model.md). To report a vulnerability,
see [SECURITY.md](SECURITY.md).

## Platforms

Linux, macOS and Windows are tested in CI (unit and end-to-end tests).
On Windows tasks run under `cmd /C`, each in its own Job Object, so on
timeout, cancel or disconnect every process the task started is killed,
not just the shell (since 1.0.1; 1.0.0 killed only the shell). The
Windows end-to-end suite (`tests/windows.rs`) covers process-tree cleanup;
the broader scheduling and failure tests in `tests/mesh.rs` run on Unix
only.

## Non-goals

ComputeMesh distributes **independent tasks**. It does not pool RAM or VRAM
across machines into one big computer, does not make a single-threaded
program faster, and does not move files: inputs and outputs live on shared
storage (NFS, SMB, a synced folder) or are fetched by the task itself (file
staging is on the [roadmap](ROADMAP.md)).

## Development

```bash
cargo test                          # 82 unit + 20 end-to-end tests + 1 doctest
cargo clippy --all-targets -- -D warnings
cargo bench                         # see docs/benchmarks.md
CMESH_LOG=debug cmesh coordinator   # verbose scheduling logs
```

The end-to-end tests in `tests/mesh.rs` start real coordinators and workers
over TLS and cover a worker crashing mid-job, a frozen worker evicted by
heartbeat timeout, flaky-task retries, tag routing, killing a whole process
tree on timeout, memory reservations, wrong tokens, a wrong fingerprint,
cancelling running processes, a rogue worker sending oversized output,
idle sockets trying to lock clients out, and a coordinator restart that keeps
its identity, credentials and unfinished work. See
[CONTRIBUTING.md](CONTRIBUTING.md), [CHANGELOG.md](CHANGELOG.md) and
[ROADMAP.md](ROADMAP.md).

## License

Dual-licensed under MIT or Apache-2.0, at your option.
