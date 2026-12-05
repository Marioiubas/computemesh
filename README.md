# ComputeMesh

**Turn the computers you already own into one compute cluster.**

Run a single binary on your laptop, your desktop tower and that Mac mini in the
corner. Submit a batch of work once; ComputeMesh spreads it across every
machine according to its hardware, and if a machine dies mid-job its tasks are
rerun elsewhere.

```console
$ cmesh submit -r 1:300 --wait -- blender -b scene.blend -f {i}
submitted job 1 (300 tasks)
[##############################] 300/300 done, 0 running, 0 failed, 4m12s
job 1 "blender -b scene.blend -f {i}": 300 succeeded, 0 failed (finished in 4m12s)
```

Good fits: Blender/ffmpeg frame rendering, Monte Carlo simulations, parameter
sweeps and backtests, ML hyper-parameter search, batch inference, large test
matrices. These are workloads made of many independent tasks.

- **Single static binary, no dependencies.** There's no Kubernetes, Docker,
  Redis or database to set up.
- **Hardware-aware placement.** Tasks can ask for N CPU slots, a minimum amount
  of memory, or tags such as `gpu`. Each task goes to the least-loaded machine
  that qualifies.
- **Fault tolerant.** Dead or frozen workers are detected (disconnect or missed
  heartbeats) and their tasks are requeued. A late result from a worker that
  was evicted is ignored, so a task's recorded outcome always comes from the
  run that owns it.
- **Retries with context.** Failed tasks retry up to `--attempts` times. The
  last 8 KiB of stdout/stderr is kept for every task, and `$CMESH_ATTEMPT`
  tells the task which attempt it is on.
- **Clean kills.** Every task runs in its own process group, so a timeout or a
  lost connection kills the whole process tree, including any grandchildren
  spawned by `sh -c`.
- **Workers reconnect on their own** when the coordinator restarts.

## Quick start

```bash
cargo install --path .          # or: cargo build --release
```

**1. Start a coordinator** (on any one machine):

```console
$ cmesh coordinator
ComputeMesh coordinator listening on 0.0.0.0:7878

  token: 3f9c0e…

Join a machine:   cmesh worker -c <this-host>:7878 -t 3f9c0e…
```

**2. Join every machine** (including the coordinator's, if you want it to work too):

```bash
cmesh worker -c 192.168.1.10:7878 -t 3f9c0e…                 # uses all cores
cmesh worker -c 192.168.1.10:7878 -t 3f9c0e… --slots 6 --tag gpu
```

**3. Submit work.** `{i}` is replaced by the task index and `{job}` by the job id:

```bash
export CMESH_COORDINATOR=192.168.1.10:7878 CMESH_TOKEN=3f9c0e…

cmesh submit -r 1:300 --wait -- blender -b scene.blend -o //out/ -f {i}
cmesh submit -r 0:999 --cpus 2 --timeout 600 -- python sim.py --seed {i}
cmesh submit -r 1:8 --require gpu --min-mem 16000 -- python train.py --fold {i}
```

**4. Watch it.**

```text
$ cmesh status
WORKERS  3   slots 9/12 busy   memory 48.0 GiB
  ID   NAME                 PLATFORM         SLOTS       MEM   DONE   FAIL  TAGS
  2    laptop               macos/aarch64      4/4     16.0G     15      0
  3    mac-mini             macos/aarch64      2/2     16.0G      7      0
  4    tower                linux/x86_64       3/6     64.0G     21      0  gpu

JOBS  1
  ID   NAME                     PROGRESS                 DONE  RUNNING   FAIL   ELAPSED
  1    render frames            [###########---------]  43/80        9      0     2m03s

$ cmesh job 1 --failed --output     # inspect failures with their stderr
$ cmesh cancel 1
```

## How it works

```text
            ┌──────────── coordinator ─────────────┐
 cmesh  ──▶ │  job queue ─▶ scheduler (pure state) │ ──Assign──▶  worker: laptop   (4 slots)
 submit     │       ▲             │                │ ──Assign──▶  worker: tower    (6 slots, gpu)
            │       └── requeue ◀─┘ worker lost     │ ◀─TaskDone─  worker: mac-mini (2 slots)
            └──────────────────────────────────────┘ ◀─Heartbeat─
```

- **Protocol.** Length-prefixed JSON frames over TCP (`src/protocol.rs`). It's
  easy to debug, and frames are capped at 16 MiB.
- **Scheduler.** `src/scheduler.rs` is a pure, synchronous state machine with
  no I/O. Placement, retries, requeue-on-loss and stale-result rejection are
  all unit-tested in isolation, and placement is deterministic.
- **Coordinator.** `src/coordinator.rs` owns the scheduler behind a mutex,
  keeps one writer task per worker, and runs a reaper that evicts workers whose
  heartbeats stop.
- **Worker.** `src/worker.rs` runs each task with `sh -c` in its own process
  group, streams output into bounded tail buffers, and enforces timeouts.

### Failure semantics

| Event | What happens |
|---|---|
| Task exits non-zero | Requeued until `--attempts` is exhausted, then marked failed |
| Task exceeds `--timeout` | Process tree killed; counts as a failed attempt |
| Worker disconnects / crashes | Its tasks are requeued at the **front** of the queue; this doesn't use up an attempt |
| Worker freezes (no heartbeat for `--heartbeat-timeout`) | Evicted and treated like a disconnect |
| Evicted worker later reports a result | Ignored, because the task now belongs to someone else |
| Task keeps killing the machines running it | Marked failed after 5 losses |
| `cmesh cancel` | Pending tasks are dropped; running tasks finish but are never retried or requeued |
| Coordinator restarts | Workers reconnect automatically. **Queued jobs are lost** (state is in memory; see roadmap) |

Delivery is **at-least-once**. A task can run twice if its worker vanished
after starting it, so write tasks to be idempotent (e.g. write to
`frame_{i}.png`, not append to one shared file).

## Security

Anyone holding the token can run arbitrary shell commands on every worker.
Treat the token like an SSH key. The token is compared in constant time,
unauthenticated peers are limited to small handshake frames and a cap on
concurrent handshakes, but
traffic is **not encrypted**, so only run ComputeMesh on networks you trust
(home LAN, Tailscale/WireGuard). TLS is on the roadmap.

## Development

```bash
cargo test                          # 21 unit + 8 end-to-end tests
CMESH_LOG=debug cmesh coordinator   # verbose scheduling logs
```

The end-to-end tests in `tests/mesh.rs` start real coordinators and workers
over TCP and cover a worker crashing mid-job, a frozen worker evicted by
heartbeat timeout, flaky-task retries, tag routing, killing a whole process
tree on timeout, token rejection, and reconnecting after a coordinator
restart.

## Roadmap

- [ ] Expire finished jobs (today they stay in coordinator memory until restart)
- [ ] Abort running tasks on `cmesh cancel`
- [ ] Persist the job queue (SQLite / append-only log) so a coordinator restart loses nothing
- [ ] TLS (rustls) with pinned certificates
- [ ] LAN auto-discovery (mDNS), so workers find the coordinator without an address
- [ ] File staging: ship inputs to workers and collect outputs back
- [ ] GPU detection (NVIDIA/Apple) feeding the `gpu` tag and VRAM requirements
- [ ] Web dashboard
- [ ] Task dependencies (DAGs)

## Non-goals

ComputeMesh distributes **independent tasks**. It does not pool RAM or VRAM
across machines into one big computer, and it won't make a single-threaded
program faster.

## License

Dual-licensed under MIT or Apache-2.0, at your option.
