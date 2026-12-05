# Benchmarks

Every number on this page comes from a run of the benchmarks in `benches/`
on the machine described below. Each figure is the **median of 5 runs**, with
the min..max range of those runs. Numbers from other machines will differ;
re-run the commands at the bottom to get your own.

## Environment

| | |
|---|---|
| CPU | Apple M4 (`sysctl -n machdep.cpu.brand_string`), 10 cores (4 performance + 6 efficiency) |
| Memory | 16 GiB |
| OS | macOS 26.5.2 (build 25F84) |
| Rust | rustc 1.96.0 (ac68faa20 2026-05-25) |
| Profile | `cargo bench` = release profile (`opt-level = 3`, `lto = "thin"`), see `Cargo.toml` |
| Code | ComputeMesh 1.0 pre-release, commit `d44e034` plus the benches in this change |
| Date | 2026-12-05 |

The laptop was otherwise idle but not isolated (no CPU pinning, normal
background processes), so treat small differences as noise.

## Scheduler (`benches/scheduler.rs`)

These drive the public `computemesh::scheduler::Scheduler` API directly: no
sockets, processes or storage. They measure the pure state machine that the
coordinator runs under its lock, which bounds how fast the coordinator can
make decisions.

### Throughput

One job of N tasks on W simulated workers with 8 slots each. Every task is
scheduled, then completed in FIFO order, and `schedule()` is called after
every completion, which is what the coordinator does on each `TaskDone`.
Timing starts before `submit` and stops when the job is finished.

| tasks | workers | median tasks/s | range (tasks/s) | median wall time |
|---:|---:|---:|---:|---:|
| 10,000 | 1 | 3,886,011 | 3,737,968 .. 3,936,039 | 2.6 ms |
| 10,000 | 10 | 3,631,137 | 3,614,676 .. 3,638,955 | 2.8 ms |
| 10,000 | 100 | 1,888,322 | 1,852,295 .. 1,899,621 | 5.3 ms |
| 100,000 | 1 | 3,609,272 | 3,474,243 .. 3,675,463 | 27.7 ms |
| 100,000 | 10 | 3,557,991 | 3,473,212 .. 3,575,382 | 28.1 ms |
| 100,000 | 100 | 1,997,330 | 1,961,927 .. 2,024,338 | 50.1 ms |
| 1,000,000 | 1 | 3,624,647 | 3,539,680 .. 3,747,579 | 275.9 ms |
| 1,000,000 | 10 | 3,473,698 | 3,468,152 .. 3,532,031 | 287.9 ms |
| 1,000,000 | 100 | 1,983,250 | 1,936,353 .. 1,992,041 | 504.2 ms |

Reading it: throughput does not depend on job size (per-task cost is flat
from 10k to 1M tasks). It drops by about half at 100 workers because each
placement scans the workers to find the least-loaded one (`O(workers)` per
assignment, see [architecture.md](architecture.md#complexity)).

### Cost per completion with 1,000,000 pending tasks

The regression scenario from [AUDIT.md](AUDIT.md) finding #1: one worker
with 8 slots, about 1,000,000 tasks pending, 1,000 rounds of "complete one
task, then schedule".

| | per 1,000 completions | per completion |
|---|---:|---:|
| v0.1 (historical, from [AUDIT.md](AUDIT.md); not re-measured) | 15.3 s | ≈15 ms |
| v1.0 (this run) | **0.234 ms** (range 0.226 .. 0.245 ms) | 234 ns |

v0.1 popped and re-pushed the whole global queue on every `schedule()` call;
v1.0 keeps one queue per job and never touches tasks it cannot place. The
unit test `scheduling_cost_does_not_grow_with_queue_length` guards this.

### Memory per pending task

Resident memory (`ps -o rss=`) of a fresh process before and after
submitting one 1,000,000-task job, so pages kept by the allocator from
earlier work cannot hide the cost.

| | bytes per pending task |
|---|---:|
| measured RSS delta (5 runs, all identical) | 66.3 |
| structural size: `Task` (56 bytes) + pending-queue entry (8 bytes) | 64 |

This is the cost of a task that has not run yet. A finished task also keeps
its last result, including up to 8 KiB each of stdout and stderr tail, so a
large job of chatty tasks costs far more (see
[failure-semantics.md](failure-semantics.md#limits-worth-knowing)).

## End to end (`benches/e2e.rs`)

One coordinator (fresh temporary state directory, SQLite persistence on, the
default `synchronous=NORMAL`) and N in-process workers with 8 slots each,
all in one process, talking TLS 1.3 over localhost. Every task runs the
command `true` through `sh -c`.

**This measures coordinator + protocol + TLS + persistence + fork/exec
overhead, not useful work.** Real tasks that run for seconds or minutes make
this overhead irrelevant; it matters only if you plan to run very many very
short tasks, in which case batch several units of work into one task.

* **Throughput**: submit one 1,000-task job and time submit → job finished.
* **Latency**: submit a 1-task job and time submit → job finished; 20
  samples per run, the per-run median is what is aggregated.

"Finished" is observed by polling the job every 1 ms from the same client,
so latencies include up to about 1 ms of polling slack. A 10-task warm-up job
runs first on each fresh coordinator.

| workers | total slots | 1,000 tiny tasks: median tasks/s | range | 1-task job: median latency | range |
|---:|---:|---:|---:|---:|---:|
| 1 | 8 | 1,841 | 1,785 .. 1,862 | 4.68 ms | 2.33 .. 4.79 ms |
| 2 | 16 | 1,950 | 1,892 .. 1,973 | 2.34 ms | 2.30 .. 4.75 ms |
| 4 | 32 | 1,822 | 1,087 .. 1,874 | 4.80 ms | 4.67 .. 12.67 ms |

Reading it:

* Adding workers does not raise the rate: with `true` as the task, the
  limit is the single machine's ability to fork/exec `sh` plus the
  coordinator's per-result work, not the number of slots. On separate
  machines each worker forks on its own CPU, so this table is a floor for
  the coordinator, not a ceiling for the mesh.
* Latency is bimodal (about 2.3 ms or about 4.7 ms per run) on this machine.
  We have not investigated the cause; the range column shows both modes. One
  4-worker run was an outlier (12.67 ms, and 1,087 tasks/s); we report it
  rather than re-run until it went away.
* These numbers were taken with all workers in the same process as the
  coordinator, so they share one tokio runtime and CPU.

## Reproduce

```bash
cargo bench --bench scheduler                    # all sections, 5 runs each
cargo bench --bench scheduler -- throughput      # or: completion, memory
cargo bench --bench e2e
CMESH_BENCH_RUNS=3 cargo bench                   # fewer runs
```

Record your environment alongside the output:

```bash
sysctl -n machdep.cpu.brand_string || grep -m1 'model name' /proc/cpuinfo
sysctl -n hw.ncpu || nproc
sw_vers || uname -a
rustc --version
```

The memory section needs `ps` (macOS, Linux) and prints "skipped" elsewhere.
The end-to-end bench is Unix-only (tasks run `true` through `sh -c`).

## Re-run after the pre-release review fixes

The numbers above were measured before the last fixes (submissions committed
before they run, result size limits, handshake limits). Re-run on the same
machine for the release commit, single run each:

| Measurement | Result |
|---|---|
| 1,000 completions with ~1M pending | median 0.364 ms [0.287 .. 0.601] (v0.1: 15.3 s) |
| End-to-end, 1 worker × 8 slots, 1,000 `true` tasks | 1,611 tasks/s, 1-task latency 2.68 ms |
| End-to-end, 4 workers × 8 slots | 1,752 tasks/s, 1-task latency 2.51 ms |

Same order of magnitude as above; the small drop in end-to-end throughput is
within the run-to-run spread plus the extra commit-before-run step.
