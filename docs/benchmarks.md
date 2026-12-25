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

## Dispatch latency (`benches/dispatch.rs`)

How long a task that could run waits until a worker has it: the time from
the later of "the task is ready" and "a slot for it is free" until the
worker has received the assignment, over TLS on localhost.

* **Ready**: the saved job is in the coordinator's queue. Saving it comes
  before that and is shown separately.
* **Slot free**: just before the worker sends the result of the task that
  held the slot.
* **Not included**: starting the task's process. The workers are stand-ins
  that speak the worker protocol but run nothing.

Two GitHub-hosted Linux machines (`ubuntu-latest`, 4 cores, load average 1.6
and 2.0 at the start), 2026-12-25, rustc 1.101.0, the code of commit
`0083c52` plus this benchmark. Five runs on each, at least 5,000 samples per
scenario and machine. Milliseconds, Intel Xeon 6975P-C / AMD EPYC 9V74:

| Scenario | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|
| New 1-task job, 8 free slots | 0.05 / 0.06 | 0.21 / 0.08 | 0.31 / 0.09 | 0.52 / 0.99 |
| Job released by the one before it (`after`) | 0.08 / 0.10 | 0.30 / 0.13 | 0.42 / 0.15 | 0.70 / 0.89 |
| Slot freed, 1 worker × 8 slots, 10,000 tasks queued | 0.09 / 0.09 | 0.32 / 0.13 | 0.42 / 0.15 | 0.62 / 0.37 |
| Slot freed, 32 workers × 8 slots, 100,000 tasks queued, about 250 results/s | 0.08 / 0.10 | 0.28 / 0.16 | 0.38 / 0.22 | 0.66 / 0.71 |
| The same with about 2,500 results/s | 0.08 / 0.12 | 0.14 / 0.23 | 0.19 / 0.33 | 1.08 / 2.62 |
| *Control*: 1-byte TCP round trip, no ComputeMesh code (range over the scenarios) | 0.04-0.06 / 0.04-0.08 | 0.12-0.32 / 0.08-0.17 | 0.15-0.43 / 0.10-0.26 | 5.49 / 3.02 |
| *With saving*: submit sent until the worker has the task | 0.17 / 0.17 | 0.54 / 0.21 | 0.75 / 0.40 | 3.10 / 206.79 |

Reading it:

* **Target: p99 below 1 ms in every scenario on a quiet Linux machine.** The
  highest p99 of a single run was 0.46 ms. CI does not check it: shared
  machines are not quiet enough. When the control has a long tail, the
  machine is to blame, so measure again elsewhere.
* Neither the length of the queue nor the number of workers matters much.
* Saving a job can take far longer now and then: one submit of 5,000 took
  207 ms on the second machine. The cause has not been investigated.
* **On a busy machine the tail is much longer.** An Apple M4 (10 cores) that
  also ran eight fuzzers had p50 0.09 to 0.18 ms and p99 0.2 to 1.4 ms at a
  load average of 11. When the load average went from 41 to 412 during the
  runs, p50 was still 0.10 to 0.22 ms, but p99 5 to 53 ms (control: 9 to 17
  ms). Two GitHub-hosted macOS machines (3 virtual cores, load average 20)
  had p50 0.12 to 0.38 ms and p99 0.5 to 14 ms.
* The tool was checked by holding back all traffic for at least 5 ms in each
  direction (`CMESH_BENCH_DELAY_MS=5`). On both Linux machines p50 grew by
  what the control showed was added, to within 0.2 ms.

## Reproduce

```bash
cargo bench --bench scheduler                    # all sections, 5 runs each
cargo bench --bench scheduler -- throughput      # or: completion, memory
cargo bench --bench e2e
cargo bench --bench dispatch                     # about 2.5 minutes
cargo bench --bench dispatch -- idle queue       # only some scenarios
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

## v1.1: artifact pipeline (`benches/artifacts.rs`)

The 1.1 portable-workload path: the content-addressed store, the hub on the
coordinator, data connections over TLS, worker staging and output
collection. **Everything runs on localhost in one process** (client,
coordinator and workers share the CPUs and the SSD), so these numbers
measure protocol and storage overhead, **not network speed**, and they do
not show any multi-machine speed-up. Over a real network the link (about
110 MB/s for gigabit Ethernet) will usually be the limit, not these paths.

Each figure is the **median of 3 runs** with the min..max range, from one
`cargo bench --bench artifacts` invocation. Test data is pseudo-random,
generated on the fly in `$TMPDIR` and deleted afterwards. Stores use the
production defaults (`durable`: fsync before publishing). The full
report on what was and was not verified is
[V1.1_TEST_REPORT.md](V1.1_TEST_REPORT.md).

| | |
|---|---|
| CPU | Apple M4 (`sysctl -n machdep.cpu.brand_string`), 10 cores (4 performance + 6 efficiency) |
| Memory | 16 GiB |
| Disk | internal SSD (APFS), **97% full** (7-9 GiB free) during the runs |
| OS | macOS 26.5.2 (build 25F84) |
| Rust | rustc 1.96.0 (ac68faa20 2026-05-25), `cargo bench` release profile |
| Code | commit `9f2a4e6` plus `benches/artifacts.rs` |
| Date | 2026-12-05 |
| Load | other build and test jobs shared the machine: load average 3.0 at the start of the recorded run, 3.3 at the end (up to 14 earlier in the session) |

Treat differences under about 20% as noise: the shared machine and nearly
full disk make the large-file numbers vary (one exploratory 1 GiB download
run, not included below, measured 51 MB/s; the recorded range is 137..173
MB/s).

### Store (local disk, no network)

`hash` = SHA-256 over the file; `ingest` = `put_file` into an empty store
(read, hash, write, fsync, rename, index); `verify` = re-read and re-hash
the stored blob. Source files were just written, so likely in the page
cache. MB/s = 10^6 bytes/s.

| size | hash MB/s | range | ingest MB/s | range | verify MB/s | range |
|---:|---:|---:|---:|---:|---:|---:|
| 1 MiB | 576 | 425 .. 594 | 46 | 16 .. 66 | 403 | 400 .. 534 |
| 100 MiB | 563 | 562 .. 568 | 184 | 161 .. 197 | 561 | 556 .. 565 |
| 1 GiB | 455 | 431 .. 517 | 179 | 139 .. 182 | 351 | 316 .. 436 |

SHA-256 runs at about 0.55 GB/s on one core. Ingest is bounded by writing
and fsyncing; for a 1 MiB file the fsyncs dominate (about 20 ms per blob).

### Hub over TLS: upload and download, memory

Fresh coordinator per run. Upload = `transfer::upload_inputs` (what
`cmesh submit --input` does) of one file the hub lacks, hashing excluded.
Download = `transfer::download_into_store` into an empty local store (what
a worker does: receive, write, hash, fsync, publish). Peak RSS is
`getrusage` `ru_maxrss` of the whole process (client + coordinator + hub),
a high-water mark taken after all runs of each size, smallest first.

| size | upload MB/s | range | download MB/s | range | peak RSS after |
|---:|---:|---:|---:|---:|---:|
| (start) | | | | | 6.0 MiB |
| 10 MiB | 157 | 113 .. 158 | 176 | 163 .. 177 | 11.4 MiB |
| 100 MiB | 240 | 206 .. 293 | 247 | 205 .. 275 | 11.7 MiB |
| 1 GiB | 213 | 149 .. 226 | 165 | 137 .. 173 | 12.6 MiB |

Memory stays bounded while streaming: moving 3 x 1 GiB up and 3 x 1 GiB
down raised the process peak by about 1 MiB over the 10 MiB case. Both
directions hash on both ends and fsync on the receiving end, all on one
machine, which is why throughput is below the raw hash rate.

### Deduplication: bytes uploaded on resubmit

Each step hashes the inputs and uploads what the hub lacks, then submits a
job using them; fresh coordinator per run. Byte counts were identical in
all 3 runs. `client` = file bytes sent; `hub` = bytes received (including
the input manifest).

| step | client bytes sent | hub bytes received | hash ms | upload ms |
|---|---:|---:|---:|---:|
| 50 files x 2 MiB, first submit | 104,857,600 | 104,864,675 | 189 | 927 |
| same 50 files, resubmit unchanged | **0** | **0** | 193 | 2 |
| 1 of the 50 files rewritten | **2,097,152** | 2,104,227 | 187 | 34 |
| one 100 MiB file, first submit | 104,857,600 | 104,857,763 | 186 | 396 |
| same 100 MiB file, 1 byte changed | **104,857,600** | 104,857,763 | 187 | 422 |

* As designed: an unchanged resubmit sends nothing, one changed 2 MiB file
  sends 2 MiB, and **one changed byte in a 100 MiB file re-sends all
  100 MiB** (deduplication is per whole file; see
  [ARTIFACT_STORE.md](ARTIFACT_STORE.md#what-deduplication-buys-and-what-it-does-not)).
* Every resubmit still re-hashes every input (about 190 ms per 100 MiB
  here): there is no stat cache yet.
* Many small files upload more slowly than one large file of the same total
  (927 ms vs 396 ms for 100 MiB): blobs go one at a time over one
  connection, each with a request round trip and a durable publish (fsync)
  on the hub, about 11 ms per file here.

### End to end: cold vs warm worker cache

16 tasks on 2 in-process workers x 4 slots, fresh coordinator and empty
worker caches per run. Every task gets the same 20 MiB input staged into
its own workspace, reads all of it (`cksum`) and writes a distinct 1 MiB
output collected with `out/*.bin`. Job time = submit until finished and
durable, with the input already uploaded.

| measurement | median | range |
|---|---:|---:|
| upload the 20 MiB input (hub cold) | 64 ms | 63 .. 65 ms |
| job, cold worker caches | 976 ms | 945 .. 1003 ms |
| job, warm worker caches (second job, same input) | 532 ms | 491 .. 536 ms |
| `fetch_job`: 16 x 1 MiB outputs | 98 ms | 94 .. 101 ms |

Bytes the hub sent to workers: 41,943,366 for the cold job (the 20 MiB
input once per worker, plus the manifest), **0** for the warm job; the warm
submit re-uploaded 0 bytes; the fetch transferred 16,777,216 bytes. The
warm job still pays for staging a 20 MiB copy per task (an APFS clone on
macOS), collecting and uploading 16 MiB of outputs, and process start-up.

### Interrupted upload, then resume

A 100 MiB blob is uploaded with `DataConn::put`; the first attempt's source
stops after 50 MiB and the connection is dropped. A new connection asks
again and the hub answers with the offset it holds.

| resume | hub resume offset | bytes sent twice | resume time |
|---|---|---|---:|
| immediately (3 runs) | 50 MiB once, 49 MiB twice | 0, 1 MiB, 1 MiB | 167 .. 178 ms |
| after 1 s (3 runs) | 50 MiB every time | 0 | 203 .. 208 ms |

An immediate resume can race the hub still writing the last chunk of the
dropped connection; the client then re-sends at most one 1 MiB chunk, which
the store compares byte-for-byte with what it already has. Nothing was lost
or corrupted in any run, and the blob was published every time. In the
runs that re-sent a chunk the hub's `uploaded_bytes` statistic shows
101 MiB for the 100 MiB blob (it counts the bytes received, including the
retransmitted chunk).

### Reproduce

```bash
cargo bench --bench artifacts                    # all sections, 3 runs each; needs ~3 GiB free in $TMPDIR
cargo bench --bench artifacts -- dedup resume    # or: store, hub, e2e
CMESH_BENCH_RUNS=5 cargo bench --bench artifacts
```

Unix only (tasks run through `sh -c`). The memory column uses `getrusage`
and shows `n/a` elsewhere.
