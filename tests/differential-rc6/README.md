# Differential harness for ComputeMesh 1.3.0-rc.6 (Chronos)

This harness runs Chronos scenarios against a **checksummed release candidate
binary** of ComputeMesh 1.3.0-rc.6. rc.6 is rc.5 plus the CM13-05 fix
(PR #20: a worker lost before a replica's start was sent counts no restart).
The frozen candidate is `candidate/1.3.0-rc.6` =
`f5f01e22b87cca1e3b07bdcba2b449b331be98ba`: `42901c7` plus one test-only
commit (PR #23, a race in a worker workspace unit test; no production code
changed). Its package (tarballs, `.buildinfo`, `SHA256SUMS`, matching
`evidence/release-candidates/1.3.0-rc.6/`) is what `run.sh` takes, and the
buildinfo's `commit` becomes `system.revision`. For each run it writes what it saw as a
`chronos-observation/1` file. Chronos predicts the intended contract on its own
(`chronos predict`), and `chronos compare` gives the verdicts. The harness only
records what happened.

It is a port of the rc.5 harness (`tests/differential-rc5/`, draft PR #21,
kept unchanged next to this one). It drives the `cmesh` binary from outside and
links no ComputeMesh code. It uses only bash and the Python 3 standard library.

## What changed from rc.5

- **Every rc.5 scenario is kept, unchanged** in what it does and reads,
  `service-worker-kill-while-committing` included.
- **The pin:** the harness name is `computemesh tests/differential-rc6`, and
  `scenario.sha256` is taken from the Chronos rc.6 files
  (`~/intelligenceos/chronos/rust/differential/rc6/` by default,
  `--chronos-scenarios` to override; Chronos `a346710`, ADR-0056). If a file
  is missing it reads `pending`, and `harness.py stamp` fills it in afterwards.
- **Smoke mode** (`smoke.sh`, `harness.py run --local-src`): runs against a
  local cargo build to check the harness, without a candidate. It refuses to
  write anywhere but a folder named `_smoke`, writes `NOT-A-CANDIDATE.md`
  there, names each observation `…-smoke-local-build-not-candidate`, and
  records `volatile.binary.candidate = false` and `volatile.smoke`.
  `run.sh` refuses a `_smoke` output. Smoke observations are not evidence
  about rc.6.

## What rc.6 is expected to change

rc.5 failed `s3b-restart-bound` in `service-worker-kill-while-committing` 3/3
(CM13-05): the worker was killed while the replica's start record waited on
the lock, so no `Assign` was ever sent to it, yet `restarts` read 1 for 1
start. With the fix, that scenario should give **1 replica start,
`service_restarts` 0, `unstarted_dispatches` 0, and `s3b-restart-bound`
pass**. The harness does not encode this; it records what it sees, and Chronos
judges. Every other scenario is expected to read as it did on rc.5.

## What it reads

The harness reads only these sources. Nothing in `src/` is changed or
instrumented.

| Source | Used for |
|---|---|
| `computemesh.cli/v1` JSON from `cmesh status`, `job`, `wait`, `service list` (`--json`) | job and task statuses, outcome letters, service `restarts`, `ready`, `endpoints` |
| the exit code of `cmesh wait --json` | batch runs: property `exit-code` (pass if it is the code json-output.md gives the final state: 0 for `succeeded`, 2 for `failed` or `cancelled`; not_observable if wait did not finish) and measurement `wait_exit_code`; also under `volatile.wait` |
| a copy of the coordinator's state directory (its SQLite `state.db`) | each task's stored `attempts`, `losses`, and last result (`attempt`, `lease`) |
| the process table: `ps` on macOS, `/proc` on Linux | which task or replica processes are alive, sampled every 100 ms |
| marker files that the task and replica commands write | the pid, worker pid and `CMESH_ATTEMPT` of each task process; one line per replica start |
| `cmesh fetch` | the outputs a client would download (h2) |

The state copies leave out `coordinator-key.pem`, `credentials.json` and the
artifact store. Tokens are redacted in the kept logs.

## Running

```sh
tests/differential-rc6/run.sh ~/intelligenceos/candidates/1.3.0-rc.6-f5f01e2 \
    ~/intelligenceos/differential-observations/1.3.0-rc.6 [SCENARIO[:RUNS] ...]
```

`run.sh` takes these steps in order:

1. It picks the tarball for this host.
2. It checks the tarball against `SHA256SUMS` and unpacks it.
3. Before **every** run, `harness.py` checks the tarball against
   `SHA256SUMS` again, and the unpacked binary's SHA-256 against the
   buildinfo's `binary_sha256`.
4. The buildinfo's `commit` becomes `system.revision`.

If any check fails, nothing runs.

**Smoke runs** (no candidate) use a clean local checkout built with
`cargo build --release --bin cmesh`:

```sh
tests/differential-rc6/smoke.sh SRC_CHECKOUT \
    ~/intelligenceos/differential-observations/1.3.0-rc.6/_smoke [SCENARIO[:RUNS] ...]
```

With no scenarios it runs `service-worker-kill-while-committing`,
`service-worker-kill-before-start` and `worker-kill` once each. Set
`CMESH_BIN` if the binary is not under `SRC_CHECKOUT/target/release/`. With no scenarios named, `run.sh` runs the
whole campaign: 3 runs of each service scenario (5 of
`service-coordinator-kill-before-start`) and of `publish-restart`, then 1 or
2 runs of each other batch scenario. It stops early if less than 256 MiB of
disk is free (a whole campaign writes about 20 MB). On exit it kills every process whose command line
names the output folder.

Every number in an observation is an integer, `volatile` included, because
Chronos reads integers only: wall-clock times are integer milliseconds
(`*_ms`). `harness.py migrate --out DIR` brings kept files up to the current format
from their own contents (seconds as floats become integer milliseconds; batch
runs gain `exit-code` and `wait_exit_code` from `volatile.wait`). Before a file
is rewritten it is kept as the first free `observation.vN.json`.

`harness.py migrate` also adds `s3b-restart-bound` to service observations
written before the harness reported it, from their own measurements.

`harness.py stamp --out DIR` writes `scenario.sha256` into each observation.
Use it when the observations were written before the Chronos `rc6` scenario
files existed; until then that field reads `pending`, which Chronos refuses.

## Bundles

Every run keeps its bundle, whatever its status, in
`OUT/<scenario>/run-N/`. A bundle holds these files:

- `observation.json` (`chronos-observation/1`, one run);
- `status`, holding `success`, `inconclusive` or `failed`, with the reasons;
- `events.log`, the harness's timeline;
- `commands.log`, one JSON line per `cmesh` call: argv, exit code and output;
- `coordinator.log` and `worker-*.log`;
- `state-final/`, plus `state-after-kill/` or `state-before-kill/` where a
  fault needs them;
- `markers/` and `fetched/`.

A run's status means one of these things:

- **success:** the scenario ran as specified. The properties are whatever was
  observed, pass or fail.
- **inconclusive:** a fault missed its window, so the run did not exercise
  what the scenario is about. For example, the worker ran no task when it was
  killed, a fault was more than 1 s late, or the CM13-04 kill came after the
  commit. The observation is still written, and `volatile.run_status` and
  `inconclusive_because` say so. Do not drop it.
- **failed:** the harness itself failed. The traceback is in `events.log`.

`summarize.py OUT` writes `SUMMARY.md` and `SUMMARY.json` over every bundle.

## Scenarios

The names match the Chronos rc.6 files under `rust/differential/rc6/`
(ADR-0056, Chronos commit `a346710` on `proposed/computemesh-1.3.0-rc.5-differential`
when this was written); they are the rc.5 names, one file each. If the pin
moves before the campaign, rerun `harness.py stamp`.

### Batch

The batch scenarios are the same translations as the 1.2.1 harness, with the
same mapping of 1 tick to 250 ms. Workers join one at a time, in order. Task
*i* runs `lo + (7i mod span)` ticks.

| Scenario | Workers × slots, tasks, ticks | Real faults (tick) |
|---|---|---|
| `cancel-running` | 2×2, 6, 80–120 | `cmesh cancel` (60) |
| `worker-kill` | 3×2, 12, 20–60 | SIGKILL worker n3 (30), restart it (50) |
| `stale-partition` | 3×2, 4, 100–140 | TCP relay in front of n2 stops forwarding without closing (20), forwards again (200) |
| `worker-stop` | 3×2, 6, 80–120 | SIGSTOP n3 (30), SIGCONT (130) |
| `publish-restart` | 3×2, 6, 20–60, `--durable-fsync` | SIGKILL coordinator (45), restart on its state dir and port (65) |
| `worker-loss-bound` | 1×1, 1, 400 | SIGKILL n2 at 40, 120, 200, 280, 360; restart 5 ticks later each time |
| `cancel-then-worker-kill` | 2×2, 6, 80–120 | `cmesh cancel` (60), SIGKILL n3 (61), restart n3 (80) |

These are the batch properties:

| Property | How it is decided here |
|---|---|
| `i3-fenced-results` | A **proxy**. Each finished task's stored result carries the highest `CMESH_ATTEMPT` any of its processes ran under. After a coordinator restart, two assignments with one number cannot be told apart. |
| `i4-unique-leases` | **Partial.** Only the leases of the stored results are visible. They must be distinct. |
| `i6-bounded-counters` | The stored `attempts` ≤ 3 (the job's `--attempts`) and `losses` ≤ 5. 1.2.1 could not see losses. |
| `i7-no-requeue-after-cancel` | No task marker file is created after `cmesh cancel` returns. |
| `h2-published-matches-record` | Each succeeded task's fetched `out.txt` is `"<index> <stored attempt>"`. |
| `h3-acknowledged-survives-restart` | After the restart, the job is still there and whole, and the epoch rose. If the job was durable before the kill, its task statuses are kept. |
| `h4-no-orphans` | No task process of a killed worker is alive 500 ms after the kill. |
| `exit-code` | `cmesh wait --json` exits 0 for a `succeeded` job and 2 for a `failed` or `cancelled` one (json-output.md). |

The measurements are `runs_started`, `tasks_run`, `reruns`,
`overlapping_tasks`, `orphaned_runs` and `restarts`, as in 1.2.1, plus
`wait_exit_code` (Chronos F4) when `cmesh wait --json` finished.

### Services

These follow the Chronos rc.5/rc.6 service files (ADR-0054 F2/F3, ADR-0055). Each
replica writes `PID PPID` to `markers/starts`, then runs
`exec python3 -m http.server {port}`, with `--port --health tcp`.

**Timed scenarios.** A tick is 250 ms, counted from the moment every worker
is connected, and the service is submitted at tick 5.

| Scenario | Workers × slots, replicas | Real faults |
|---|---|---|
| `service-replica-exit` | 2×2, 2 | `kill -9` of slot 0's replica process at ticks 60 and 120. The process is found by its port. |
| `service-worker-kill` | 2×1, 1 | SIGKILL of n2, the worker running the replica, at tick 60. It is not restarted. |
| `service-coordinator-kill-after-commit` | 1×2, 1 | The CM13-04 control: SIGKILL of the coordinator (`--durable-fsync`) at tick 80, after a copy of `state.db` shows the replica's row `running`. A restart at tick 90. |

**Held-commit scenarios.** These use the technique of
`scripts/repro-cm13-04.sh`. The service is submitted with no worker
connected, so it stays pending. A separate process then takes SQLite's
write lock on `state.db`, and worker n2 joins. The replica is dispatched to
n2 in the coordinator's memory, but its `running` row waits on the lock,
and so does its `Assign` (CM13-04's fix). Each scenario then places one
fault relative to the commit and the `Assign`. The lock is released well
within ComputeMesh's 5 s busy timeout, so the commit does not fail, except in
`service-commit-fails`, which holds it past that on purpose. These
runs follow events, not ticks.

| Scenario | Workers × slots | The fault |
|---|---|---|
| `service-coordinator-kill-before-commit` | 1×2 | CM13-04. After 2 s under the lock, SIGKILL of the coordinator (`--durable-fsync`). Then the lock is released, and the coordinator starts again on its state directory and port. |
| `service-coordinator-kill-before-start` | 1×2, n2 through a TCP relay | The window the fix leaves open: the coordinator is killed after the start record commits and before the worker starts the replica. The relay stops forwarding and the lock is released. Once the row reads `running` and the coordinator has logged the `Assign`, the coordinator is SIGKILLed. The relay drops the bytes it held, that `Assign` included, and closes n2's connection, so that dispatch never starts. Then the coordinator starts again. |
| `service-worker-kill-before-start` | 2×1, n2 through a TCP relay | The same window for a lost worker. n3 joins after the dispatch to n2. Once the row commits and the `Assign` to n2 is logged, n2 is SIGKILLed; the relay held that `Assign`, so n2 never read it. n2 is not restarted. |
| `service-commit-fails` | 2×2, 2 replicas | The failed commit (rc.5, kept in rc.6): the lock is held for 12 s after the dispatch. The persister waits 5 s on the group commit, then retries the batch alone for another 5 s, so only after both does the start records' commit fail. Its 1 s retries fail too while the lock is held. (rc.5's first three runs held it for 8 s: the batch retry absorbed the failure, and they were inconclusive.) Then the lock is released. Once both replicas are ready, `kill -9` of slot 0's replica, then of slot 1's. Inconclusive if the coordinator logged no failed commit. |
| `service-worker-kill-while-committing` | 2×1 | n3 joins after the dispatch to n2. n2 is SIGKILLed while the row still waits on the lock, and then the lock is released. n2 is not restarted. CM13-05 on rc.5; expected on rc.6: 1 start, `restarts` 0, `s3b` holds. |

A held-commit run is inconclusive in any of these cases:

- the replica was not dispatched while the lock was held;
- the row was already committed before a before-commit or while-committing
  fault;
- in a before-start scenario, the row did not commit, or the `Assign` was
  not logged before the fault, or the replica had already started, or the
  relay held no bytes.

A service run ends at quiescence, the point where the model judges the
restarts contract: the coordinator is up, every replica is ready, and no new
start has come for 3 s.

The run reports only names that the rc.5/rc.6 model knows, because
`chronos compare` refuses any other.

| Name | Meaning here |
|---|---|
| `s3b-restart-bound` | `pass` when `replica_starts − replicas ≤ service_restarts ≤ replica_starts − replicas + unstarted_dispatches`, judged once at quiescence over the service, else `fail`; `not_observable` if a number is missing. |
| `h4-no-orphans` | Only when a worker was killed: no replica process of that worker is alive afterwards. |
| `h3-acknowledged-survives-restart` | Only after a coordinator restart: the service is still listed, and the epoch rose. |
| `replica_starts` | The lines in `markers/starts`: the replica processes themselves, never the coordinator's counters. |
| `service_restarts` | `restarts` from `cmesh service list --json`. |
| `unstarted_dispatches` | `Assign`s the coordinator logged for the service that no worker logged starting (the trace's `AssignSent` without `TaskStarted`). |
| `restarts` | Coordinator restarts. |
| `orphaned_runs` | Live replica processes that are not the replica the coordinator now lists. They are matched by port. |

Under `volatile`, each service run also keeps the following:

- `dispatches`: each `Assign` the coordinator logged for the service, with
  its lease, worker, wall time, and whether, where and when a worker
  started it. Lease numbers carry the coordinator's epoch, so they differ
  across restarts.
- `commit_to_spawn`: each coordinator crash and worker loss, its wall time,
  the stored rows just before it, the dispatches sent but not yet started
  at that moment, and `in_window`, which is true if it fell between a
  dispatch's commit and its spawn. These are the events the owner's `k`
  counts.
- `faults`, each with `wall_ms`, so that they line up with the log times;
  `t0_wall_ms` for held-commit runs;
- the stored rows before and after a kill, and at the end;
- the endpoints, and each orphan's port and whether it still serves;
- `reading`: `starts`, `restarts`, `lower_bound` (starts − replicas), the
  crashes and losses in the window, and the committed dispatches never
  started.

## Platforms

The harness supports macOS (`ps`) and Linux (`/proc`). The campaign
for rc.5 ran on macOS arm64; rc.6's will too, with
`cmesh-v1.3.0-rc.6-aarch64-apple-darwin`. The Linux runs (x86_64 or aarch64
`linux-gnu` tarballs) are **pending**: no Linux host is available. Linux is
the platform the 1.2.1 observations (EXP-0048..0051) came from.

## What an observation is and is not

An observation is an **implementation test of ComputeMesh on one host**. It is
not a production observation, and its counts are not performance figures. Wall
times appear only under `volatile`, and Chronos does not compare them.
