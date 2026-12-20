# Differential harness for ComputeMesh 1.3.0-rc.4 (Chronos)

This harness runs Chronos scenarios against a **checksummed release candidate
binary** of ComputeMesh 1.3.0-rc.4 (`0ed3df1a42be0f71a21c2c16446e9127dac5c575`).
For each run it writes what it saw as a `chronos-observation/1` file. Chronos
predicts the intended contract on its own (`chronos predict`), and
`chronos compare` gives the verdicts. The harness only records what happened.

It is a port of the 1.2.1 harness (`tests/differential/`, Rust, draft PR #16)
with two changes. First, it drives the `cmesh` binary from outside and links
no ComputeMesh code, so it can run against a released binary instead of a
fresh build. Second, it adds service scenarios. It uses only bash and the
Python 3 standard library.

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
tests/differential-rc4/run.sh ~/intelligenceos/candidates/1.3.0-rc.4-0ed3df1 \
    ~/intelligenceos/differential-observations/1.3.0-rc.4 [SCENARIO[:RUNS] ...]
```

`run.sh` takes these steps in order:

1. It picks the tarball for this host.
2. It checks the tarball against `SHA256SUMS` and unpacks it.
3. `harness.py` checks that the unpacked binary's SHA-256 equals the
   buildinfo's `binary_sha256`.
4. The buildinfo's `commit` becomes `system.revision`.

If any check fails, nothing runs. With no scenarios named, `run.sh` runs the
whole campaign: 3 runs of each service scenario and of `publish-restart`,
then 1 or 2 runs of each other batch scenario. It stops early if less than
1 GiB of disk is free. On exit it kills every process whose command line
names the output folder.

Every number in an observation is an integer, `volatile` included, because
Chronos reads integers only: wall-clock times are integer milliseconds
(`*_ms`). `harness.py migrate --out DIR` brings kept files up to the current format
from their own contents (seconds as floats become integer milliseconds; batch
runs gain `exit-code` and `wait_exit_code` from `volatile.wait`). Before a file
is rewritten it is kept as the first free `observation.vN.json`.

`harness.py stamp --out DIR` writes `scenario.sha256` into each observation.
Use it when the observations were written before the Chronos `rc4` scenario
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

The names match the Chronos files under `rust/differential/rc4/` on the
Chronos branch `proposed/computemesh-1.3.0-rc.4-differential`.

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

These follow the Chronos `rc4` service files (ADR-0054 F2/F3). Each replica
writes `PID PPID` to `markers/starts`, then runs
`exec python3 -m http.server {port}`, with `--port --health tcp`. The ticks
are 250 ms long, counted from the moment every worker is connected. The
service is submitted at tick 5.

| Scenario | Workers × slots, replicas | Real faults |
|---|---|---|
| `service-replica-exit` | 2×2, 2 | `kill -9` of slot 0's replica process at ticks 60 and 120. The process is found by its port. |
| `service-worker-kill` | 2×1, 1 | SIGKILL of n2, the worker running the replica, at tick 60. It is not restarted. |
| `service-coordinator-kill-before-commit` | 1×2, 1 | CM13-04, using the technique of `scripts/repro-cm13-04.sh` (branch `fix/cm13-04`), with `--durable-fsync` and `--heartbeat-timeout 4`. See below. |
| `service-coordinator-kill-after-commit` | 1×2, 1 | The control: SIGKILL of the coordinator (`--durable-fsync`) at tick 80, after a copy of `state.db` shows the replica's row `running`. A restart at tick 90. |

The CM13-04 run is event-driven, not timed in ticks. Its steps are:

1. The service is submitted with no worker connected, so it stays pending.
2. A separate process takes SQLite's write lock on `state.db`.
3. Worker n2 joins. The replica starts while its `running` row waits on the
   lock.
4. The coordinator is SIGKILLed.
5. The lock is released, and the coordinator is started again on its state
   directory and port.

The Chronos file's 5 s commit window stands in for the lock. The run is
inconclusive in either of these cases:

- no replica started while the lock was held;
- the copy taken before the kill already holds a `running` row.

A service run ends at quiescence, the point where the model judges s3: the
coordinator is up, every replica is ready, and no new start has come for 3 s.

The run reports only names that the rc.4 model knows, because
`chronos compare` refuses any other:

| Name | Meaning here |
|---|---|
| `s3-restart-accounting` | `pass` when `service restarts == replica starts − replicas`, else `fail`. The contract from rc.4's docs is that it `holds`. |
| `h4-no-orphans` | Only when a worker was killed: no replica process of that worker is alive afterwards. |
| `h3-acknowledged-survives-restart` | Only after a coordinator restart: the service is still listed, and the epoch rose. |
| `replica_starts` | The lines in `markers/starts`. |
| `service_restarts` | `restarts` from `cmesh service list --json`. |
| `restarts` | Coordinator restarts. |
| `orphaned_runs` | Live replica processes that are not the replica the coordinator now lists. They are matched by port. |

Under `volatile`, each run also keeps the following:

- the endpoints;
- each orphan's port, and whether it still serves;
- the stored rows before and after the kill;
- `reading`, which holds `starts`, `restarts` and `expected_restarts_by_docs`.

## Platforms

The harness supports macOS (`ps`) and Linux (`/proc`). The campaign
committed here ran on macOS arm64 with
`cmesh-v1.3.0-rc.4-aarch64-apple-darwin`. The Linux runs (x86_64 or aarch64
`linux-gnu` tarballs) are **pending**: no Linux host was available. Linux is
the platform the 1.2.1 observations (EXP-0048..0051) came from.

## What an observation is and is not

An observation is an **implementation test of ComputeMesh on one host**. It is
not a production observation, and its counts are not performance figures. Wall
times appear only under `volatile`, and Chronos does not compare them.
