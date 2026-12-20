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
| the exit code of `cmesh wait --json` | checked against json-output.md (0 if `succeeded`, else 2); kept under `volatile.wait` |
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

The measurements are `runs_started`, `tasks_run`, `reruns`,
`overlapping_tasks`, `orphaned_runs` and `restarts`, as in 1.2.1.

### Services

Each service has one replica. It writes `PID PPID` to `markers/starts`, then
runs `exec python3 -m http.server {port}`, with `--port --health tcp`.

| Scenario | Setup and fault |
|---|---|
| `service-replica-exit` | Worker n2. When the replica is ready, `kill -9` the replica. |
| `service-worker-kill` | The replica becomes ready on n2. Worker n3 joins. SIGKILL n2. |
| `service-coordinator-kill-before-commit` | CM13-04, using the technique of `scripts/repro-cm13-04.sh` (branch `fix/cm13-04`). The coordinator runs with `--durable-fsync` and `--heartbeat-timeout 4`. A 2-slot worker `w` joins, and the service asks for `--cpus 3`, so it stays pending. A separate process takes SQLite's write lock on `state.db`. A 4-slot worker `w2` joins. The replica starts while its dispatch write waits on the lock. The coordinator is SIGKILLed, the lock is released, and the coordinator is started again. |

Each service run records these values:

- `replica-starts`: lines in `markers/starts`.
- `service-restarts`: `restarts` from `cmesh service list --json`.
- `endpoints`: ready endpoints at the end.
- `orphaned-replicas`: live replica processes whose worker is gone, or that
  are not the replica the worker now runs.
- `s3-restart-accounting`: `pass` when `restarts == starts − replicas`, else
  `fail`. In Chronos terms, the prediction is that it `holds`.
- `h4-no-orphans`: for `service-worker-kill` only.

A CM13-04 run is inconclusive in two cases: no replica started while the
lock was held, or the copied database already shows the replica `running`
before the kill.

Under `volatile`, each service run also records:

- the endpoints before the fault;
- whether an orphaned replica still serves on its old port;
- the stored rows before and after the kill;
- `reading` (`starts`, `restarts`, `expected_restarts_by_docs`).

The measurement and property names must match the Chronos `rc4` files,
because `chronos compare` refuses names that the prediction does not know.
Rename them in `harness.py` if the Chronos files settle on other names.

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
