# Differential harness for ComputeMesh 1.3.0-rc.9 (Chronos)

This harness runs Chronos scenarios against the **checksummed release candidate
binary** of ComputeMesh 1.3.0-rc.9 (`candidate/1.3.0-rc.9` =
`e4a7c96a4b9391d2a5e4ded294b9ef702e910cd9`). rc.9 runs rc.7's code: `src/`
differs from `aceac04` in comments only. What is new is its documentation,
which says when a service's `restarts` may run ahead of the real restarts. For
each run the harness writes what it saw as a `chronos-observation/1` file.
Chronos predicts the intended contract on its own (`chronos predict`), and
`chronos compare` gives the verdicts. The harness only records what happened.

It is a port of the rc.7 harness (`tests/differential-rc7/`, draft PR #25). It
drives the `cmesh` binary from outside and links no ComputeMesh code. It uses
only bash and the Python 3 standard library.

## What changed from rc.7

- **Every rc.7 scenario is kept, unchanged** in what it does.
- **Three new scenarios** stop a service in and out of the documented gap:
  `service-stop-during-backoff`, `service-two-replicas-backoff` and the
  control `service-stop-while-running`.
- **`s3c-restart-bound` replaces `s3b-restart-bound`.** It applies rc.9's bound
  (`docs/failure-semantics.md`) replica by replica and adds them up, so it can
  judge a stopped or waiting service, which `s3b` could not. Each replica now
  writes its index next to its pid.
- **The scenario hashes are committed** (`SCENARIOS.sha256`), so an observation
  is ready to compare as written. `stamp` and `migrate` are gone.
- **Linux runs in CI** (`.github/workflows/differential-rc9.yml`), on the
  frozen package that `fetch-candidate.sh` downloads and checks.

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
tests/differential-rc9/fetch-candidate.sh CANDIDATE   # Linux, or any host with gh, git and sha256sum
tests/differential-rc9/run.sh CANDIDATE OUT [SCENARIO[:RUNS] ...]
```

`fetch-candidate.sh` downloads the package from the CI run that built it
(artifact 17420788490, which expires on 2027-03-21) and refuses it unless
`SHA256SUMS` and every `.buildinfo` are byte-identical to
`evidence/release-candidates` at `18a1cd7`. These pins belong to this harness;
they are not acceptance or release pins.

`run.sh` takes these steps in order:

1. It picks the tarball for this host.
2. It checks the tarball against `SHA256SUMS` and unpacks it.
3. Before **every** run, `harness.py` checks the tarball against
   `SHA256SUMS` again, and the unpacked binary's SHA-256 against the
   buildinfo's `binary_sha256`.
4. The buildinfo's `commit` becomes `system.revision`.

If any check fails, nothing runs. With no scenarios named, it runs the whole
campaign: 3 runs of most service scenarios and of `publish-restart`, and 1 or 2
of each other batch scenario. It stops early if less than 256 MiB of disk is
free. On exit it kills every process whose command line names the output folder.

Run it as an ordinary user: root ignores the read-only directory that
`service-start-fails` depends on, and that run is then inconclusive.

**In CI**, a push to a pull request that touches this folder runs every
scenario once. A commit with the trailers `Differential-Runs: 10` and
`Differential-Milestone: true` runs each ten times and keeps the bundles 90
days instead of 30. A job fails if any of its runs was inconclusive or failed;
its bundle is kept either way.

**Smoke runs** (`smoke.sh SRC_CHECKOUT OUT/_smoke`) use a clean local
`cargo build --release` instead. They only show that the harness works and are
never evidence about the candidate.

`test_harness.py` checks the restart-bound reading by itself, with negative
controls: each earlier defect (CM13-04, CM13-05, CM13-06) must still fail it.

Every number in an observation is an integer, `volatile` included, because
Chronos reads integers only: wall-clock times are integer milliseconds
(`*_ms`).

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

The names match the Chronos files under `rust/differential/rc9/`, one file
each. `SCENARIOS.sha256` holds their hashes, and Chronos refuses an observation
of any other file.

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

These follow the Chronos service files (ADR-0055, ADR-0062). Each
replica writes `PID PPID INDEX` to `markers/starts`, then runs
`exec python3 -m http.server {port}`, with `--port --health tcp`.

**Timed scenarios.** A tick is 250 ms, counted from the moment every worker
is connected, and the service is submitted at tick 5.

| Scenario | Workers × slots, replicas | Real faults |
|---|---|---|
| `service-replica-exit` | 2×2, 2 | `kill -9` of slot 0's replica process at ticks 60 and 120. The process is found by its port. |
| `service-worker-kill` | 2×1, 1 | SIGKILL of n2, the worker running the replica, at tick 60. It is not restarted. |
| `service-coordinator-kill-after-commit` | 1×2, 1 | The CM13-04 control: SIGKILL of the coordinator (`--durable-fsync`) at tick 80, after a copy of `state.db` shows the replica's row `running`. A restart at tick 90. |
| `service-stop-during-backoff` | 1×2, 1 | `kill -9` of the replica at ticks 60, 120 and 180, then `cmesh service stop` at tick 184, 1 s into its 4 s backoff. |
| `service-two-replicas-backoff` | 1×2, 2 | The same with two replicas, both killed each time and both waiting at the stop. |
| `service-stop-while-running` | 1×2, 1 | The control: `kill -9` at ticks 60 and 120, then the stop at tick 184 while the third start runs. |

At the stop, the replica's state is read from two places that do not depend on
`restarts`: whether the process of its latest start is alive, and whether the
coordinator holds its task `running` or `pending`. If they disagree, or are not
what the scenario is about, the run is inconclusive. After the stop the harness
waits 8 s, twice the backoff, and reads `restarts` from `cmesh job`, since
`service list` leaves a stopped service out.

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
| `service-commit-fails` | 2×2, 2 replicas | The failed commit (rc.5, kept since): the lock is held for 12 s after the dispatch. The persister waits 5 s on the group commit, then retries the batch alone for another 5 s, so only after both does the start records' commit fail. Its 1 s retries fail too while the lock is held. (rc.5's first three runs held it for 8 s: the batch retry absorbed the failure, and they were inconclusive.) Then the lock is released. Once both replicas are ready, `kill -9` of slot 0's replica, then of slot 1's. Inconclusive if the coordinator logged no failed commit. |
| `service-worker-kill-while-committing` | 2×1 | n3 joins after the dispatch to n2. n2 is SIGKILLed while the row still waits on the lock, and then the lock is released. n2 is not restarted. CM13-05 on rc.5; fixed in rc.6 (1 start, `restarts` 0), expected the same here. |

**Start-failure scenario (CM13-06).** Timed, with ticks as above.

| Scenario | Workers × slots, replicas | What happens |
|---|---|---|
| `service-start-fails` | 1×1, 1 | Once n2 has joined, its `workspaces/` directory is made read-only (`chmod 0500`, tick 0). The service is submitted at tick 5 with an `--input` file and `--max-backoff 4`, so every attempt fails before its process starts (`failed to start: cannot create workspace: Permission denied`). There is no crash and no lost worker. At tick 85 (20 s later) `workspaces/` is made writable again (`chmod 0700`), and the next attempt starts. The run then goes to quiescence like the others. |

It adds three measurements, read before tick 85:
`replica_starts_while_failing` (lines in `markers/starts`, expected 0),
`service_restarts_while_failing` (the highest `restarts` the service showed,
sampled every 500 ms) and `not_started_attempts` (the `Assign`s the
coordinator logged for the service before tick 85). Under
`volatile.while_failing` it keeps the samples, the worker's logged
`failed to start` lines and their reasons, and the task view just before the
fix (`attempts` and the last error). Each failed attempt is an `Assign` the
worker received and logged as `running task`, so these attempts are not
`unstarted_dispatches`: that `k` stays 0, and `s3c-restart-bound` leaves no
allowance for them. The run is inconclusive if fewer than 2 attempts were
dispatched before the fix or if a replica process started while
`workspaces/` was read-only.

A held-commit run is inconclusive in any of these cases:

- the replica was not dispatched while the lock was held;
- the row was already committed before a before-commit or while-committing
  fault;
- in a before-start scenario, the row did not commit, or the `Assign` was
  not logged before the fault, or the replica had already started, or the
  relay held no bytes.

Every other service run ends at quiescence: the coordinator is up, every
replica is ready, and no new start has come for 3 s.

The run reports only names that the Chronos model knows, because
`chronos compare` refuses any other.

| Name | Meaning here |
|---|---|
| `s3c-restart-bound` | `pass` when `service_restarts` lies within the sum of its replicas' bounds, else `fail`. For one replica with *s* starts and *k* lost dispatches: from *s* − 1 to *s* − 1 + *k* if its latest start runs, or ran when the service was stopped, and up to *s* + *k* if a restart is due but not started. `not_observable` if a number is missing or a replica's state is unclear. |
| `i7-no-requeue-after-cancel` | Only after a scenario's own stop: no replica started afterwards. |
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
- `reading`: `starts`, `restarts`, each replica's state, `k` and bound, the
  crashes and losses in the window, and the committed dispatches never
  started.

## Platforms

The harness supports macOS (`ps`) and Linux (`/proc`). Linux x86_64 runs in CI.
macOS runs need a Mac and are recorded separately.

## What an observation is and is not

An observation is an **implementation test of ComputeMesh on one host**. It is
not a production observation, and its counts are not performance figures. Wall
times appear only under `volatile`, and Chronos does not compare them.
