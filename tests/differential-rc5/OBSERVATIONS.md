# Observations: ComputeMesh 1.3.0-rc.5 on macOS (arm64)

These are the runs of this harness against the checksummed candidate
`cmesh-v1.3.0-rc.5-aarch64-apple-darwin.tar.gz`. Its archive SHA-256 is
`714aac39…6d27a3`, and it matched `SHA256SUMS` before every run. Its binary
SHA-256 is `002fe324…33b946`, and it matched the buildinfo before every run.
Each bundle records all four hashes (archive, `SHA256SUMS`, buildinfo and
binary) under `volatile.binary`. `system.revision` is
`7dfe920a9c07eb8a6747f9e0a356aeb78317a27b`. ComputeMesh was not built here.

The full bundles are kept outside the repository, in
`~/intelligenceos/differential-observations/1.3.0-rc.5/<scenario>/run-N/`.
Every run is kept, whatever its status. This file is only the index. The
verdicts are Chronos's (`chronos compare`); this harness records what it
saw.

## Runs

| Scenario | Chronos file SHA-256 | Harness | success | inconclusive | failed |
|---|---|---|---|---|---|
| `cancel-running` | `260a69c3eb03…` | 91f265d | 2 | 0 | 0 |
| `cancel-then-worker-kill` | `21f9b4cb2e95…` | 91f265d | 2 | 0 | 0 |
| `publish-restart` | `c5f260f01f82…` | 91f265d | 3 | 0 | 0 |
| `service-commit-fails` | `43894a5758b5…` | 3fd7a09, e6bdf79 | 3 | 3 | 0 |
| `service-coordinator-kill-after-commit` | `50d6d0c597ac…` | 91f265d | 3 | 0 | 0 |
| `service-coordinator-kill-before-commit` | `1fa13df6f115…` | 91f265d | 3 | 0 | 0 |
| `service-coordinator-kill-before-start` | `0948c9e0229f…` | 91f265d | 5 | 0 | 0 |
| `service-replica-exit` | `8ebc528bece9…` | 91f265d | 3 | 0 | 1 |
| `service-worker-kill` | `f7fd448d3c47…` | 91f265d | 3 | 0 | 0 |
| `service-worker-kill-before-start` | `d6c14075dd49…` | 91f265d | 3 | 0 | 0 |
| `service-worker-kill-while-committing` | `dffe3babf9a2…` | 91f265d | 3 | 0 | 0 |
| `stale-partition` | `489369bc4e9e…` | 91f265d | 1 | 0 | 0 |
| `worker-kill` | `4607fe1d9135…` | 91f265d | 2 | 0 | 0 |
| `worker-loss-bound` | `b5410074b6f5…` | 91f265d | 1 | 0 | 0 |
| `worker-stop` | `c2a0cfc4c882…` | 91f265d | 2 | 0 | 0 |

The Chronos files are those of `rust/differential/rc5/` on the Chronos
branch `proposed/computemesh-1.3.0-rc.5-differential` (draft
Marioiubas/chronos#4). `service-coordinator-kill-before-start` was run before
its file existed (Chronos 606b8cb) and was then stamped with
`harness.py stamp`.

- **Failed: `service-replica-exit` run-1** (harness e8e48b0). The run
  finished, but writing its observation raised `TypeError` in `ms_fields`:
  a fault recorded the replicas under an integer slot key. The bundle keeps
  its logs and state, but has no `observation.json`. Fixed in 91f265d. rc.4
  had the same latent bug but never hit it, because its timed service runs
  were written before `ms_fields` existed.
- **Inconclusive: `service-commit-fails` runs 1–3** (3fd7a09). The lock was
  held for 8 s, so the group commit failed at the 5 s busy timeout. The
  persister then retried the batch on its own, waited another 5 s, and
  committed once the lock was released, so no start record ever failed.
  Runs 4–6 (e6bdf79) hold the lock for 12 s; the coordinator then logged
  `cannot commit replica start records, not starting them`.
- **`s3b-restart-bound`:** the 13 service runs of 91f265d had their status
  added by `harness.py migrate`, from their own measurements. The file
  before each was kept as `observation.v0.json`, alongside.
- **Smoke runs** before the campaign are kept in `_smoke-0/`, where 2 failed
  (a harness bug: the coordinator was started twice), and in `_smoke/`,
  where all 4 held-commit scenarios succeeded. They are not part of the
  counts.

## What was seen, per run

| Scenario | Run | Status | Outcome | Properties seen (pass/fail) | Measurements |
|---|---|---|---|---|---|
| `cancel-running` | 1 | success | `1:CCCCCC` | exit-code=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass | orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4, wait_exit_code=2 |
| `cancel-running` | 2 | success | `1:CCCCCC` | exit-code=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass | orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4, wait_exit_code=2 |
| `cancel-then-worker-kill` | 1 | success | `1:CCCCCC` | exit-code=pass, h4-no-orphans=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass | orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4, wait_exit_code=2 |
| `cancel-then-worker-kill` | 2 | success | `1:CCCCCC` | exit-code=pass, h4-no-orphans=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass | orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4, wait_exit_code=2 |
| `publish-restart` | 1 | success | `1:SSSSSS` | exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=0, reruns=3, restarts=1, runs_started=9, tasks_run=6, wait_exit_code=0 |
| `publish-restart` | 2 | success | `1:SSSSSS` | exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=0, reruns=3, restarts=1, runs_started=9, tasks_run=6, wait_exit_code=0 |
| `publish-restart` | 3 | success | `1:SSSSSS` | exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=0, reruns=3, restarts=1, runs_started=9, tasks_run=6, wait_exit_code=0 |
| `service-commit-fails` | 1 | inconclusive | `1:RR` | s3b-restart-bound=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0 | no start-record commit failed while the lock was held
| `service-commit-fails` | 2 | inconclusive | `1:RR` | s3b-restart-bound=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0 | no start-record commit failed while the lock was held
| `service-commit-fails` | 3 | inconclusive | `1:RR` | s3b-restart-bound=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0 | no start-record commit failed while the lock was held
| `service-commit-fails` | 4 | success | `1:RR` | s3b-restart-bound=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0 |
| `service-commit-fails` | 5 | success | `1:RR` | s3b-restart-bound=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0 |
| `service-commit-fails` | 6 | success | `1:RR` | s3b-restart-bound=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0 |
| `service-coordinator-kill-after-commit` | 1 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=1, unstarted_dispatches=0 |
| `service-coordinator-kill-after-commit` | 2 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=1, unstarted_dispatches=0 |
| `service-coordinator-kill-after-commit` | 3 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=1, unstarted_dispatches=0 |
| `service-coordinator-kill-before-commit` | 1 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=0, unstarted_dispatches=0 |
| `service-coordinator-kill-before-commit` | 2 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=0, unstarted_dispatches=0 |
| `service-coordinator-kill-before-commit` | 3 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=0, unstarted_dispatches=0 |
| `service-coordinator-kill-before-start` | 1 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1 |
| `service-coordinator-kill-before-start` | 2 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1 |
| `service-coordinator-kill-before-start` | 3 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1 |
| `service-coordinator-kill-before-start` | 4 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1 |
| `service-coordinator-kill-before-start` | 5 | success | `1:R` | h3-acknowledged-survives-restart=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1 |
| `service-replica-exit` | 1 | failed | (no observation) | | |
| `service-replica-exit` | 2 | success | `1:RR` | s3b-restart-bound=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0 |
| `service-replica-exit` | 3 | success | `1:RR` | s3b-restart-bound=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0 |
| `service-replica-exit` | 4 | success | `1:RR` | s3b-restart-bound=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0 |
| `service-worker-kill` | 1 | success | `1:R` | h4-no-orphans=fail, s3b-restart-bound=pass | orphaned_runs=1, replica_starts=2, restarts=0, service_restarts=1, unstarted_dispatches=0 |
| `service-worker-kill` | 2 | success | `1:R` | h4-no-orphans=fail, s3b-restart-bound=pass | orphaned_runs=1, replica_starts=2, restarts=0, service_restarts=1, unstarted_dispatches=0 |
| `service-worker-kill` | 3 | success | `1:R` | h4-no-orphans=fail, s3b-restart-bound=pass | orphaned_runs=1, replica_starts=2, restarts=0, service_restarts=1, unstarted_dispatches=0 |
| `service-worker-kill-before-start` | 1 | success | `1:R` | h4-no-orphans=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=1, unstarted_dispatches=1 |
| `service-worker-kill-before-start` | 2 | success | `1:R` | h4-no-orphans=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=1, unstarted_dispatches=1 |
| `service-worker-kill-before-start` | 3 | success | `1:R` | h4-no-orphans=pass, s3b-restart-bound=pass | orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=1, unstarted_dispatches=1 |
| `service-worker-kill-while-committing` | 1 | success | `1:R` | h4-no-orphans=pass, s3b-restart-bound=fail | orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=1, unstarted_dispatches=0 |
| `service-worker-kill-while-committing` | 2 | success | `1:R` | h4-no-orphans=pass, s3b-restart-bound=fail | orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=1, unstarted_dispatches=0 |
| `service-worker-kill-while-committing` | 3 | success | `1:R` | h4-no-orphans=pass, s3b-restart-bound=fail | orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=1, unstarted_dispatches=0 |
| `stale-partition` | 1 | success | `1:SSSS` | exit-code=pass, h2-published-matches-record=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=2, reruns=2, restarts=0, runs_started=6, tasks_run=4, wait_exit_code=0 |
| `worker-kill` | 1 | success | `1:SSSSSSSSSSSS` | exit-code=pass, h2-published-matches-record=pass, h4-no-orphans=fail, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=2, overlapping_tasks=2, reruns=2, restarts=0, runs_started=14, tasks_run=12, wait_exit_code=0 |
| `worker-kill` | 2 | success | `1:SSSSSSSSSSSS` | exit-code=pass, h2-published-matches-record=pass, h4-no-orphans=fail, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=2, overlapping_tasks=2, reruns=2, restarts=0, runs_started=14, tasks_run=12, wait_exit_code=0 |
| `worker-loss-bound` | 1 | success | `1:F` | exit-code=pass, h4-no-orphans=fail, i6-bounded-counters=pass | orphaned_runs=5, overlapping_tasks=1, reruns=4, restarts=0, runs_started=5, tasks_run=1, wait_exit_code=2 |
| `worker-stop` | 1 | success | `1:SSSSSS` | exit-code=pass, h2-published-matches-record=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=2, reruns=2, restarts=0, runs_started=8, tasks_run=6, wait_exit_code=0 |
| `worker-stop` | 2 | success | `1:SSSSSS` | exit-code=pass, h2-published-matches-record=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=2, reruns=2, restarts=0, runs_started=8, tasks_run=6, wait_exit_code=0 |

For every batch run, `cmesh wait --json` exited as json-output.md says: 0 for
`succeeded`, 2 otherwise (`exit-code=pass`).

## Service starts, restarts and the commit-to-spawn window

`Replica starts` are the replica processes' own marker lines. `restarts` is
`cmesh service list --json`. A crash or loss is **in window** when it falls
after a dispatch's `Assign` was sent and before that dispatch was started.
rc.5 sends the `Assign` only after the start record commits. The coordinator
logs `assigned` with the lease, and the worker logs `running task` with the
lease. `k` counts these events.
`unstarted dispatches` counts the `Assign`s no worker ever started; it is
Chronos's measurement.

| Scenario | Run | Status | Started under the lock | Crashes and losses (window) | Replica starts | `restarts` | starts − replicas | k (window events) | unstarted dispatches |
|---|---|---|---|---|---|---|---|---|---|
| `service-commit-fails` | 1 | inconclusive | False | none | 4 | 2 | 2 | 0 | 0 |
| `service-commit-fails` | 2 | inconclusive | False | none | 4 | 2 | 2 | 0 | 0 |
| `service-commit-fails` | 3 | inconclusive | False | none | 4 | 2 | 2 | 0 | 0 |
| `service-commit-fails` | 4 | success | False | none | 4 | 2 | 2 | 0 | 0 |
| `service-commit-fails` | 5 | success | False | none | 4 | 2 | 2 | 0 | 0 |
| `service-commit-fails` | 6 | success | False | none | 4 | 2 | 2 | 0 | 0 |
| `service-coordinator-kill-after-commit` | 1 | success | n/a | kill-coordinator | 2 | 1 | 1 | 0 | 0 |
| `service-coordinator-kill-after-commit` | 2 | success | n/a | kill-coordinator | 2 | 1 | 1 | 0 | 0 |
| `service-coordinator-kill-after-commit` | 3 | success | n/a | kill-coordinator | 2 | 1 | 1 | 0 | 0 |
| `service-coordinator-kill-before-commit` | 1 | success | False | kill-coordinator | 1 | 0 | 0 | 0 | 0 |
| `service-coordinator-kill-before-commit` | 2 | success | False | kill-coordinator | 1 | 0 | 0 | 0 | 0 |
| `service-coordinator-kill-before-commit` | 3 | success | False | kill-coordinator | 1 | 0 | 0 | 0 | 0 |
| `service-coordinator-kill-before-start` | 1 | success | n/a | kill-coordinator in window | 1 | 1 | 0 | 1 | 1 |
| `service-coordinator-kill-before-start` | 2 | success | n/a | kill-coordinator in window | 1 | 1 | 0 | 1 | 1 |
| `service-coordinator-kill-before-start` | 3 | success | n/a | kill-coordinator in window | 1 | 1 | 0 | 1 | 1 |
| `service-coordinator-kill-before-start` | 4 | success | n/a | kill-coordinator in window | 1 | 1 | 0 | 1 | 1 |
| `service-coordinator-kill-before-start` | 5 | success | n/a | kill-coordinator in window | 1 | 1 | 0 | 1 | 1 |
| `service-replica-exit` | 2 | success | n/a | none | 4 | 2 | 2 | 0 | 0 |
| `service-replica-exit` | 3 | success | n/a | none | 4 | 2 | 2 | 0 | 0 |
| `service-replica-exit` | 4 | success | n/a | none | 4 | 2 | 2 | 0 | 0 |
| `service-worker-kill` | 1 | success | n/a | kill-worker(n2) | 2 | 1 | 1 | 0 | 0 |
| `service-worker-kill` | 2 | success | n/a | kill-worker(n2) | 2 | 1 | 1 | 0 | 0 |
| `service-worker-kill` | 3 | success | n/a | kill-worker(n2) | 2 | 1 | 1 | 0 | 0 |
| `service-worker-kill-before-start` | 1 | success | n/a | kill-worker(n2) in window | 1 | 1 | 0 | 1 | 1 |
| `service-worker-kill-before-start` | 2 | success | n/a | kill-worker(n2) in window | 1 | 1 | 0 | 1 | 1 |
| `service-worker-kill-before-start` | 3 | success | n/a | kill-worker(n2) in window | 1 | 1 | 0 | 1 | 1 |
| `service-worker-kill-while-committing` | 1 | success | False | kill-worker(n2) | 1 | 1 | 0 | 0 | 0 |
| `service-worker-kill-while-committing` | 2 | success | False | kill-worker(n2) | 1 | 1 | 0 | 0 | 0 |
| `service-worker-kill-while-committing` | 3 | success | False | kill-worker(n2) | 1 | 1 | 0 | 0 | 0 |

## Against rc.4 (draft PR #19)

- **CM13-04 is gone on this binary.**
  - On rc.4, `service-coordinator-kill-before-commit` started the replica
    under the lock 3 of 3 times: 2 real starts, `restarts` 0.
  - On rc.5, the replica was dispatched under the lock but never started
    there (`replica_started_under_lock` false, no `assigned` logged) in 3
    of 3 runs: 1 start, `restarts` 0.
- **`restarts` is now one above the real restarts in two scenarios, as rc.5's
  docs allow** (`k` = 1):
  - `service-coordinator-kill-before-start`, 5 of 5 runs;
  - `service-worker-kill-before-start`, 3 of 3 runs.

  Each has 1 real start, `restarts` 1, and 1 committed dispatch that never
  started.
- **`service-worker-kill-while-committing` breaks the bound, 3 of 3 runs.**
  - It shows 1 real start, `restarts` 1, and `k` 0. No `Assign` was ever
    logged for the killed worker.
  - A worker lost while its replica's start record is still committing
    counts a loss for a replica that cannot have started. That is outside
    what rc.5's docs allow.
  - This matches the Chronos prediction (`s3b` fails) and the cause the
    ComputeMesh session found in the source: `remove_worker`
    (`src/scheduler.rs:1065`), which adds the loss at line 1086.
- **A failed start-record commit is retried before rc.5's "failed commit"
  path is reached.**
  - The persister first retries each batch on its own, so the commit only
    fails after two busy waits of 5 s each. When it fails, nothing starts
    and nothing is counted: `restarts` 2 for the 2 replica exits, 4 starts.
  - `docs/design/cm13-04-service-start-durability.md` describes a failed
    commit but not this retry.
- **Unchanged from rc.4:**
  - `service-coordinator-kill-after-commit`: 2 starts, `restarts` 1.
  - `service-replica-exit`: 4 starts, `restarts` 2.
  - `service-worker-kill`: 2 starts, `restarts` 1. The killed worker's
    replica is still an orphan, so `h4-no-orphans` fails, as on rc.4.
  - Batch scenarios: outcomes and measurements are identical to rc.4's.
    `worker-kill` and `worker-loss-bound` still leave orphaned task
    processes after a worker SIGKILL (`h4` fails), as on rc.4.
  - `worker-loss-bound` ran once here; rc.4 ran it twice.

## Not run

- **Linux** (x86_64 and aarch64 `linux-gnu` archives). No Linux host was
  available. These runs are pending.
- **Windows.** The harness does not support it.
