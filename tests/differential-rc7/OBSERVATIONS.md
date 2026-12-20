# Observations: ComputeMesh 1.3.0-rc.7 (aceac04), macOS campaign

These are the bundles of the full macOS campaign against the frozen candidate `candidate/1.3.0-rc.7` =
`aceac04239ef3ecf24b111331f604a01ceb236d6`, written to
`~/intelligenceos/differential-observations/1.3.0-rc.7/`.

## Provenance

- **Package:** `~/intelligenceos/candidates/1.3.0-rc.7-aceac04/`.
  - All 5 archives match the `SHA256SUMS` the owner gave.
  - `SHA256SUMS` and all 5 `.buildinfo` files are byte-identical to `evidence/release-candidates:1.3.0-rc.7/`.
- **Binary:** `cmesh-v1.3.0-rc.7-aarch64-apple-darwin`.
  - Archive `4d22821e…2636`; binary `f8694fa1…6e71`, as the buildinfo's `binary_sha256` gives.
  - Both were checked before every run.
- **Harness:** `33dfb3f` (`tests/differential-rc7`).
- **Scenario hashes:** stamped against Chronos `07cab50` (chronos#4, ADR-0057, `rust/differential/rc7/`). None reads `pending`.
- **Host:** macOS arm64. The Linux runs are pending: no Linux host is available.

## Results

- **42 runs, all `success`;** none was inconclusive or failed.
- **Every rc.6 scenario is unchanged:** each one gave the same outcomes, properties and measurements as on rc.6 (f5f01e2), run for run.
  - The only `h4-no-orphans` fails are, as on rc.5 and rc.6:
    - `service-worker-kill` 3/3 (1 orphan each);
    - `worker-kill` 2/2 (2 orphans each);
    - `worker-loss-bound` 1/1 (5 orphans).
  - `service-worker-kill-while-committing` still holds `s3b-restart-bound`: 1 start, `service_restarts` 0.
- **`service-start-fails` (new, CM13-06), 3/3:**
  - Before the fix at tick 85:
    - each run had 4 attempts dispatched;
    - the worker logged 4 `failed to start: cannot create workspace: Permission denied (os error 13)`;
    - 0 replica processes started;
    - `restarts` stayed 0 in every sample;
    - the task's `attempts` was 0.
  - After the fix: 1 start, `service_restarts` 0, `unstarted_dispatches` 0, and `s3b-restart-bound` pass.
  - The rc.6 verification (F-1) saw 1 start with `restarts` 6 for the same kind of failure.

## Chronos verdicts

Recorded in ADR-0057 §9 (chronos#4 commit `0192178`). The 42 runs were compared at `07cab50` from a clean build, giving
988 verdicts:

- 392 agree.
- 6 are reproduced: the `h4-no-orphans` failures, as on rc.4 to rc.6.
- 4 are discrepancies, all in `cancel-then-worker-kill`. They are the known kind 2 harness timing error (ADR-0054 §6a):
  the worker kill lands after the cancel has already ended the tasks. This is not a ComputeMesh finding.
- `service-start-fails` agrees on all 10 compared values in all 3 runs.
- The 15 scenarios carried over from rc.6 have the same verdict sets as on rc.6.

## Reading of k

Chronos ADR-0057 §3 takes the harness's reading of the bound's `k`: `unstarted_dispatches` counts sent dispatches that no
worker started or answered (lost between commit and spawn). A pre-start failure is answered, so it is not in `k`. Under this
reading, rc.6's counting would fail `s3b-restart-bound` on `service-start-fails`, and rc.7 holds it. The owner may overrule
this; the alternative is `k' = unstarted_dispatches + not_started_attempts`, which the bundles carry.

## Summary: ComputeMesh 1.3.0-rc.7 differential observations

| Scenario | success | inconclusive | failed |
|---|---|---|---|
| `cancel-running` | 2 | 0 | 0 |
| `cancel-then-worker-kill` | 2 | 0 | 0 |
| `publish-restart` | 3 | 0 | 0 |
| `service-commit-fails` | 3 | 0 | 0 |
| `service-coordinator-kill-after-commit` | 3 | 0 | 0 |
| `service-coordinator-kill-before-commit` | 3 | 0 | 0 |
| `service-coordinator-kill-before-start` | 5 | 0 | 0 |
| `service-replica-exit` | 3 | 0 | 0 |
| `service-start-fails` | 3 | 0 | 0 |
| `service-worker-kill` | 3 | 0 | 0 |
| `service-worker-kill-before-start` | 3 | 0 | 0 |
| `service-worker-kill-while-committing` | 3 | 0 | 0 |
| `stale-partition` | 1 | 0 | 0 |
| `worker-kill` | 2 | 0 | 0 |
| `worker-loss-bound` | 1 | 0 | 0 |
| `worker-stop` | 2 | 0 | 0 |

## `cancel-running`

- **run-1** success: outcome `1:CCCCCC`; exit-code=pass, h2-published-matches-record=not_exercised, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass; orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4, wait_exit_code=2
  - `cmesh wait` exit 2 (json-output.md: 2)
- **run-2** success: outcome `1:CCCCCC`; exit-code=pass, h2-published-matches-record=not_exercised, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass; orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4, wait_exit_code=2
  - `cmesh wait` exit 2 (json-output.md: 2)

## `cancel-then-worker-kill`

- **run-1** success: outcome `1:CCCCCC`; exit-code=pass, h2-published-matches-record=not_exercised, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass; orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4, wait_exit_code=2
  - `cmesh wait` exit 2 (json-output.md: 2)
  - note: worker n3 had no task process at its kill (tick 61): the cancel's Aborts landed first, so the model's predicted orphans cannot appear. Chronos's h4-no-orphans/orphaned_runs discrepancy here is the known kind 2 harness timing error (ADR-0054 §6a), not a ComputeMesh result
- **run-2** success: outcome `1:CCCCCC`; exit-code=pass, h2-published-matches-record=not_exercised, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass; orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4, wait_exit_code=2
  - `cmesh wait` exit 2 (json-output.md: 2)
  - note: worker n3 had no task process at its kill (tick 61): the cancel's Aborts landed first, so the model's predicted orphans cannot appear. Chronos's h4-no-orphans/orphaned_runs discrepancy here is the known kind 2 harness timing error (ADR-0054 §6a), not a ComputeMesh result

## `publish-restart`

- **run-1** success: outcome `1:SSSSSS`; exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=not_exercised; orphaned_runs=0, overlapping_tasks=0, reruns=3, restarts=1, runs_started=9, tasks_run=6, wait_exit_code=0
  - `cmesh wait` exit 0 (json-output.md: 0)
- **run-2** success: outcome `1:SSSSSS`; exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=not_exercised; orphaned_runs=0, overlapping_tasks=0, reruns=3, restarts=1, runs_started=9, tasks_run=6, wait_exit_code=0
  - `cmesh wait` exit 0 (json-output.md: 0)
- **run-3** success: outcome `1:SSSSSS`; exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=not_exercised; orphaned_runs=0, overlapping_tasks=0, reruns=3, restarts=1, runs_started=9, tasks_run=6, wait_exit_code=0
  - `cmesh wait` exit 0 (json-output.md: 0)

## `service-commit-fails`

- **run-1** success: outcome `1:RR`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0
- **run-2** success: outcome `1:RR`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0
- **run-3** success: outcome `1:RR`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0

## `service-coordinator-kill-after-commit`

- **run-1** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=1, unstarted_dispatches=0
- **run-2** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=1, unstarted_dispatches=0
- **run-3** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=1, unstarted_dispatches=0

## `service-coordinator-kill-before-commit`

- **run-1** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=0, unstarted_dispatches=0
- **run-2** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=0, unstarted_dispatches=0
- **run-3** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=0, unstarted_dispatches=0

## `service-coordinator-kill-before-start`

- **run-1** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1
- **run-2** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1
- **run-3** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1
- **run-4** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1
- **run-5** success: outcome `1:R`; h3-acknowledged-survives-restart=pass, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=1, service_restarts=1, unstarted_dispatches=1

## `service-replica-exit`

- **run-1** success: outcome `1:RR`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0
- **run-2** success: outcome `1:RR`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0
- **run-3** success: outcome `1:RR`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2, unstarted_dispatches=0

## `service-start-fails`

- **run-1** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, s3b-restart-bound=pass; not_started_attempts=4, orphaned_runs=0, replica_starts=1, replica_starts_while_failing=0, restarts=0, service_restarts=0, service_restarts_while_failing=0, unstarted_dispatches=0
- **run-2** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, s3b-restart-bound=pass; not_started_attempts=4, orphaned_runs=0, replica_starts=1, replica_starts_while_failing=0, restarts=0, service_restarts=0, service_restarts_while_failing=0, unstarted_dispatches=0
- **run-3** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, s3b-restart-bound=pass; not_started_attempts=4, orphaned_runs=0, replica_starts=1, replica_starts_while_failing=0, restarts=0, service_restarts=0, service_restarts_while_failing=0, unstarted_dispatches=0

## `service-worker-kill`

- **run-1** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=fail, s3b-restart-bound=pass; orphaned_runs=1, replica_starts=2, restarts=0, service_restarts=1, unstarted_dispatches=0
- **run-2** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=fail, s3b-restart-bound=pass; orphaned_runs=1, replica_starts=2, restarts=0, service_restarts=1, unstarted_dispatches=0
- **run-3** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=fail, s3b-restart-bound=pass; orphaned_runs=1, replica_starts=2, restarts=0, service_restarts=1, unstarted_dispatches=0

## `service-worker-kill-before-start`

- **run-1** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=pass, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=1, unstarted_dispatches=1
- **run-2** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=pass, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=1, unstarted_dispatches=1
- **run-3** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=pass, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=1, unstarted_dispatches=1

## `service-worker-kill-while-committing`

- **run-1** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=pass, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=0, unstarted_dispatches=0
- **run-2** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=pass, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=0, unstarted_dispatches=0
- **run-3** success: outcome `1:R`; h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=pass, s3b-restart-bound=pass; orphaned_runs=0, replica_starts=1, restarts=0, service_restarts=0, unstarted_dispatches=0

## `stale-partition`

- **run-1** success: outcome `1:SSSS`; exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=not_exercised; orphaned_runs=0, overlapping_tasks=2, reruns=2, restarts=0, runs_started=6, tasks_run=4, wait_exit_code=0
  - `cmesh wait` exit 0 (json-output.md: 0)

## `worker-kill`

- **run-1** success: outcome `1:SSSSSSSSSSSS`; exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=fail, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=not_exercised; orphaned_runs=2, overlapping_tasks=2, reruns=2, restarts=0, runs_started=14, tasks_run=12, wait_exit_code=0
  - `cmesh wait` exit 0 (json-output.md: 0)
- **run-2** success: outcome `1:SSSSSSSSSSSS`; exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=fail, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=not_exercised; orphaned_runs=2, overlapping_tasks=2, reruns=2, restarts=0, runs_started=14, tasks_run=12, wait_exit_code=0
  - `cmesh wait` exit 0 (json-output.md: 0)

## `worker-loss-bound`

- **run-1** success: outcome `1:F`; exit-code=pass, h2-published-matches-record=not_exercised, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=fail, i3-fenced-results=not_exercised, i6-bounded-counters=pass, i7-no-requeue-after-cancel=not_exercised; orphaned_runs=5, overlapping_tasks=1, reruns=4, restarts=0, runs_started=5, tasks_run=1, wait_exit_code=2
  - `cmesh wait` exit 2 (json-output.md: 2)

## `worker-stop`

- **run-1** success: outcome `1:SSSSSS`; exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=not_exercised; orphaned_runs=0, overlapping_tasks=2, reruns=2, restarts=0, runs_started=8, tasks_run=6, wait_exit_code=0
  - `cmesh wait` exit 0 (json-output.md: 0)
- **run-2** success: outcome `1:SSSSSS`; exit-code=pass, h2-published-matches-record=pass, h3-acknowledged-survives-restart=not_exercised, h4-no-orphans=not_exercised, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=not_exercised; orphaned_runs=0, overlapping_tasks=2, reruns=2, restarts=0, runs_started=8, tasks_run=6, wait_exit_code=0
  - `cmesh wait` exit 0 (json-output.md: 0)
