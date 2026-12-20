# ComputeMesh 1.3.0-rc.6: macOS differential observations

These are the observations of the full macOS campaign against the frozen candidate
`candidate/1.3.0-rc.6` = `f5f01e22b87cca1e3b07bdcba2b449b331be98ba`.

- **Binary:** `cmesh-v1.3.0-rc.6-aarch64-apple-darwin.tar.gz`, sha256 `5fe91109232faad746a4c14b68eb6b4f56076d979349edb98ed2f7e5f541e919`; unpacked binary `c271b60c8c4bc418aafac837e12bae738c63f5bdb44f6055d361c5a2d73d06b4`.
- **Checks:** before every run the archive was checked against `SHA256SUMS` and the binary against the buildinfo. The package's `SHA256SUMS` and buildinfos are byte-identical to `evidence/release-candidates/1.3.0-rc.6/`.
- **Harness:** `tests/differential-rc6` @ `a104ecb`.
- **Chronos scenarios:** `rust/differential/rc6` at Chronos `b056b64` (ADR-0056 §1a). Every bundle's `scenario.sha256` matches.
- **Host:** macOS arm64. Linux is pending (no host).
- **Bundles:** `~/intelligenceos/differential-observations/1.3.0-rc.6/` (outside the repo). `_smoke/` there is a local non-candidate build and is not part of this campaign.

## Chronos verdicts

`chronos compare` at Chronos `b056b64` (recorded in ADR-0056 §9, Chronos `5f41d3d`) gave 910 verdicts over the 39 runs: 362 agree, 6 reproduced (the `h4` orphans, as on rc.5), 4 discrepancies (all in `cancel-then-worker-kill`; see below), 473 not observable, 65 not exercised. Reports: `~/intelligenceos/differential-observations/1.3.0-rc.6/_chronos-compare-b056b64/`.

## Against rc.5

- **`service-worker-kill-while-committing` (CM13-05):** 3/3 now give `replica_starts` 1, `service_restarts` 0, `unstarted_dispatches` 0, and `s3b-restart-bound` pass. On rc.5 the same runs gave `service_restarts` 1 and `s3b` fail, 3/3.
- **Every other scenario** gives the same properties and measurements as rc.5.
- **`h4-no-orphans` fails** in `service-worker-kill` (3/3), `worker-kill` (2/2) and `worker-loss-bound` (1/1), exactly as on rc.5.
- **`cancel-then-worker-kill` is marked `success` by the harness, but Chronos finds 4 discrepancies there.** In both runs, n3 had no task process when it was killed at tick 61: `cmesh cancel` took about 800 ms to return, and its Aborts had already ended the tasks. The model predicts `h4-no-orphans` fail with 2 orphans; the runs saw 0. This is the known kind 2 harness timing error from rc.4 and rc.5 (ADR-0054 §6a), not a ComputeMesh result. Each run's entry now carries a note saying so.
- **`service-commit-fails`:** all 3 runs observed the failed commit. None was inconclusive (rc.5's first 3 were, with the 8 s hold).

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
