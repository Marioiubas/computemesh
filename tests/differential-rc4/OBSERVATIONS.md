# Observations: ComputeMesh 1.3.0-rc.4 on macOS (arm64)

These are the runs of this harness against the checksummed candidate
`cmesh-v1.3.0-rc.4-aarch64-apple-darwin.tar.gz`. Its tarball SHA-256 is
`0e090b17…1137f`, and it matched `SHA256SUMS`. Its binary SHA-256 is
`f904abb1…14b9c9`, and it matched the buildinfo. `system.revision` is
`0ed3df1a42be0f71a21c2c16446e9127dac5c575`.

The full bundles are kept outside the repository, in
`~/intelligenceos/differential-observations/1.3.0-rc.4/<scenario>/run-N/`. Every run
is kept, whatever its status. This file is only the index. The verdicts are
Chronos's (`chronos compare`); this harness records what it saw.

## Runs

| Scenario | Chronos file SHA-256 | Harness | success | inconclusive | failed |
|---|---|---|---|---|---|
| `cancel-running` | `5c5f9f331882…` | eb3e33c | 2 | 0 | 0 |
| `cancel-then-worker-kill` | `e844e88a1141…` | eb3e33c | 2 | 0 | 0 |
| `publish-restart` | `c32b49f8b4b5…` | eb3e33c | 3 | 0 | 0 |
| `service-coordinator-kill-after-commit` | `3bf0dcc41c79…` | 9a67030 | 3 | 0 | 0 |
| `service-coordinator-kill-before-commit` | `64beffd5b123…` | 9a67030 | 3 | 0 | 0 |
| `service-replica-exit` | `14f5543bcd10…` | 9a67030 | 3 | 0 | 0 |
| `service-worker-kill` | `2d11811d0e8f…` | 9a67030 | 3 | 0 | 0 |
| `stale-partition` | `300317faccac…` | eb3e33c | 1 | 0 | 0 |
| `worker-kill` | `aaf1ed3f3666…` | eb3e33c | 2 | 0 | 0 |
| `worker-loss-bound` | `e1c516751070…` | 9a67030, eb3e33c | 2 | 0 | 0 |
| `worker-stop` | `3cc6008c4bc7…` | eb3e33c | 2 | 0 | 0 |

None of these runs was inconclusive, and no harness run failed. The full
SHA-256 of each Chronos scenario file is in every observation's
`scenario.sha256`. All 11 match the files at Chronos commit `5e05a11` on
`proposed/computemesh-1.3.0-rc.4-differential`, `rust/differential/rc4/`.

## What was seen, per run

| Scenario | Run | Outcome | Properties seen (pass/fail) | Measurements |
|---|---|---|---|---|
| `cancel-running` | 1 | `1:CCCCCC` | i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass | orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4 |
| `cancel-running` | 2 | `1:CCCCCC` | i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass | orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4 |
| `cancel-then-worker-kill` | 1 | `1:CCCCCC` | h4-no-orphans=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass | orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4 |
| `cancel-then-worker-kill` | 2 | `1:CCCCCC` | h4-no-orphans=pass, i4-unique-leases=pass, i6-bounded-counters=pass, i7-no-requeue-after-cancel=pass | orphaned_runs=0, overlapping_tasks=0, reruns=0, restarts=0, runs_started=4, tasks_run=4 |
| `publish-restart` | 1 | `1:SSSSSS` | h2-published-matches-record=pass, h3-acknowledged-survives-restart=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=0, reruns=3, restarts=1, runs_started=9, tasks_run=6 |
| `publish-restart` | 2 | `1:SSSSSS` | h2-published-matches-record=pass, h3-acknowledged-survives-restart=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=0, reruns=3, restarts=1, runs_started=9, tasks_run=6 |
| `publish-restart` | 3 | `1:SSSSSS` | h2-published-matches-record=pass, h3-acknowledged-survives-restart=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=0, reruns=3, restarts=1, runs_started=9, tasks_run=6 |
| `service-coordinator-kill-after-commit` | 1 | `1:R` | h3-acknowledged-survives-restart=pass, s3-restart-accounting=pass | orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=1 |
| `service-coordinator-kill-after-commit` | 2 | `1:R` | h3-acknowledged-survives-restart=pass, s3-restart-accounting=pass | orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=1 |
| `service-coordinator-kill-after-commit` | 3 | `1:R` | h3-acknowledged-survives-restart=pass, s3-restart-accounting=pass | orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=1 |
| `service-coordinator-kill-before-commit` | 1 | `1:R` | h3-acknowledged-survives-restart=pass, s3-restart-accounting=fail | orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=0 |
| `service-coordinator-kill-before-commit` | 2 | `1:R` | h3-acknowledged-survives-restart=pass, s3-restart-accounting=fail | orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=0 |
| `service-coordinator-kill-before-commit` | 3 | `1:R` | h3-acknowledged-survives-restart=pass, s3-restart-accounting=fail | orphaned_runs=0, replica_starts=2, restarts=1, service_restarts=0 |
| `service-replica-exit` | 1 | `1:RR` | s3-restart-accounting=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2 |
| `service-replica-exit` | 2 | `1:RR` | s3-restart-accounting=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2 |
| `service-replica-exit` | 3 | `1:RR` | s3-restart-accounting=pass | orphaned_runs=0, replica_starts=4, restarts=0, service_restarts=2 |
| `service-worker-kill` | 1 | `1:R` | h4-no-orphans=fail, s3-restart-accounting=pass | orphaned_runs=1, replica_starts=2, restarts=0, service_restarts=1 |
| `service-worker-kill` | 2 | `1:R` | h4-no-orphans=fail, s3-restart-accounting=pass | orphaned_runs=1, replica_starts=2, restarts=0, service_restarts=1 |
| `service-worker-kill` | 3 | `1:R` | h4-no-orphans=fail, s3-restart-accounting=pass | orphaned_runs=1, replica_starts=2, restarts=0, service_restarts=1 |
| `stale-partition` | 1 | `1:SSSS` | h2-published-matches-record=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=2, reruns=2, restarts=0, runs_started=6, tasks_run=4 |
| `worker-kill` | 1 | `1:SSSSSSSSSSSS` | h2-published-matches-record=pass, h4-no-orphans=fail, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=2, overlapping_tasks=2, reruns=2, restarts=0, runs_started=14, tasks_run=12 |
| `worker-kill` | 2 | `1:SSSSSSSSSSSS` | h2-published-matches-record=pass, h4-no-orphans=fail, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=2, overlapping_tasks=2, reruns=2, restarts=0, runs_started=14, tasks_run=12 |
| `worker-loss-bound` | 1 | `1:F` | h4-no-orphans=fail, i3-fenced-results=fail, i6-bounded-counters=pass | orphaned_runs=5, overlapping_tasks=1, reruns=4, restarts=0, runs_started=5, tasks_run=1 |
| `worker-loss-bound` | 2 | `1:F` | h4-no-orphans=fail, i6-bounded-counters=pass | orphaned_runs=5, overlapping_tasks=1, reruns=4, restarts=0, runs_started=5, tasks_run=1 |
| `worker-stop` | 1 | `1:SSSSSS` | h2-published-matches-record=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=2, reruns=2, restarts=0, runs_started=8, tasks_run=6 |
| `worker-stop` | 2 | `1:SSSSSS` | h2-published-matches-record=pass, i3-fenced-results=pass, i4-unique-leases=pass, i6-bounded-counters=pass | orphaned_runs=0, overlapping_tasks=2, reruns=2, restarts=0, runs_started=8, tasks_run=6 |

For every batch run, `cmesh wait --json` exited as json-output.md says: 0 for
`succeeded`, 2 otherwise.

## CM13-04: starts and restarts

| Run | Setup | Started under the lock | Stored before the kill | Replica starts | `restarts` | Docs imply | s3 |
|---|---|---|---|---|---|---|---|
| run-1 | 1 worker × 2 slots (Chronos file) | True | no task row | 2 | 0 | 1 | fail |
| run-2 | 1 worker × 2 slots (Chronos file) | True | no task row | 2 | 0 | 1 | fail |
| run-3 | 1 worker × 2 slots (Chronos file) | True | no task row | 2 | 0 | 1 | fail |
| run-1, superseded setup | 2 workers, `--cpus 3` (as the repro script) | True | no task row | 2 | 0 | 1 | fail |
| run-2, superseded setup | 2 workers, `--cpus 3` (as the repro script) | True | no task row | 2 | 0 | 1 | fail |
| run-3, superseded setup | 2 workers, `--cpus 3` (as the repro script) | True | no task row | 2 | 0 | 1 | fail |
| after-commit run-1 (control) | 1 worker × 2 slots | n/a | `running` | 2 | 1 | 1 | pass |
| after-commit run-2 (control) | 1 worker × 2 slots | n/a | `running` | 2 | 1 | 1 | pass |
| after-commit run-3 (control) | 1 worker × 2 slots | n/a | `running` | 2 | 1 | 1 | pass |

CM13-04 reproduced in every run, 6 of 6 across both setups. The replica's
`running` row was never committed: the copy taken before the kill has no task
row at all. After the restart, the replica starts again, and `restarts` stays
0. In the control, the row is committed before the kill, and `restarts` is 1.

## Divergences from rc.4's own documentation (reported, not fixed)

1. **CM13-04.** For `service-coordinator-kill-before-commit`, `restarts` is 0
   after 2 replica starts. services.md says *RESTARTS* "shows the total: every
   exit, every lost worker and every coordinator restart while a replica ran".
   json-output.md says the same. That makes 1. The replica was running, under
   the lock, when the coordinator was killed.

Nothing else diverged. These were checked and match the documentation:

- **Restarts after a replica exit.** A replica exit counts one restart, 2 for
  2 exits.
- **Restarts after a lost worker.** A lost worker counts one restart. This is
  D-1 of rc.2 and rc.3, and it is fixed in rc.4.
- **Restarts after a coordinator restart.** A coordinator restart after the
  commit counts one restart.
- **Replica `attempts`.** They count exits only, as json-output.md says: slot 0
  shows 2 after two `kill -9`, and 0 after a lost worker or a coordinator
  restart.
- **Orphans after a worker SIGKILL.** A replica survives the SIGKILL and
  keeps serving on its old port, while its endpoint is dropped (services.md,
  "Limits"). Task processes outlive a killed worker in the same way
  (failure-semantics.md). This is why `h4-no-orphans` fails in `worker-kill`,
  `worker-loss-bound` and `service-worker-kill`: the documented Unix
  behaviour, not a new finding.
- **Worker losses.** A task is marked failed at the 5th lost worker, with
  `attempts` 0 and `losses` 5 (failure-semantics.md).

## Format change: integer milliseconds (kept as observation.v0.json)

The files as first written held wall-clock seconds as floats under `volatile`:
`seen_s`, `s_after_t0`, `fault_s_after_t0`, `submitted_s_after_tick0` and
`ended_s_after_tick0`. Chronos's strict reader accepts only integer numbers,
so `chronos compare` refused every file.

`harness.py migrate` rewrote each `observation.json` from its own contents,
without re-running ComputeMesh. Each of those fields became integer
milliseconds under the same name with `ms` (`seen_ms`, `ms_after_t0`, …), and
a `volatile.converted` note records the change. The original is kept beside it
as `observation.v0.json`. Only `volatile` changed: `runs`, `outcome`,
`properties`, `measurements`, `scenario` and the revisions are identical. New
runs write milliseconds directly.

All 42 files, superseded and smoke runs included, now parse with no
non-integer number.

## Format change: `exit-code` and `wait_exit_code` (kept as observation.v1.json)

Chronos F4 (2b9afec) added the invariant `exit-code` and the measurement
`wait_exit_code` to the rc.4 predictions. The harness had recorded the exit
code of `cmesh wait --json` only under `volatile.wait`, so `compare` showed
both as not_observable.

`harness.py migrate` rebuilt the 16 batch files (14 main runs and 2 smoke
runs) from `volatile.wait.exit` and `volatile.state`, without re-running
ComputeMesh. Each file before this change is kept beside it as
`observation.v1.json`. The verdict is pass if wait exited with the code
json-output.md gives the job's final state (0 for `succeeded`, 2 for `failed`
or `cancelled`), fail for any other code, and not_observable if wait did not
finish. Nothing else in `runs` changed; `volatile.converted` lists both
conversions. Service files have neither field and were not touched. New runs
write both directly.

| Scenario | Runs | Final state | `wait_exit_code` | `exit-code` |
|---|---|---|---|---|
| publish-restart | 3 | succeeded | 0 | pass |
| worker-kill | 2 | succeeded | 0 | pass |
| worker-stop | 2 | succeeded | 0 | pass |
| stale-partition | 1 | succeeded | 0 | pass |
| cancel-running | 2 | cancelled | 2 | pass |
| cancel-then-worker-kill | 2 | cancelled | 2 | pass |
| worker-loss-bound | 2 | failed | 2 | pass |

No property is checked by the harness alone, so the files carry no
`harness_only` array: every property they report is one the Chronos rc.4
model names.

## Harness errors and superseded runs (kept)

- **`worker-loss-bound` run 1** (harness `eb3e33c`) reported
  `i3-fenced-results=fail`. That was a harness error. The task failed at its
  5th loss and has no stored result, so nothing was there to compare.
  `9a67030` reports it as `not_exercised`. Run 2 is the re-run.
- **`_superseded-service-setup-eb3e33c/`** holds 9 service runs with the first
  service setup, made before the Chronos `rc4` service files existed. They
  used one replica, a second worker joining late, and `--cpus 3` for CM13-04,
  and they reported other measurement names. They are kept, but they are not
  observations of the Chronos files.
- **`_smoke-precommit/`** holds 7 development runs from before the harness was
  committed.

## Pending

- **Linux.** The harness supports `/proc`. No Linux host was available,
  because Docker is broken on this machine, so the `*-unknown-linux-gnu`
  tarballs have not been run. The 1.2.1 observations came from Linux.
- **More runs.** Each batch scenario other than `publish-restart` has 1 or
  2 runs.
