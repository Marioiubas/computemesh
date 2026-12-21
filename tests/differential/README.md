# Differential harness for Chronos

This directory holds a test harness. It runs scenarios from the Chronos simulation laboratory against **real `cmesh`
processes** on one host, and it writes what it saw as `chronos-observation/2` files. Chronos then compares each file with
what its model of ComputeMesh **1.3.0-rc.3** (`computemesh-1.3.0-rc.3`, pinned to `101532e`) predicted for the same
scenario (`chronos predict`, `chronos compare`; Chronos ADR-0053, milestone E2). It is the 1.2.1 harness of Chronos
ADR-0052 (draft pull request #16, `e95af3f`), ported to read only documented outputs.

Nothing in `src/` is changed or instrumented. The harness observes from outside only:

- `cmesh status|submit|job|cancel|wait|service run|service list|service stop ... --json` documents, schema `computemesh.cli/v1`
  ([docs/json-output.md](../../docs/json-output.md)), and their exit codes. A document with any other schema is
  refused, and text output is never parsed;
- the files `cmesh fetch` downloads (it has no `--json` in 1.3);
- a `pid-INDEX-ATTEMPT-PID` file that each task or replica process writes about itself;
- for services with a health check, a `check-pids` file to which each exec check adds the pid of a process it starts
  in the background;
- the process table, sampled every 100 ms.

The coordinator's log is read only for what it prints at start: the fingerprint, the tokens and the epoch. Each task
prints `INDEX ATTEMPT`, so `job --json --output` shows, in `stdout_tail`, which attempt the recorded result ran under.

## Scenarios

There is one smoke scenario per area. Each is a translation of a Chronos scenario file, and it carries that file's
SHA-256.

| Test | Chronos file | Real fault |
|---|---|---|
| `cancel_running` | `cancel-running.json` | `cancel` from an admin client while four tasks run |
| `worker_kill` | `worker-kill.json` | `SIGKILL` of worker process `n3`, then a restart with its name and state directory |
| `stale_partition` | `stale-partition.json` | a TCP relay in front of `n2` stops forwarding, closing no socket, past the 15 s eviction; then it forwards again |
| `worker_stop` | `worker-stop.json` | `SIGSTOP` of worker process `n3` past the 15 s eviction, then `SIGCONT`. The model has no pause, so it models this as a partition of the worker; unlike a partitioned worker, a frozen one runs no timer of its own. |
| `publish_restart` | `publish-restart.json` | `SIGKILL` of the coordinator process (`--durable-fsync`), then a restart on its state directory and port |
| `cancel_then_worker_kill` | `cancel-then-worker-kill.json` | new for 1.3: `cancel` while four tasks run, then one tick later `SIGKILL` of worker `n3`, and a restart |
| `cancel_then_late_worker_kill` | `cancel-then-late-worker-kill.json` | the guard of E6-1 (Chronos ADR-0055): the same `cancel`, then `SIGKILL` of worker `n3` ten ticks (2.5 s) later, and a restart; h4 stays strict here |
| `worker_loss_bound` | `worker-loss-bound.json` | new for 1.3: the only worker is killed five times while it runs the one task, and restarted each time |
| `replica_crash` | `replica-crash.json` | services (E5): two replicas; `SIGKILL` of replica 0's process group at tick 100 |
| `replica_crash_loop` | `replica-crash-loop.json` | services: one replica whose command exits 1 after 0.5 s, `--max-backoff 30` |
| `replica_unhealthy` | `replica-unhealthy.json` | services: one replica with an exec check every 1 s, threshold 3, start period 2 s; the check fails from tick 100 to tick 200 |
| `replica_worker_kill` | `replica-worker-kill.json` | services: two replicas; `SIGKILL` of worker `n2` at tick 100, a restart at tick 200 |
| `replica_coordinator_restart` | `replica-coordinator-restart.json` | services: two replicas; `SIGKILL` of the coordinator at tick 100, a restart on its state directory at tick 140 |
| `replica_stale_report` | `replica-stale-report.json` | services: two replicas with checks; the relay in front of `n2` stops forwarding at tick 100, the checks fail from ticks 130 and 135, the relay forwards again at tick 170, and the checks pass from tick 300 |
| `service_stop` | `service-stop.json` | services: two replicas with checks; `cmesh service stop` at tick 100, then `cmesh wait` |

The Chronos files are those in `rust/differential/1.3.0-rc.3/` of the Chronos repository. The seven batch files are the
1.2.1 files with only `model` changed, so their digests differ from the 1.2.1 harness's. The seven service files were
added by Chronos ADR-0053's milestone E4.

### Services

A service scenario submits `cmesh service run --json --port --max-backoff S [--health ...] -- COMMAND`. The model's
default `max_backoff` is 60 s and `cmesh`'s is 300 s, so the harness always passes the scenario's value. The replica
command records its `pid-INDEX-ATTEMPT-PID` file (each run of a replica has its own `CMESH_ATTEMPT`) and then sleeps, or,
in `replica_crash_loop`, exits with code 1 after 0.5 s. The model's scheduled probe outcomes become a file: the exec
check is

```sh
sh -c 'echo $$ >> MARKERS/check-pids; exec sleep 300' & test ! -e MARKERS/fail-$CMESH_TASK_INDEX
```

so it fails while the harness keeps `fail-INDEX`, and each check leaves a background `sleep 300` that ComputeMesh must
end with the check (CM13-01). ADR-0053 §4.4 named a `tcp` check against a replica that closes its port for
`replica_unhealthy`; a file gives the model's probe schedule exactly and needs no server, so the harness uses it, and
the tcp form is not exercised.

A service never finishes, so a service run lasts until its horizon. All the while the harness reads `cmesh job ID
--json` every 250 ms and `cmesh service list --json` every second. A stopped service is then waited for with `cmesh wait
ID --json`; a running one is not, and its exit code is recorded as null.

Workers join one at a time, in the scenario's order (`n2`, `n3`, …), and the observation records that order. The
coordinator numbers workers as they join and gives a tied placement to the lowest number, so the join order decides
which worker gets an extra task. The model's workers join in that order.

The time mapping is 1 tick = 250 ms of wall-clock time, counted from the moment every worker is connected. ComputeMesh
runs with its default timings: a 3 s heartbeat and a 15 s eviction. Task lengths are spread over the scenario's tick
range by index, the same in every run.

## Running

```sh
cargo build --release
CHRONOS_OBSERVATION_DIR=/some/dir cargo test --release --test differential -- --ignored --test-threads 1
```

The tests are `#[ignore]`, so `cargo test` and the main CI workflow compile them and run none of them. The batch
scenarios together take about ten minutes; the service scenarios last until their horizons, about twenty minutes in
all. `--exact NAME` runs one.

## In CI

`.github/workflows/differential.yml` runs each scenario as its own job on Linux, for a pull request that changes the
harness, `src/`, `Cargo.toml`, `Cargo.lock` or `build.rs`, and on demand (`workflow_dispatch`, with the number of runs
and `milestone` as inputs). A manual run needs the workflow on the default branch, so on a pull request the head
commit's trailers set the same: `Differential-Runs: N` (1 to 20; default 1) and `Differential-Milestone: true`. A
failing test fails its job, and the other jobs still run. Whether a job passes or fails, `ci-bundle.sh` completes its
bundle, and it is uploaded as the artifact `differential-RUN_ID-ATTEMPT-TEST` and kept for 30 days, or 90 days for a
milestone or release run, subject to the repository's limit. The bundle holds:

- the observation files, the coordinator and worker logs, and the harness's output;
- `environment.json`, with commit SHAs, the test, runs per scenario, retention, runner, kernel and toolchain;
- `REPRODUCE.md`;
- `SHA256SUMS`, over every other file.

Its `README.md` says which items do not apply to a real run. There is no seed, and no regression contract exists yet.

Environment variables:

- `CHRONOS_RUNS=N` repeats each scenario N times.
- `CHRONOS_KEEP_LOGS=1` keeps the coordinator and worker logs next to the observations.

The tests need Linux. They read `/proc` to tell a live process from a zombie, and to recognise leftover task processes
before killing them.

## What each property means here

The harness reports only what it can see. Every property it leaves out reads as `not_observable` in Chronos.

### Batch scenarios

| Property | How the harness decides it |
|---|---|
| `i3-fenced-results` | **A proxy.** Only tasks with a recorded result count (a task failed by the loss bound never exited, and has none). Every such task's recorded result (the `INDEX ATTEMPT` line in its `stdout_tail`) carries the highest attempt number any of its processes ran under, so a result from an earlier assignment did not replace a later one. The task's `attempts` field is not the reference: it counts finished attempts, while an assignment's number also counts losses. Two assignments with one number cannot be told apart. That happens after a coordinator restart. |
| `i4-unique-leases` | **Not observable.** `computemesh.cli/v1` leaves leases out, so the harness records nothing and Chronos reads `not_observable`. (The 1.2.1 harness read the leases of the recorded results through the library client.) |
| `i6-bounded-counters` | **Partial.** Attempts stay within `max_attempts`. Loss counts are not visible. |
| `i7-no-requeue-after-cancel` | No task process starts after the cancel is acknowledged. |
| `h2-published-matches-record` | Each succeeded task's fetched `out.txt` names its index and its recorded attempt, one per task. |
| `h3-acknowledged-survives-restart` | After the restart, the acknowledged job is there and whole, and the epoch rose. If the job was durable before the kill, its statuses are kept. |
| `h4-no-orphans` | No task process of the killed worker is alive 500 ms after its `SIGKILL`. |

### Service scenarios

A run of a replica *ends by a loss* when its life meets a loss window: from a worker or coordinator kill to 5 s after
the worker's restart (30 s after the coordinator's), or from a partition to 20 s after the heal. Any other end is an
exit.

| Property | How the harness decides it |
|---|---|
| `s1-replicas-stay-up` | No `job --json` sample shows a replica `succeeded` or `failed`, or `cancelled` before the stop, and no replica stays `pending` longer than `--max-backoff` + 3.75 s + 3 s while the coordinator answers. It is `not_exercised` unless a replica process ended during the run, a replica was placed again (a killed worker's replicas can outlive it), or the coordinator was restarted, as in the model (Chronos ADR-0054). |
| `s2-restart-backoff` | For each pair of consecutive runs of a replica whose first run ended by an exit: the second run's pid file is written no sooner than the backoff − 0.3 s after the first run's last sample, and no later than the backoff + 3.75 s (the restart sweep) + 1.5 s. The backoff follows `docs/services.md` and `scheduler.rs`: 1 s after a run of 60 s or more or a first quick exit, then doubling, up to `--max-backoff`; a loss leaves the streak alone. A replica's pairs after one that meets a loss window are not judged until a run of 60 s or more resets the streak, because an exit inside the window still counts for the coordinator. `not_exercised` when no pair qualifies. |
| `s3-endpoints-ready` | In every `job --json` sample the job's `endpoints` are exactly the `endpoint`s of its `running` replicas whose `replica` is `ready`, and in every `service list --json` sample `ready` equals the number of `endpoints`. |
| `s4-fenced-reports` | **Not observable**: leases are not exposed. |
| `s5-health-kills` | With a health check only, and only for runs no loss window meets: a run ends only while its check fails (or within 1.5 s after), no sooner than threshold − 1 intervals after its failures can count (the later of the failure's start and the run's start plus the start period), and a run in a failing window long enough is killed within threshold intervals + 2.5 s. A replica is `unhealthy` only while its check fails or within 2 s after. |
| `s6-cancel-stops-service` | After `service stop` is acknowledged: no replica process starts, every one is gone within 10 s, every sample's `endpoints` is empty, every replica ends `cancelled`, and 5 s later `service list` no longer shows the service. |
| `s8-restarts-counted` | The final `restarts` equals the number of times a replica stopped and had to run again: every run but each replica's last, and the last if it ended before the horizon and not by the stop. |
| `i7-no-requeue-after-cancel` | No replica process starts after the stop is acknowledged. |
| `h3-acknowledged-survives-restart` | After the coordinator restart `job --json` still shows the service with all its replicas, and the epoch rose. |
| `h4-no-orphans` | No replica process of the killed worker is alive 500 ms after its `SIGKILL`. |

`chronos-observation/2` adds, per run, `exit_codes` (each job's `cmesh wait --json` exit code, or null when the job had
not finished or was not waited for) and `harness_only`, the properties the model does not check, each with the
documentation it is held to. There is one, for services with a health check:

| Harness-only property | Documented as | How the harness decides it |
|---|---|---|
| `s7-exec-check-tree` | CHANGELOG.md 1.3.0 (CM13-01): an exec health check's whole process tree is ended when the check exits or is abandoned | No `sleep 300` started by a check is seen alive more than 2 s after the harness first saw its pid. |

Chronos gives a harness-only property the verdict `not_modelled` and lists a failure among `harness_only_failures`.

The counts are as follows:

- `runs_started` is the number of task processes, from their `pid-*` files.
- `tasks_run` is the number of distinct indices among those processes.
- `reruns` is `runs_started` minus `tasks_run`.
- `overlapping_tasks` is the number of tasks that had two processes seen alive at once (100 ms sampling).
- `orphaned_runs` is the number of task processes that were alive 500 ms after their worker's kill.
- `restarts` is the number of coordinator restarts.
- For services, `services` is 1, `replica_runs` equals `runs_started`, `replica_restarts` is the number of times a replica
  stopped and had to run again (as for `s8`), `reported_restarts` is the final `restarts` of `job --json`, and
  `health_kills` is the number of runs that ended in a failing window. It is reported only when no loss window exists,
  because a loss makes some ends ambiguous.

Each injected fault records `live_task_processes_before`, the task processes alive just before it, which shows
which of two close events came first (a cancel's abort or a worker kill, for example). Times are kept only under `volatile`, and Chronos does not compare them. `volatile` also holds, per run, the job's
`state`, the exit code of `cancel --json`, and the exit code and state of `wait --json` (0 for `succeeded`, 2 for
`failed` or `cancelled`). For services it holds every replica run, the loss and failing windows, each `s2` pair with its
expected wait and measured gap, the first violations of each property, and the final `job --json`. Chronos compares the
`wait` exit code through `exit_codes` (ADR-0053, E3).

## What an observation is and is not

An observation is an **implementation test of ComputeMesh on one host**. It is not a production observation, and its
counts are not performance figures. A file whose `system.revision` is the pinned 1.3.0-rc.3 revision
(`101532e42e9cbb011858aa4f836abb805122bd1b`) was built from code whose `src/`, `Cargo.toml`, `Cargo.lock` and
`build.rs` equal that revision's. For any other code (rc.4, for example) the harness writes the current commit instead,
and Chronos refuses to compare that file with an rc.3 prediction. The pin is a campaign research pin, not an acceptance
or release pin. The harness records what happened. Chronos gives the verdicts.
