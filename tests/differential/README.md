# Differential harness for Chronos

This directory holds a test harness. It runs scenarios from the Chronos simulation laboratory against **real `cmesh`
processes** on one host, and it writes what it saw as `chronos-observation/1` files. Chronos then compares each file with
what its model of ComputeMesh **1.3.0-rc.3** (`computemesh-1.3.0-rc.3`, pinned to `101532e`) predicted for the same
scenario (`chronos predict`, `chronos compare`; Chronos ADR-0053, milestone E2). It is the 1.2.1 harness of Chronos
ADR-0052 (draft pull request #16, `e95af3f`), ported to read only documented outputs.

Nothing in `src/` is changed or instrumented. The harness observes from outside only:

- `cmesh status|submit|job|cancel|wait ... --json` documents, schema `computemesh.cli/v1`
  ([docs/json-output.md](../../docs/json-output.md)), and their exit codes. A document with any other schema is
  refused, and text output is never parsed;
- the files `cmesh fetch` downloads (it has no `--json` in 1.3);
- a `pid-INDEX-ATTEMPT-PID` file that each task process writes about itself;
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
| `worker_loss_bound` | `worker-loss-bound.json` | new for 1.3: the only worker is killed five times while it runs the one task, and restarted each time |

The Chronos files are those in `rust/differential/1.3.0-rc.3/` of the Chronos repository: the 1.2.1 files with only
`model` changed, so their digests differ from the 1.2.1 harness's.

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

The tests are `#[ignore]`, so `cargo test` and the main CI workflow compile them and run none of them. Together they
take about ten minutes.

## In CI

`.github/workflows/differential.yml` runs them once per scenario on Linux, for a pull request that changes the harness,
`src/`, `Cargo.toml`, `Cargo.lock` or `build.rs`, and on demand (`workflow_dispatch`, with the number of runs as an
input). A failing test fails the job. Whether the job passes or fails, `ci-bundle.sh` completes a bundle, and it is
uploaded as the artifact `differential-RUN_ID-ATTEMPT` and kept for 30 days, or 90 days for a milestone or release
run (a manual run with `milestone` set), subject to the repository's limit. The bundle holds:

- the observation files, the coordinator and worker logs, and the harness's output;
- `environment.json`, with commit SHAs, runner, kernel and toolchain;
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

| Property | How the harness decides it |
|---|---|
| `i3-fenced-results` | **A proxy.** Only tasks with a recorded result count (a task failed by the loss bound never exited, and has none). Every such task's recorded result (the `INDEX ATTEMPT` line in its `stdout_tail`) carries the highest attempt number any of its processes ran under, so a result from an earlier assignment did not replace a later one. The task's `attempts` field is not the reference: it counts finished attempts, while an assignment's number also counts losses. Two assignments with one number cannot be told apart. That happens after a coordinator restart. |
| `i4-unique-leases` | **Not observable.** `computemesh.cli/v1` leaves leases out, so the harness records nothing and Chronos reads `not_observable`. (The 1.2.1 harness read the leases of the recorded results through the library client.) |
| `i6-bounded-counters` | **Partial.** Attempts stay within `max_attempts`. Loss counts are not visible. |
| `i7-no-requeue-after-cancel` | No task process starts after the cancel is acknowledged. |
| `h2-published-matches-record` | Each succeeded task's fetched `out.txt` names its index and its recorded attempt, one per task. |
| `h3-acknowledged-survives-restart` | After the restart, the acknowledged job is there and whole, and the epoch rose. If the job was durable before the kill, its statuses are kept. |
| `h4-no-orphans` | No task process of the killed worker is alive 500 ms after its `SIGKILL`. |

The counts are as follows:

- `runs_started` is the number of task processes, from their `pid-*` files.
- `tasks_run` is the number of distinct indices among those processes.
- `reruns` is `runs_started` minus `tasks_run`.
- `overlapping_tasks` is the number of tasks that had two processes seen alive at once (100 ms sampling).
- `orphaned_runs` is the number of task processes that were alive 500 ms after their worker's kill.
- `restarts` is the number of coordinator restarts.

Each injected fault records `live_task_processes_before`, the task processes alive just before it, which shows
which of two close events came first (a cancel's abort or a worker kill, for example). Times are kept only under `volatile`, and Chronos does not compare them. `volatile` also holds, per run, the job's
`state`, the exit code of `cancel --json`, and the exit code and state of `wait --json` (0 for `succeeded`, 2 for
`failed` or `cancelled`). Chronos compares the `wait` exit code only once its observation format has the `exit-code`
property (ADR-0053, E3).

## What an observation is and is not

An observation is an **implementation test of ComputeMesh on one host**. It is not a production observation, and its
counts are not performance figures. A file whose `system.revision` is the pinned 1.3.0-rc.3 revision
(`101532e42e9cbb011858aa4f836abb805122bd1b`) was built from code whose `src/`, `Cargo.toml`, `Cargo.lock` and
`build.rs` equal that revision's. For any other code (rc.4, for example) the harness writes the current commit instead,
and Chronos refuses to compare that file with an rc.3 prediction. The pin is a campaign research pin, not an acceptance
or release pin. The harness records what happened. Chronos gives the verdicts.
