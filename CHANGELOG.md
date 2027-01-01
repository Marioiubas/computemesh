# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html): within
1.x the CLI, the wire protocol (see [docs/protocol.md](docs/protocol.md)) and
the failure semantics only change in backward-compatible ways.

## [Unreleased]

## [1.7.0] - 2027-01-01

One new feature, in the coordinator: large new input files go to two workers
at a time. It is on by default. Only the coordinator needs the new version.
The wire protocol version, the database schema and the fields of the `--json`
output are the same as in 1.6.3, so it works with 1.3 to 1.6.3 clients and
workers, and a coordinator can go back to 1.6.3 (without `--input-workers`,
which 1.6.3 does not know).

### Added

- **Large new input files go to two workers at a time**, so the first tasks of
  a job start sooner and the last ones usually hardly later. Until now all
  workers downloaded at once, shared the coordinator's link and waited until
  the end. If two workers do not fill the link, the coordinator notices and
  lets more in. That takes a moment, so on a link with room for all workers
  the last ones start a few seconds later than before. Tasks with `--timeout`
  never wait, and neither do services with a health check while they start. A
  worker with a slow connection does not hold up the others for long, and
  files under 8 MiB are sent at once as before.
  `cmesh coordinator --input-workers N` changes the number; 0 turns it off.
  Only the coordinator needs the new version. See
  [docs/TRANSFER_PROTOCOL.md](docs/TRANSFER_PROTOCOL.md#two-workers-at-a-time).

## [1.6.3] - 2026-12-31

A patch release with one bug fix, for Linux. It is in the coordinator, the
workers and the clients, so upgrade all of them on Linux, in any order. On
macOS and Windows nothing changes. The wire protocol version, the database
schema and the fields of the `--json` output are the same, so it works with
1.3 to 1.6.2 machines, and a coordinator can go back to 1.6.2.

### Fixed

- **On Linux, a lost connection no longer ends `cmesh`.** Every `cmesh`
  program could end without a message when it wrote to a connection that the
  other side had just closed. A worker that was sending while its coordinator
  went away did not reconnect, the processes of its tasks went on running and
  their workspaces stayed behind. The coordinator could end the same way when
  a client left before it had its answers. A closed connection is now an
  ordinary error: the worker reconnects and the coordinator goes on.
  `cmesh status | head` still stops quietly. This happened in every version
  since 1.1.0. macOS and Windows were not affected. Each program needs 1.6.3
  itself: a new coordinator does not protect an older worker.

### Tests

- `tests/closed_connections.rs`: both ends of a connection, the coordinator
  and a worker, each with a peer that closes it while they write.
- `tests/soak.rs` says which program ended by itself, and how.
- Two tests that failed now and then no longer depend on timing:
  `tests/backup.rs` waits until a coordinator has closed its database before
  it copies the files, and `tests/crash_consistency.rs` waits until the space
  of a deleted file is back before it goes on.

### Documentation

- **Which Sandbox versions work with `--isolation broker`**, tested on Linux
  and macOS ([platforms.md](docs/platforms.md#which-sandbox-versions-work)).
  The table also corrects one limit: processes that keep running after
  `brokerd` dies are a matter of macOS with Sandbox before `6fefcac`, not of
  Linux or of newer versions.

## [1.6.2] - 2026-12-28

A patch release with one bug fix. It is in the worker, so upgrade the
workers; the coordinator and the clients can follow whenever you like. The
wire protocol version, the database schema and the fields of the `--json`
output are the same, so it works with 1.3 to 1.6.1 machines, and a
coordinator can go back to 1.6.1.

### Fixed

- **A task that is stopped keeps what it printed.** The output of a task
  that hit its `--timeout` was thrown away, although it often shows where the
  task got stuck. The last 8 KiB of stdout and stderr are now kept, as for
  any other failed task: `cmesh job <id> --failed --output`. The same goes
  for a cancelled task (`cmesh job <id> --output`) and for a service replica
  that is restarted because its health check failed. A program that holds
  its output back until it ends, such as Python without `-u`, still loses
  what it had not written yet. Needs 1.6.2 on the worker only. A 1.6.2
  coordinator also counts the output of cancelled tasks toward the 64 MiB a
  job may store.

## [1.6.1] - 2026-12-27

A patch release with four bug fixes. Three are in the coordinator and one is
in the worker, so upgrade both, in any order; clients can follow whenever you
like. The wire protocol version, the database schema and the fields of the
`--json` output are the same, so it works with 1.3 to 1.6.0 machines, and a
coordinator can go back to 1.6.0.

### Fixed

- **A coordinator starts although its database is locked for a moment.**
  When another program, such as `sqlite3`, held the write lock at that
  instant, the start failed at once with `database is locked`. It was meant
  to wait up to 5 seconds, and now does. Nothing was lost: starting it again
  worked.
- **A service that waits for a 1.3 worker says so.** With only older workers
  connected, the reason was `no single connected worker has all of: 1 cpus`.
  It is now `needs service support: no connected worker runs ComputeMesh 1.3
  or newer`. Such a service was never started on an older worker, and still
  is not.
- **`cmesh token revoke` counts every worker it disconnected.** When a
  worker reported a result at the very moment its token was revoked, the
  command said `0 worker session(s) disconnected`. The worker was
  disconnected all the same.
- **No task directory stays behind on a worker.** A task that ended in
  the instant it started, say because the coordinator was killed right after
  assigning it, could leave its `workspaces/job-<J>` directory behind until
  the worker was started again. Needs 1.6.1 on the worker; the other fixes
  need it on the coordinator.

### Tests

- `tests/soak.rs`: hundreds of jobs of different kinds while the coordinator
  and the workers are killed and frozen at random. It checks what clients
  were told, how every job ended and every byte of its outputs. `cargo test`
  runs a short version; for the long one see the top of the file.
- `scripts/test-versions.py`: this version together with the last release of
  every 1.x since 1.1, in every mix of coordinator, worker and client, and
  upgrades and downgrades of one state directory. CI runs it for every
  change.

## [1.6.0] - 2026-12-26

This release tells you why a queued job waits and what each task used. It
changes no behaviour: which task runs where, and when, is as before. Upgrade
in any order, but both additions need the new version on more than one
machine, see below. The wire protocol version and the database schema are the
same and the `--json` output only gains fields, so it works with 1.3 to 1.5.1
machines, and a coordinator can go back to 1.5.1. Work that was planned for
1.6 until now (vLLM and MLX runtimes, reattach, the HTTP API) is planned for
a later release.

### Added

- **A queued job says why it waits.** Until now `cmesh status`, `cmesh job`
  and `cmesh wait` gave a reason only when no connected worker could ever run
  a job. A job that waited for busy machines said nothing. Now a `queued: …`
  line tells what it waits for: which jobs use the slots, how many slots are
  free on one machine when a task needs several, reserved memory or GPUs,
  services that hold what it needs, a retry waiting for another machine, and
  which older jobs are served first. Which task runs where and when is
  unchanged. Needs 1.6 on the coordinator and the client.
- `wait_reasons` in the `--json` output (jobs and services) and in the
  protocol's `JobView`. It is a new optional field: `state` and
  `blocked_reasons` mean what they did, so a waiting job is still `pending`,
  not `blocked`.
- **`cmesh job` shows what each task used:** its CPU time and the most memory
  all its processes held at one time, for example `cpu 3.2s  mem 315 MiB`.
  `--cpus` and `--mem` are reservations that nothing checks, so until now
  there was no way to see whether they fit. These are measurements only:
  nothing is limited, and which task runs where is unchanged. Needs 1.6 on
  the worker, the coordinator and the client. Not for broker tasks. What the
  numbers cover: [platforms.md](docs/platforms.md#what-a-task-used).
- `cpu_ms` and `peak_mem_mb` in the `--json` output of tasks, and an optional
  `usage` in the protocol's `TaskResult`.

## [1.5.1] - 2026-12-25

A patch release: with a full disk on the coordinator, finished tasks now wait
for space instead of failing. Upgrade the coordinator **and** the workers to
get this fix, in any order; clients can follow whenever you like. The wire
protocol version, the database schema and the `--json` output are the same,
so it works with 1.3 to 1.5.0 machines, and a coordinator can go back to
1.5.0.

### Fixed

- **A full disk on the coordinator no longer uses up a task's attempts.** A
  task whose outputs did not fit was retried at once, so it could fail for
  good within seconds although it had run fine. Now the worker keeps the
  finished outputs and uploads them once there is space. The task does not
  run again, and the wait does not count against `--timeout`. It holds its
  slot meanwhile, `cmesh job`, `status` and `wait` say what it waits for, and
  `cmesh cancel` ends it. Needs 1.5.1 on the coordinator **and** the worker;
  with an older one on either side it fails as before.
- With a full disk, the coordinator still hands out stored inputs and
  outputs. Before, tasks with inputs failed to start and `cmesh fetch`
  failed, because each read also updated the time of last use.
- An output that did not fit no longer leaves a partial or unrecorded file
  behind that takes up the space that is missing.

### Documentation

- [Backup and restore](docs/backup.md): scripts for the coordinator's state,
  also while it runs, and what an older backup brings back. The tests run
  these scripts.
- [Dispatch latency](docs/benchmarks.md#dispatch-latency-benchesdispatchrs):
  how long a task that could run waits until a worker has it. On two quiet
  Linux machines the median was about 0.1 ms and p99 below 0.5 ms.
  `cargo bench --bench dispatch` measures it.

## [1.5.0] - 2026-12-25

This release keeps saved jobs complete when storage fails, retries failed
tasks on another machine, and adds `cmesh fetch --flatten` and `.deb`
packages. The fixes are in the coordinator, so upgrade that first; workers
and clients can follow in any order. The wire protocol version, the database
schema and the `--json` output are the same, so it works with 1.3 and 1.4
machines, and a coordinator can go back to 1.4.1. Work planned for 1.5 until
now (vLLM and MLX runtimes, reattach, the HTTP API) is planned for 1.6.

**When upgrading:** stop the old coordinator before you start the new one.
The new check for a second coordinator on the same state directory cannot
see one that is 1.4.1 or older.

### Added

- **`cmesh fetch --flatten`** writes every output to `DIR/<file name>`,
  without the task index and the directories of its path, so a render gives
  `out/frame_0001.png`, `out/frame_0002.png`, … If two outputs have the
  same file name, it lists them and fetches nothing; with `--force` it keeps
  the one from the highest task index and says how many it left out. The
  default layout is unchanged, and any coordinator with artifacts (1.1 or
  newer) works. (#3)
- **`.deb` packages** for x86_64 and arm64, attached to each release and
  built from its archives, byte for byte reproducible. They install `cmesh`
  and a systemd unit, `cmesh-worker`, that runs the worker as its own user
  `computemesh` once `/etc/computemesh/worker.env` exists. See
  [docs/packaging.md](docs/packaging.md). (#5)
- **Homebrew:** `brew install Marioiubas/tap/computemesh` installs the release
  binary on macOS and Linux. `scripts/homebrew_formula.py` writes the formula
  from a release's `SHA256SUMS`. (#5)
- **Example:** [examples/ffmpeg-transcode](examples/ffmpeg-transcode/)
  transcodes a folder of clips, one per task, and checks each result against
  its source. (#4)

### Changed

- **A failed task is retried on another machine.** It used to go to whichever
  worker had the most free slots, which was often the one that had just
  failed it: with one healthy worker and one that lacked a tool, 88 of 100
  tasks used up their three attempts and failed. A retry now avoids the
  workers that task failed on, and waits if the others are busy and one of
  them could take it. If none can be placed for 10 minutes, one goes back
  to a worker it failed on. A job whose command fails everywhere still fails
  after `--attempts` attempts, but can take longer to do so if the other
  workers are busy.
- `cmesh coordinator --heartbeat-timeout` below 5 is raised to 5, with a
  warning. Workers send a heartbeat every 3 seconds, so 1 or 2 dropped
  healthy workers until their tasks failed.

### Fixed

- **A job reported as saved could lose a result.** If a task's result could
  not be saved (disk full, database locked) and storage then recovered, the
  job was still reported `durable` and `cmesh wait` exited 0. After a
  coordinator restart that task ran again, and the job could end as failed.
  The coordinator now keeps what it could not save and tries again until it
  can, and never saves a job's finish before all its results. No restart is
  needed after storage recovers. A job left incomplete like this by an older
  version runs its missing tasks again before it counts as finished.
- **`durable` now waits until every output can be fetched.** A `cmesh fetch`
  right after `cmesh wait` could fail with `not authorized` if an earlier
  task had many outputs, and a failed publication was never tried again.
- **Two coordinators on one state directory.** The second one is refused
  before it changes anything. It used to delete uploads of the first even if
  it could not start, and on another port both ran the same jobs.
- Cancelling a job again after a cancel that could not be saved now makes it
  and the jobs that depend on it `durable`, so `cmesh wait` returns.
- A `--request-id` is free again even if deleting its old job failed at first.
- A worker leaves a silent coordinator after 20 seconds, not up to 23.
- The coordinator's restart counter is always flushed to disk, so leases stay
  unique after a power loss without `--durable-fsync` too.

## [1.4.1] - 2026-12-23

A bug-fix release for coordinators: it changes what happens after a cancel
that storage could not save. Only the coordinator needs the upgrade. The
wire protocol version, the database schema and the `--json` output are the
same, so it works with 1.3 and 1.4 clients and workers, and a coordinator
can go back to 1.4.0.

**Before upgrading:** if a `cancel` reported `accepted but not persisted`,
cancel that job again to keep it stopped. Otherwise the new version runs the
tasks that cancel had stopped, unless the job has finished since.

### Fixed

- **A cancel that could not be saved no longer survives a restart in part.**
  If storage refused writes while a job was cancelled, `cmesh cancel` said
  `accepted but not persisted`, as documented, but once storage worked again
  the tasks that had been running were saved as cancelled. After a
  coordinator restart the job was back without them: a service had fewer
  replicas or none, and a batch job finished with tasks missing. They now
  run again, and a service replica that had started counts a restart. This
  also repairs jobs left like that by 1.4.0 or earlier, at the first start
  of the new version, unless they have finished since. (#42, #43)

## [1.4.0] - 2026-12-22

A small release: it shows how a job is isolated and helps keep credentials
out of jobs. Upgrading from 1.3.0 needs no other changes. The wire protocol
version, the database schema and existing `--json` fields are the same, so
1.3 and 1.4 machines work together, and a coordinator can go back to 1.3.0.
Work planned for 1.4 until now (vLLM and MLX runtimes, reattach, the HTTP
API) is planned for 1.5.

### Added

- **A job's isolation is visible.** `cmesh job` prints `isolation: native`,
  or `isolation: broker` with the policy digest. `cmesh status` marks broker
  jobs, and every job in `--json` output has `isolation` and
  `broker_policy`. Before, no output told a sandboxed job from a native one
  (broker acceptance O-3). A 1.3.0 or older coordinator does not report it:
  the client then shows `unknown` (`null` in JSON), never a guess.
- **`cmesh worker --env-allow NAME,...`** limits which of the worker's own
  environment variables its tasks inherit (#10). Without it nothing changes:
  tasks inherit everything except `CMESH_*`.
- **`--refuse-secret-env`** (or `CMESH_REFUSE_SECRET_ENV=1`) makes `cmesh
  submit` and `cmesh service run` refuse `--env` names that look like
  secrets, with exit 2 and before anything is sent. `--allow-secret-env
  NAME` accepts one (#10).
- **A documented rule for keys**: ComputeMesh is not a key holder. See [keys
  and credentials](docs/security-model.md#keys-and-credentials) (#10).

### Changed

- **Secret-looking `--env` names are warned about** on stderr, such as
  `AWS_SECRET_ACCESS_KEY` or `GH_TOKEN`; the job is still submitted (#10).
- **Misplaced options are warned about.** `cmesh submit ./tool.sh --timeout
  60` passes `--timeout 60` to `tool.sh`; that is unchanged, but `cmesh
  submit` and `cmesh service run` now say so on stderr (broker acceptance
  O-2). `--` before the command silences the warning. Only long options are
  checked. Isolation options there are still refused.
- `serde`, `serde_core` and `serde_derive` move from 1.0.229 to 1.0.230 in
  `Cargo.lock`. 1.0.229 was yanked from crates.io on 2026-12-08, so
  installing 1.3.0 with `cargo install` prints a warning. No ComputeMesh
  behaviour changes.

## [1.3.0] - 2026-12-22

### Security

- **SQLite 3.54.1 (RUSTSEC-2026-0459 / CVE-2026-119375).**
  - The bundled SQLite moves from 3.50.2 to 3.54.1 (rusqlite 0.41,
    libsqlite3-sys 0.39).
  - Before 3.54.0, opening a database together with a crafted `-wal` file
    whose page size differs from the database's could return leftover
    process memory.
  - ComputeMesh opens only its own `state.db` and artifact `index.db`, in
    WAL mode, in state directories created `0700`. Reaching the flaw needs
    write access to those directories.
  - Also fixed for 1.2.x in 1.2.3.

### Changed

- **Minimum supported Rust is now 1.89** (was 1.88), required by rusqlite
  0.41. Pre-built binaries are unaffected; building from source needs Rust
  1.89 or newer.

- **`cmesh wait` and `submit --wait` exit 2 for a job a user cancelled**
  (and for a stopped service), not 0. Exit 0 now means every task
  succeeded, so scripts and evidence recorders no longer count cancelled
  work as a success. Jobs the coordinator cancelled (a dependency failed)
  already exited 2. (Also in 1.2.2.)
- **Database schema 4: no downgrade to 1.2.** The schema has no new tables;
  the version bump makes 1.0-1.2 refuse a 1.3 database instead of replaying
  broker jobs as native ones. Back up the state directory before upgrading
  if you may need to roll back.
- **Task workspaces are created `0700`** whatever the worker's umask.

### Added

- **Services** ([docs/services.md](docs/services.md)): `cmesh service
  run|list|stop`.
  - Replicas are long-running processes. When one exits it is started again,
    with exponential backoff, until the service is stopped.
  - Each replica can get a free port (`--port`), which gives it an endpoint
    (`worker:port`).
  - Health checks (`--health http:/path|tcp|exec:<command>`) control whether
    a replica is listed as an endpoint, and restart a replica that keeps
    failing.
  - An exec health check's whole process tree is ended when the check exits
    or is abandoned: on a check timeout, a service stop, a replica exit, a
    worker shutdown or a lost connection. In 1.3.0-rc.1 and rc.2 only the
    check's shell was killed, so processes it started kept running (CM13-01).
    This is process-tree cleanup, not isolation; see
    [failure semantics](docs/failure-semantics.md#exec-health-checks-13-services).
  - A service's `restarts` counts every restart of its replicas: every exit,
    every lost worker, and every coordinator restart that finds a replica
    running, each counted when it becomes due (see the CM13-04 entries below
    and failure semantics). Up
    to 1.3.0-rc.3 it counted only the replicas' own exits. A replica's start
    is now persisted, so a coordinator restart can be counted; batch starts
    are still not persisted. For a replica, a task's `attempts` counts its
    exits, whatever the exit code. Found by the Chronos differential campaign
    (D-1, D-2).
  - A service replica starts only after its start record has committed
    (CM13-04, found by the independent review of 1.3.0-rc.4). In rc.4 the
    record was only queued, so a coordinator crash before the commit lost
    the restart: two starts, `restarts` 0. A replica whose service is
    stopped, whose worker is lost, or which is dispatched again meanwhile is
    not started; a failed commit starts nothing and is retried after 1 s.
    Batch starts are unchanged. See
    [failure semantics](docs/failure-semantics.md#service-replica-starts-and-restarts-13-services).
  - A worker lost before it was sent a replica's start no longer counts a
    restart (CM13-05, found by the Chronos model of 1.3.0-rc.5). rc.5 counted
    it, so `restarts` could exceed the documented bound when a worker was
    lost while a start record was committing.
  - A service replica attempt whose process never started (no free port,
    workspace or inputs, a failed spawn, a broker refusal) is retried with
    backoff but no longer counts as a restart (CM13-06, found by the
    independent verification of 1.3.0-rc.6). Workers report it in the new
    optional `TaskResult.started` field; results without it (older
    workers) count as before.
  - The `restarts` docs now say when a restart is counted: when it becomes
    due (an exit, a lost worker, a coordinator restart), not when the
    replica starts again. While a replica waits for its next start, or if
    the service is stopped before it, that replica counts one more than its
    starts minus one; a service's total is the sum over its replicas (found by the independent verification of 1.3.0-rc.7; the
    behaviour is unchanged since 1.3.0-rc.4).
  - Replicas use the same placement and resource reservations as tasks:
    `--cpus`, `--mem`, `--gpus`, `--vram`, `--require` and `--input`.
- **Runtime adapters:** `--runtime llama.cpp --model FILE.gguf` serves a model
  with `llama-server`. The model is shipped to the worker, and readiness comes
  from `/health`.
- **JSON output** ([docs/json-output.md](docs/json-output.md)): `--json` on
  `status`, `job`, `wait`, `submit`, `cancel`, `service run|list|stop` and
  `doctor` prints one `computemesh.cli/v1` document on stdout. The schema is
  versioned apart from the wire protocol and only grows compatibly within
  `v1`. Jobs carry a one-word `state` (`pending`, `blocked`, `running`,
  `succeeded`, `failed`, `cancelled`). Failures print a `kind: "error"`
  document and exit 1; `wait`/`submit --wait` keep exit code 2 for a failed
  job.

  - **IntelligenceOS** reads this format only from its `cmesh-json-v1`
    adapter (IntelligenceOS PR #16), which refuses the unversioned JSON of
    1.2.x. The two land together: upgrade ComputeMesh to 1.3.0 first or at
    the same time. The adapter also changes `intelos mesh` exit codes; see
    its migration notes.
- **`cmesh doctor`** checks a machine's setup: CPU, memory, GPUs, model
  runtimes on the `PATH`, the worker state directory's permissions and
  whether a worker's tasks could read a coordinator's credentials. With
  `-c`/`-f` it also tests the TLS connection and the fingerprint, and with an
  admin token it lists the coordinator's features. Exits 1 if a check
  failed.
- **Hardware details.** Workers report their CPU model and, for NVIDIA GPUs,
  the uuid, driver version and compute capability (`nvidia-smi`; drivers too
  old for `compute_cap` fall back to the 1.2 query). `cmesh status
  --hardware` shows them, and so does the worker's start-up banner.
- **Runtime tags.** A worker tags itself `llama.cpp`, `vllm` or `mlx` for each
  of `llama-server`, `vllm` and `mlx_lm.server` on its `PATH`, and
  `--runtime llama.cpp` services require the `llama.cpp` tag, so replicas
  are no longer sent to workers that cannot start them.
- Protocol:
  - informational `NodeInfo.cpu_model` and `GpuInfo.uuid`, `driver` and
    `compute_capability` (no feature string; older peers ignore or omit them)
  - a `services` feature
  - `JobSpec.service`
  - `TaskSpec.service`
  - the `ReplicaStatus` message
  - the `JobView.service`, `JobView.endpoints` and `JobView.restarts` fields
  - the `TaskView.replica` and `TaskView.endpoint` fields

  Older clients, coordinators and workers are unaffected.
- **Execution backends (`isolation` feature).** `cmesh submit --isolation
  broker --broker-policy sha256:… [--broker-network ID]...
  [--broker-credential NAME]... [--broker-mcp NAME]...` runs a job's tasks
  through Sandbox's `broker exec` (contract `broker.exec/v1`): an OS
  sandbox whose only way out is the broker's proxy, with credentials
  injected by the broker, under the worker host's broker policy, which the
  job names by digest and can only narrow. `cmesh worker --broker PATH`
  probes the broker at start (refusing to start if it is unusable) and
  reports its policy digest; `cmesh workers` shows it. A broker job is
  placed only on a worker serving its digest, waits otherwise, and never
  runs natively. Broker jobs cannot reserve GPUs, cannot set `--cwd`, and
  need a 1.3 coordinator (the CLI and the `Client` library both refuse to
  send one to an older coordinator). A broker job whose request the broker
  would always refuse (a command over 4096 bytes, more than 124 environment
  variables, environment names outside `[A-Za-z0-9_]` or that look like
  secrets) is refused at submit. A broker task without `--timeout` is ended
  after 24 hours. `--broker` refuses to start when the worker's workspaces
  directory is group- or world-writable or inside a git repository, and the
  worker re-probes the broker on every reconnect. See
  [ADR 0003](docs/decisions/0003-execution-backends.md).

### Fixed

- **Broker grants without a policy no longer run the job natively.**
  `cmesh submit --broker-network/--broker-credential/--broker-mcp` without
  `--broker-policy` dropped the grants and ran the job natively with the
  worker user's rights. The CLI now refuses them (exit 2). Found by the
  independent broker acceptance of 1.3.0-rc.9 (F-1).
- **Isolation options after the command no longer run the job natively.**
  In `cmesh submit ./tool.sh --isolation broker --broker-policy …` the
  options became arguments of `tool.sh` and the job ran natively, without a
  warning. `cmesh submit` and `cmesh service run` now refuse `--isolation`
  and the `--broker-*` options after the command (exit 2). A command with
  such an option of its own (`docker run --isolation …`) needs `--` before
  it; commands already written after `--` are unaffected. Found by the
  independent broker acceptance of 1.3.0-rc.10 (F-6).
- **`cmesh service list` counts ready replicas, not endpoints.** A service
  without `--port` showed `ready: 0` while serving. `JobView` gains a
  compatible `ready` count; against an older coordinator the client falls
  back to the endpoints (O-1 of the rc.9 Windows verification).
- A blocked broker job's reason pointed to `cmesh workers`, which does not
  exist; it now points to `cmesh status`.
- Documented what the broker sandbox does not confine (reads outside the
  workspace, Sandbox's environment baseline, processes outliving a killed
  `brokerd`): see [platforms](docs/platforms.md#what-the-broker-sandbox-does-not-do)
  (F-2 to F-5 of the same acceptance). 1.3.0-rc.10 advised denying reads of
  the worker's whole state directory, which breaks every broker task on that
  worker; deny its `artifacts` directory instead (D-1). Clients must be
  upgraded too: an older `cmesh` still drops these options.

- Windows workers report their memory (`GlobalMemoryStatusEx`) instead of 0,
  so jobs that reserve memory can run on them without `--memory`.

## [1.2.3] - 2026-12-20

Maintenance and security release on the 1.2 line (branch `release-1.2.3`),
replacing the unpublished 1.2.2 candidate. It is 1.2.2's fix below plus
bundled SQLite 3.54.1 (RUSTSEC-2026-0459). Its MSRV is 1.89. Schema 3 is
unchanged, so 1.2.1 can still open its databases. Everything in it is also
in 1.3, which was reconciled with the `v1.2.3` tag (`62fbc19`) in
1.3.0-rc.2.

## [1.2.2] - never released

### Fixed

- **`cmesh wait` and `submit --wait` exit 2 for a job a user cancelled.**
  - **Before:** they exited 0, so a script or an evidence recorder counted
    cancelled work as a success. Found by Noetform's Alpha 001 acceptance
    case `cancelled-workload-released-1.2.1`.
  - **Now:** exit 0 means every task succeeded. Each of these exits 2:
    - a failed task;
    - a `cmesh cancel`;
    - a coordinator cancel (a dependency did not succeed).

Held back because it still bundled the affected SQLite 3.50.2, and replaced
by 1.2.3.

## [1.2.1] - 2026-12-08

**Security fixes.** No protocol or database changes; 1.2.0 workers, clients
and databases work unchanged.

### Security

- **A worker can no longer claim the whole queue.** Workers report their
  own capacity, and the coordinator only required at least one slot, so a
  single worker token (shared or per-worker) claiming billions of slots was
  handed every queued task. The coordinator now caps each worker session's
  claimed slots at `--max-worker-slots` (default and maximum 1024; set it to
  your largest machine's core count), and caps CPUs, memory, tag count and
  length and the name. Changed claims are logged.
- **A per-worker token has one live session.** When a per-worker token
  connects again, its older session is closed, so one leaked `cmw_` token
  cannot open many sessions to multiply the slot cap. The shared `w_` token
  is used by every machine and cannot be limited this way: prefer
  per-worker tokens and `--no-shared-worker-token`.
- **Tokens are printed only when created.** `cmesh coordinator` used to
  print both tokens on every start, so they ended up in service logs. On
  later starts they are hidden; `cmesh coordinator --show-credentials`
  prints them. Scripts that read the tokens from the banner of an existing
  state directory must use `--show-credentials` instead.
- **Workers warn when their tasks can read a coordinator's credentials**
  (a worker running as the coordinator's OS user). The README no longer
  suggests running a worker on the coordinator's machine as the same user.
- **The worker's cache and workspaces are private (0700)** on Unix, so
  other local users cannot read cached inputs or task workspaces. A
  `--state-dir` the worker creates is also 0700; an existing one keeps its
  mode.
- **macOS: cloned inputs are verified.** Staging an input by APFS clone
  skipped the hash check. This protects a task's inputs from earlier tasks
  that rewrote a cached file; it is not a boundary between tasks, which
  all run as the worker's user. A cached input that fails its check is now
  quarantined and fetched again, instead of failing every later task.
- **Handshake limits per IPv6 /64.** The per-address limit on pending
  handshakes now counts a public IPv6 /64 as one address. Unique-local and
  link-local addresses are still limited one by one.

### Fixed

- **Stopping a worker stops its tasks.** Ctrl-C or SIGTERM on `cmesh
  worker` exited without killing running tasks, which kept running with no
  one to report to. The worker now kills each task's process tree and then
  exits.
- **A failed input download no longer leaks cache space.** An interrupted
  download kept its quota reservation, so after a few failures a worker
  refused every input with "quota exceeded". The reservation is now freed,
  and the worker also expires stale downloads every minute. A quota error
  now names `--cache-max-bytes`.
- **Two tasks of one job could fail to create their workspaces** when one
  finished while the other started (`Invalid argument` or `No such file`).
- A failed output upload no longer repeats the same error twice.
- A worker that cannot reach the coordinator now says so at the default
  log level (first failure, then every 10th), instead of appearing to hang.
- The README's first example ran Blender on a `scene.blend` that was never
  shipped to the workers, so every task failed. Examples now ship their
  files with `--input`, and the README explains where tasks run.
- The coordinator banner names the address it listens on (or, when it
  listens on all addresses, this machine's hostname) instead of
  `<this-host>`.
- Releases are built only after the test suite passes on the tag, and each
  release binary runs a coordinator, a worker and a job before it is
  packaged.
- Three timing-dependent tests failed on loaded machines.

## [1.2.0] - 2026-12-06

**Pipelines and hardware.** Jobs can depend on other jobs and receive their
outputs, GPUs are scheduled as whole devices, and every machine can have its
own revocable worker token. Protocol version stays 2: every new field is
optional, and each feature is announced by the coordinator (`dependencies`,
`gpus`, `worker_tokens`) and refused by the client when it is missing. The
database migrates to schema 3 on first start.

### Added

- **Job dependencies.**
  - `cmesh submit --after JOB` (repeatable): the job is committed at once,
    but none of its tasks is scheduled until every dependency has finished
    with every task succeeded. Already succeeded dependencies are satisfied
    immediately; unknown, deleted or already failed ones are refused at
    submit (at most 64 distinct dependencies, 128 entries in all). Ids only
    grow and only existing jobs can be named, so cycles are impossible.
  - `cmesh submit --inputs-from JOB` (repeatable): `--after` plus the
    dependency's collected outputs in every task's workspace at
    `deps/<JOB>/<task index>/<path>`. The coordinator writes one combined
    input manifest that references the already published blobs (no file is
    copied) and pins it to the job. Manifest limits apply (1,000,000 files,
    256 MiB, 1024-byte paths); exceeding them cancels the job with the
    reason.
  - If a dependency fails, is cancelled or is missing, its dependents are
    cancelled, transitively, with a reason (`JobView.cancel_reason`, shown
    by `cmesh job`, `cmesh status` and `--wait`); `cmesh wait` exits 2. The
    reason is stored with the cancel and survives restarts.
  - A waiting job's `blocked_reasons` say `waiting for job 12 (3/10 tasks
    done)`; it is never reported as unschedulable. `JobView.depends_on`
    lists the dependencies.
  - `examples/pipeline/`: render-like → encode, plus a failing branch.
- **GPUs.**
  - Workers detect NVIDIA GPUs with `nvidia-smi` (index, name, VRAM; a 5 s
    timeout that kills the whole process group; no NVML/CUDA dependency)
    and the Apple Silicon GPU, print them at start, and report them in
    `NodeInfo.gpus`. `cmesh worker --gpus N|none` and `--gpu-ids 0,2`
    restrict the inventory, or declare GPUs that cannot be detected (AMD,
    Intel). Detected GPUs add the tags `gpu` + `cuda` (NVIDIA) or `metal`
    (Apple).
  - `cmesh submit --gpus N [--vram MiB]`: each task reserves N whole
    devices (each with at least that much VRAM) on one worker. Two tasks
    never share a device, and devices are released exactly like slots and
    memory. The task sees `CUDA_VISIBLE_DEVICES` and `CMESH_GPUS`, with
    `CUDA_DEVICE_ORDER=PCI_BUS_ID`.
  - `blocked_reasons` explain GPU jobs (`needs 2 gpus with 16000 MiB VRAM:
    no connected worker has them`); `cmesh status` shows each worker's
    GPUs and which are busy.
- **Per-worker tokens.**
  - `cmesh token create [--name NAME] [--expires DURATION]` prints a new
    worker token (`cmw_<id>_<secret>`, 256-bit secret) once; only its
    SHA-256 is stored. `cmesh token list` shows ids, names, last use,
    expiry, revocation and connected workers, never secrets.
  - `cmesh token revoke <ID|NAME>` takes effect at once: the token is
    refused, its worker sessions are ended (running tasks requeued as on
    any disconnect) and their data connections closed. It answers once the
    revocation is committed; revocations survive restarts.
  - `cmesh coordinator --no-shared-worker-token` refuses the shared worker
    token. Migration path: docs/security-model.md.
  - `cmesh status` shows which token each worker connected with.
- CI runs the render-like and pipeline examples against the built binary.
- `install.sh`: installs a release binary on Linux (x86_64, arm64) and
  macOS after checking its SHA-256; tested in CI.
- Release binaries for Linux arm64 (Raspberry Pi 4/5 and other 64-bit ARM
  boards). Linux binaries are now built on Ubuntu 22.04 so they run on
  glibc 2.35 and newer (Debian 12, Ubuntu 22.04).
- `cmesh submit` warns when an argument after `--` contains spaces: the
  command is one shell string, so `sh -c 'a; b'` would run `sh -c a; b`.
- Examples: a Blender render farm and a Python hyper-parameter sweep.
- README: install instructions, a demo, and a comparison with GNU Parallel,
  Slurm, HTCondor, Ray, Nomad/Kubernetes and task queues.
- crates.io metadata, so the crate can be published as `computemesh`.

### Changed

- Retention keeps a finished job as long as an unfinished job depends on
  it, so `--max-finished-jobs` can be exceeded temporarily.
- `cmesh cancel` of a job also cancels the jobs that depend on it, in the
  same committed batch.
- A clean coordinator stop (Ctrl-C, and SIGTERM on Unix) commits pending
  writes before exiting.
- The coordinator log says why a worker token was refused (malformed,
  unknown id, wrong secret, revoked, expired, shared token disabled); the
  peer still gets the same `invalid token`.

### Security

- Token lookup is by id with a constant-time hash comparison (against a
  dummy hash for unknown ids), so every kind of bad token gets the same
  answer after the same work. Pre-authentication limits are unchanged.
- A worker's data connections must use the same token as its control
  connection, and a data connection cannot attach to a session whose token
  was revoked during its handshake. A revoked session's queued results are
  not accepted.
- Revoked tokens do not count toward the 10,000-token cap; tokens revoked
  or expired more than 30 days ago are deleted (they stay refused).

### Fixed

- Cancelling a task while the worker was still creating or staging its
  workspace could leave the workspace directory behind until the worker
  restarted: the cleanup ran first and the setup step then recreated it.
  Cleanup now waits for the task's blocking steps, retries briefly while a
  killed process finishes a write, and unpins the lease's cached files a
  second time to catch a pin that was in flight.
- Transfer chunks are flushed one by one. Before, the tail of a chunk
  could sit in the TLS buffer while the sender's source stalled, so the hub
  saw no progress and a dropped upload lost that chunk instead of resuming
  from it. This also made a concurrent-upload test fail about half the
  time under load.
- clippy 1.100 lints (`as_chunks` instead of `chunks_exact`).
- Found by an internal review of 1.2 before release: lost cancel reasons
  after a restart (so `cmesh wait` exited 0 for a job that never ran), a
  GPU-detection timeout that a forking `nvidia-smi` wrapper could defeat,
  unbounded growth of the dependents index, unbounded raw dependency lists,
  unbounded concurrent `--inputs-from` manifest builds, `last_used` times
  lost on a clean stop, and the worker-token banner line gaining a
  ` (shared)` suffix that broke scripts reading it.

### Compatibility

- 1.0/1.1 workers announce neither `gpus` nor (for 1.0) `artifacts`, so
  they never receive GPU or `--inputs-from` tasks. 1.0/1.1 clients and the
  shared worker token keep working unchanged; a per-worker token presented
  to an older coordinator is simply an `invalid token`.
- Apple Silicon GPUs report VRAM 0 (unified memory is already offered as
  worker RAM), so `--vram` never selects a Mac; Macs get `metal`, not
  `gpu`, so jobs that used `--require gpu` for CUDA machines don't move
  to upgraded Macs.
- GPU and memory reservations are scheduler bookkeeping: a task without
  `--gpus` is not hidden from GPUs.
- Schema 3 adds the `worker_tokens` table and the `jobs.cancel_reason`
  column. Older coordinators refuse a schema-3 database: downgrading means
  restoring a backup.

## [1.1.0] - 2026-12-05

**Portable workloads.** Jobs can carry their input files to whichever
worker runs them and bring output files back, without a shared filesystem.
Protocol version stays 2: every addition is an optional field or a new
message sent only after the coordinator announced the new `artifacts`
feature, so 1.0.x workers and CLIs keep working with a 1.1 coordinator, and
1.1 workers and CLIs with a 1.0.x coordinator, for jobs without artifacts.
No database migration.

### Added

- `cmesh submit --input PATH[:DEST]` (files and directories, repeatable),
  `--collect PATTERN` (repeatable) and `--max-output-bytes`. Inputs are
  hashed locally and only files the coordinator lacks are uploaded, with
  progress and a "skipped N bytes already on the coordinator" report.
  Re-submitting unchanged inputs uploads nothing. **Deduplication is per
  whole file**: changing one byte of a file re-sends the whole file.
- `cmesh fetch JOB [--out DIR] [--task INDEX] [--force]`: downloads each
  task's outputs to `DIR/<task index>/<path>` (default
  `./cmesh-job-<id>`), verifying every digest, never writing outside `DIR`,
  never overwriting without `--force`.
- `cmesh artifacts status` and `cmesh artifacts gc`.
- Coordinator: an artifact hub (content-addressed store) in
  `<state-dir>/artifacts` (`--artifacts-max-bytes`,
  `--artifacts-max-blob-bytes`); separate TLS data connections (`HelloData`)
  with raw 1 MiB chunks, resumable uploads and downloads, connection
  limits (64 for workers, 8 for admins, 4 per lease, 16 per worker),
  idle/read/write deadlines. See docs/TRANSFER_PROTOCOL.md.
- Workers: `--state-dir` (default `~/.computemesh/worker`) holding a
  verified local cache (`--cache-max-bytes`, LRU) and per-lease workspaces
  `workspaces/job-<J>/task-<S>/lease-<L>/`; inputs are copied (never
  hard-linked) into a fresh workspace, outputs collected with limits and
  uploaded; workspaces are deleted afterwards (`--keep-workspaces` to keep
  them). Transfers count toward `--timeout`, and cancel stops them. See
  docs/WORKSPACE_SEMANTICS.md.
- **Lease-fenced output publication:** outputs are uploaded as candidates
  of the lease and published (made fetchable) only if the coordinator
  accepts the result under the existing lease fencing and has the manifest
  and every blob. A stale, evicted, cancelled or rejected run never
  publishes; a success with missing or invalid outputs becomes a retryable
  failure. Restarts reconcile pins. See ADR 0002.
- Scheduler: jobs with inputs or outputs only go to workers announcing
  `artifacts`; otherwise they wait with the blocked reason `needs artifact
  support: no connected worker runs ComputeMesh 1.1+ with artifacts
  enabled`.
- Protocol: `Welcome.features` gains `artifacts`; optional
  `NodeInfo.features`, `Welcome.session`, `JobSpec.inputs/collect/
  max_output_bytes`, `TaskSpec.inputs/collect/max_output_bytes`,
  `TaskResult.outputs`, `JobQuery.offset`; new messages `hello_data`,
  `missing`, `put_blob`, `put_manifest`, `get_blob`, `get_manifest` (and
  replies), `artifact_status`, `artifact_gc`.

### Security

- Data connections reuse the pre-authentication limits. Admin data
  connections may upload (within quota) and download only blobs referenced
  by a job. Worker data connections must name a lease currently running on
  that worker **and** present the per-connection session secret from its
  `Welcome`, so one worker cannot act for another's lease; they may download
  only that task's inputs and upload only as candidates of that lease. A
  worker can still fabricate outputs for its own leases. See
  docs/security-model.md.
- `missing` and `put` are no existence oracle for workers: a worker is only
  told that blobs of its own task's inputs or its lease's own uploads are
  present (and only those are pinned for it); for any other digest it must
  upload the bytes, which the hub verifies before deduplicating.
- Data-connection limits per principal: at most 4 per lease and 16 per
  worker, 64 for all workers, and a separate pool of 8 for admins, so one
  lease can no longer hold every slot and lock out `cmesh submit --input`
  and `cmesh fetch`. Clients retry `coordinator busy` with bounded
  exponential backoff (5 retries from 200 ms).

### Fixed (review of the 1.1 artifact store and transfer protocol)

- Concurrent uploads of the same new blob (several tasks writing the same
  output, two users submitting the same input) shared one upload, and all
  but one sender failed with `upload … was closed` or `write … exceeds
  declared size`. Every sender now streams into its own upload; the first
  to finish publishes, the others are verified in full, deduplicated and
  answered `stored`.
- A worker's output upload is retried once on a fresh connection before
  the attempt fails.
- An upload that finished after its lease ended (result accepted, worker
  evicted, job cancelled) re-pinned `candidate:<lease>` and stayed pinned
  until a coordinator restart. The hub now re-checks the lease after every
  candidate pin and undoes pins of an ended lease; a lease's partial
  uploads are aborted (and their quota reservation freed) when it ends.
- Upload declarations per lease count each distinct blob once (retries
  and resumes are free) and are capped at the task's output limit plus a
  manifest allowance, which also bounds the quota one lease can reserve.
- The hub's in-memory cache of input sets grew with every job; it is now a
  32-entry LRU.
- `cmesh fetch` wrote straight to final file names, so a killed fetch left
  unverified partial files that a re-run refused to overwrite. Files are
  now written under a temporary name in the same directory and renamed
  only after verification; leftovers of a killed fetch are removed by the
  next one.
- Names that differ only by Unicode normalisation (NFC/NFD) are distinct
  manifest entries but one file on macOS; `cmesh fetch --force` silently
  merged them. It now refuses with an explanation (normalisation is still
  not folded in manifests; documented in docs/ARTIFACT_STORE.md).
- The hub accepted output manifests with up to 1,000,000 entries while
  workers collect at most 100,000; both now use one limit
  (`MAX_OUTPUT_FILES`).

### Changed

- `cmesh worker` now creates `~/.computemesh/worker` (cache and
  workspaces) and announces artifact support.
- The default output limit per task (`--max-output-bytes`) is 16 GiB, not
  64 GiB: collected outputs pass through the worker's cache, whose default
  (`--cache-max-bytes`) is 50 GiB, so the old default could never be
  reached on a default worker.

## [1.0.1] - not released separately (included in 1.1.0)

Fixes for the confirmed findings of the review of 1.0.0. Protocol version
stays 2 and every protocol change is an optional field, so 1.0.0 and 1.0.1
workers, CLIs and coordinators interoperate in any combination.

### Security

- **Worker credentials no longer leak into tasks.** `run_task` passed the
  worker's whole environment to every task, so `CMESH_WORKER_TOKEN`,
  `CMESH_ADMIN_TOKEN` (which the quick start tells users to export) and the
  other `CMESH_*` variables reached every command. Workers now remove every
  `CMESH_*` variable (ASCII case ignored) except `CMESH_JOB`,
  `CMESH_TASK_INDEX`, `CMESH_ATTEMPT` and `CMESH_CPUS`, which they set
  themselves. Job `env` entries starting with `CMESH_` are rejected at
  submit, and dropped by the worker if an older coordinator sends them.
  **If you ran 1.0.0 workers from a shell that exported the admin token,
  rotate the credentials** (`cmesh coordinator --rotate-credentials`).

### Fixed

- **"Exactly-once recorded outcome" was false** across a coordinator crash:
  an accepted but not yet committed result is replaced by a rerun's result.
  docs/failure-semantics.md now states what does hold.
- **Completion is now observably durable.** `JobView.durable` is true once a
  job's finish mark is committed (jobs restored from disk as finished are
  durable). `cmesh wait` and `cmesh submit --wait` wait for `finished &&
  durable`; against a 1.0.0 coordinator they fall back to `finished`. At
  start the coordinator writes the finish mark of any restored job that is
  finished but unmarked.
- **Stuck jobs explain themselves.** `cmesh status`, `cmesh job` and the
  `--wait` progress print why a job cannot be placed (`no workers
  connected`, `requires tag gpu: no connected worker has it`, `needs 12000
  MiB per task: largest worker offers 8000`, `needs 8 cpus per task:
  largest worker has 4 slots`, …). 1.0.0 said nothing when no worker was
  connected and gave no reason otherwise.
- **MSRV**: `rust-version` said 1.80, but the locked dependencies (rcgen
  0.14.11, proptest 1.12, time 0.3.55) need **1.88**. Now 1.88, checked by a
  new `msrv` CI job.
- **Windows process-tree cleanup.** Each task now runs in its own Job
  Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, so a timeout, cancel,
  lost connection or worker crash kills every process the task started
  (for example `blender.exe` under `cmd /C`), not just the shell. The shell
  is created suspended and assigned to the job before it runs, so no
  descendant can start outside the job. If the job cannot be set up the
  attempt fails with `failed to start: …` instead of running unconfined.
  As on Unix, a task that exits normally does not have its background
  processes killed. See
  [docs/failure-semantics.md](docs/failure-semantics.md#process-trees).
- **Windows commands containing double quotes were mangled.** Rust's default
  argument escaping targets the MSVC runtime, which `cmd.exe` does not
  understand; commands are now passed verbatim with `cmd /D /S /C "…"`.

### Changed

- Windows CI runs the full test suite, including new end-to-end tests
  (`tests/windows.rs`) for timeout, cancel and disconnect cleanup.
- New Windows-only dependency: `windows-sys` 0.61 (already used by tokio).

### Added

- **Idempotent submissions**: `cmesh submit --request-id <ID>` (≤ 128
  bytes). A repeated key returns the already committed job instead of
  creating a duplicate, also after a coordinator restart and for concurrent
  submits. Keys are stored with the job and expire with it. Without
  `--request-id` the CLI uses a random key per invocation and retries once
  with it if the connection fails after sending.
- Protocol (all optional, `#[serde(default)]`): `welcome.features`
  (`durable_completion`, `idempotent_submit`, `blocked_reasons`),
  `submit.request_id`, `JobView.durable`, `JobView.blocked_reasons`. No new
  message types.
- Database schema v2: `submissions(request_id, job_id)` table with
  `ON DELETE CASCADE`. 1.0.0 databases migrate in place on first start; a
  migrated database can no longer be opened by 1.0.0.
- Release workflow (`.github/workflows/release.yml`): on a `v*` tag, builds
  `cmesh` for x86_64 Linux, Apple silicon and Intel macOS and x86_64
  Windows, and attaches the archives with SHA-256 checksums to a **draft**
  GitHub Release. It never publishes.

## [1.0.0] - 2026-12-05

The first stable release. Every change below addresses a finding of
[docs/AUDIT.md](docs/AUDIT.md) or is required by the 1.0 definition there.

### Added

- **TLS 1.3 transport** with a self-signed coordinator certificate pinned
  by SHA-256 fingerprint (`cmesh worker -f`, `CMESH_FINGERPRINT`). No
  trust-on-first-use; a fingerprint mismatch stops the worker instead of
  retrying.
- **Separate worker and admin tokens.** The worker token only lets a
  machine join; submitting, status and cancel need the admin token
  (`CMESH_WORKER_TOKEN`, `CMESH_ADMIN_TOKEN`).
- **Durable coordinator state** in SQLite (WAL) under `--state-dir`
  (default `~/.computemesh`, `CMESH_STATE_DIR`): jobs, task progress and
  results, the TLS identity and the credentials survive restarts.
  Submissions and cancellations are acknowledged only after they commit.
  `--durable-fsync` makes them survive power loss too.
- **Execution leases** (fencing tokens, epoch-prefixed so they are unique
  across restarts): a result is accepted only from the run that currently
  owns the task.
- **Memory reservations**: `cmesh submit --mem <MiB>` reserves memory per
  running task so a machine is never overcommitted; `cmesh worker --memory`
  limits what a machine offers.
- **Cancellation of running tasks**: `cmesh cancel` now kills running
  processes (new `abort` message) and frees their resources. New
  `Cancelled` task status.
- **Retention of finished jobs**: `--max-finished-jobs` (default 1000) and
  `--finished-ttl-hours` (default 168), applied in memory and on disk.
- `--rotate-credentials` to replace both tokens.
- Write deadlines (30 s) so a peer that stops reading cannot block the
  coordinator; the coordinator pings workers so they detect half-open
  connections and stop orphaned tasks.
- Property-based tests of scheduler invariants; end-to-end tests for TLS
  pinning, credentials, restart, cancel and memory reservations.
- Benchmarks (`cargo bench`, no extra dependencies) and
  [docs/benchmarks.md](docs/benchmarks.md).
- Documentation: architecture, protocol, failure semantics, security model;
  two runnable examples (Monte Carlo pi, parameter sweep); CONTRIBUTING,
  SECURITY and ROADMAP.

### Changed

- **Protocol version 2** (breaking): TLS is mandatory, hellos carry
  role-specific tokens, `TaskSpec`/`TaskResult` carry a `lease`. 0.1 workers
  and clients are rejected with a clear message.
- **CLI**: `cmesh worker` and every client command require
  `-f/--fingerprint`; clients use `CMESH_ADMIN_TOKEN` (was `CMESH_TOKEN`),
  workers use `CMESH_WORKER_TOKEN`. The coordinator prints the fingerprint,
  the worker token and the admin token.
- **Scheduler rewritten** with one queue per job: the cost of scheduling no
  longer grows with the number of queued tasks. 1,000 completions with
  1,000,000 tasks pending now take 0.23 ms instead of 15.3 s.
- `--min-mem` is documented as an eligibility filter only; use `--mem` for
  reservations.

### Fixed

- Throughput collapse with large queues (AUDIT #1).
- Memory overcommit: tasks were placed by total machine memory, not by what
  running tasks had reserved (AUDIT #2).
- Queued jobs were lost on coordinator restart (AUDIT #8).
- Finished jobs accumulated in memory forever (AUDIT #7).
- Traffic, including the token, was sent in plaintext (AUDIT #9).

### Known limitations

- Windows: only the `cmd` shell is killed on timeout, cancel or disconnect,
  not the processes it started (Job Objects planned for 1.x).
- Execution is at-least-once; tasks must be idempotent.
- The *ring* TLS provider has no post-quantum key exchange.

### Fixed (found by the pre-release adversarial review)

- Job ids could be reused after finished jobs were garbage-collected and the
  coordinator restarted, so `{job}`-based output paths could collide. The
  persisted id counter is now read on restore (regression-tested).
- A submission could start running before it was committed, so a client told
  "failed" might still see its job run. Jobs are now committed first and only
  then made runnable.
- A worker could make the coordinator store arbitrarily large outputs, and
  ordinary escape-heavy output could push job reports past the frame limit.
  Results are now bounded on arrival, each job has an output budget, job
  reports are capped by bytes, and status replies are capped.
- 64 idle TCP connections could lock every client out for about 20 s. The
  handshake now has per-IP and global limits, a short queue wait and a 5 s
  pre-authentication deadline.

## [0.1.0] - 2026-12-05

Initial release.

### Added

- `cmesh coordinator`, `cmesh worker`, `cmesh submit`, `status`, `job`,
  `wait`, `cancel` in a single binary.
- Length-prefixed JSON protocol over plain TCP with one shared token
  (constant-time comparison, small pre-authentication frames, a cap on
  concurrent handshakes).
- Hardware-aware placement: CPU slots, minimum memory, tags; least-loaded
  eligible worker.
- Fault tolerance: requeue on worker disconnect or missed heartbeats,
  stale-result rejection, retries with `--attempts`, a 5-loss limit.
- Per-task process groups so timeouts kill whole process trees (Unix), 8 KiB
  stdout/stderr tails, `$CMESH_ATTEMPT`.
- Automatic worker reconnection.
