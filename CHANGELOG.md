# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html): within
1.x the CLI, the wire protocol (see [docs/protocol.md](docs/protocol.md)) and
the failure semantics only change in backward-compatible ways.

## [1.0.1] - Unreleased

### Fixed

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

### Changed

- Windows CI runs the full test suite, including new end-to-end tests
  (`tests/windows.rs`) for timeout, cancel and disconnect cleanup.
- New Windows-only dependency: `windows-sys` 0.61 (already used by tokio).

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
