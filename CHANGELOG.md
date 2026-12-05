# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html): within
1.x the CLI, the wire protocol (see [docs/protocol.md](docs/protocol.md)) and
the failure semantics only change in backward-compatible ways.

## [1.1.0] - Unreleased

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
  with raw 1 MiB chunks, resumable uploads and downloads, at most 64 at
  once, idle/read/write deadlines. See docs/TRANSFER_PROTOCOL.md.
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

### Changed

- `cmesh worker` now creates `~/.computemesh/worker` (cache and
  workspaces) and announces artifact support.

## [1.0.1] - Unreleased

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
