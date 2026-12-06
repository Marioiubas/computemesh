# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html): within
1.x the CLI, the wire protocol (see [docs/protocol.md](docs/protocol.md)) and
the failure semantics only change in backward-compatible ways.

## [Unreleased]

### Fixed (1.2 review)

- The `cancel_reason` of a job the coordinator cancelled is now stored
  with the cancel (new `jobs.cancel_reason` column, part of the schema 3
  migration), so after a restart `cmesh wait` no longer exits 0 for a job
  that never ran: a job whose `--inputs-from` manifest could not be built,
  or whose failed dependency retention has deleted. Re-deriving the reason
  from a retained dependency remains only as a fallback.
- The `nvidia-smi` 5 s timeout is a real bound: the process group is
  killed and nothing waits for a wrapper's grandchild or for reaping, so a
  forking shim or a wedged driver can no longer hang worker start-up.
- A clean coordinator stop (Ctrl-C, and now SIGTERM on Unix) writes the
  batched `last_used` times of worker tokens and waits for the commit
  (`Coordinator::run_until`); dropping `Coordinator::run` also hands them
  to the storage thread.
- The scheduler's dependents index no longer grows with jobs that were
  cancelled and garbage-collected while their dependency kept running.
- `after` + `inputs_from` may hold at most 128 entries including repeats
  (previously only distinct ids were counted, so a million duplicates were
  accepted and re-sorted on every view); both lists are stored sorted and
  deduplicated.
- The coordinator log says why a worker token was refused (malformed,
  unknown id, wrong secret, revoked, expired, wrong or disabled shared
  token), as docs/security-model.md promised; the peer still gets the same
  `invalid token`, and the work done up to the constant-time comparison
  does not depend on the reason.
- At most two `--inputs-from` manifests are built at once (they could all
  start together after a restart, each holding hundreds of MiB).
- A data connection whose handshake overlapped a `cmesh token revoke` could
  stay open; it now re-checks the token after attaching to the session's
  revoke signal. A revoked worker session no longer has results it had
  queued accepted.
- Revoked tokens no longer count toward the 10,000-token cap; at most
  20,000 tokens are kept, and tokens revoked or expired more than 30 days
  ago are deleted by housekeeping.

### Added

- **GPUs are first-class hardware.** Workers detect NVIDIA GPUs with
  `nvidia-smi` (index, name, VRAM; 5 s timeout; no NVML/CUDA dependency)
  and the Apple Silicon GPU, print them at start, and report them in the
  new `NodeInfo.gpus` with the `gpus` feature.
  `cmesh worker --gpus N|none` and `--gpu-ids 0,2` restrict the inventory,
  or declare GPUs ComputeMesh cannot detect (AMD, Intel) when nothing was
  found. Detected GPUs add the tags `gpu` + `cuda` (NVIDIA) or `metal`
  (Apple), merged with `--tag`.
- `cmesh submit --gpus N [--vram MiB]`: each task reserves N whole devices
  (with at least that much VRAM each) on one worker; two tasks never share
  a device, and devices are released exactly like slots and memory (on
  result, cancellation release, disconnect or eviction). The task sees
  `CUDA_VISIBLE_DEVICES` and `CMESH_GPUS` set to its devices, with
  `CUDA_DEVICE_ORDER=PCI_BUS_ID`.
- `blocked_reasons` explains GPU jobs, e.g. `needs 2 gpus with 16000 MiB
  VRAM: no connected worker has them`; `cmesh status` shows each worker's
  GPUs and which are busy (`WorkerView.busy_gpus`).

### Compatibility

- Protocol version stays 2; all new fields are optional and omitted when
  unused. 1.0/1.1 workers lack the `gpus` feature and never receive GPU
  tasks. The CLI (and `Client::submit_with_id`) refuses GPU jobs unless the
  coordinator announces `gpus`, since an older coordinator would ignore the
  fields and run the task anywhere. No database migration.
- Apple Silicon GPUs report VRAM 0 (unified memory is already offered as
  worker RAM and is not counted twice), so `--vram` never selects a Mac.
  Macs get the `metal` tag, not `gpu`, so jobs that used `--require gpu`
  for CUDA machines do not start landing on upgraded Macs.
- GPU reservations are bookkeeping, like `--mem`: tasks without `--gpus`
  are not hidden from GPUs.

### Fixed

- `benches/artifacts.rs` uses `as_chunks_mut` (clippy 1.100's
**Per-worker credentials.** Each machine can have its own worker token,
revocable on its own, instead of every machine sharing one. Protocol
version stays 2; the database migrates to schema 3 on first start.

### Added

- `cmesh token create [--name NAME] [--expires DURATION]` prints a new
  worker token (`cmw_<id>_<secret>`, 256-bit secret) once; only its
  SHA-256 is stored, in the new `worker_tokens` table. `cmesh token list`
  shows id, name, created, last used, expiry, revocation and the workers
  connected with each token (and those still on the shared token), never
  secrets. `cmesh token revoke <ID|NAME>` takes effect at once: the token is
  refused, its live worker sessions are ended (running tasks requeued as on
  any disconnect) and their data connections closed; it answers once the
  revocation is committed. Revocations survive restarts; expired tokens'
  sessions are ended too.
- `cmesh coordinator --no-shared-worker-token`: refuse the shared worker
  token, so only per-worker tokens can join. See the migration path in
  docs/security-model.md.
- `cmesh status` shows which token each worker connected with
  (`WorkerView.token`).
- Coordinator feature `worker_tokens`; the CLI checks it before sending the
  new `token_*` requests and reports a clear error against an older
  coordinator.

### Security

- Token lookup is by id with a constant-time hash comparison (against a
  dummy hash for unknown ids): unknown, wrong, revoked, expired and
  malformed tokens all get the same `invalid token` after the same work.
  Pre-authentication limits are unchanged.
- A worker's data connections must use the same token as its control
  connection.
- `last_used` is kept in memory and written in one batched statement at
  most once a minute, so reconnect storms do not cause write storms.

### Compatibility

- The shared worker token keeps working by default; 1.0/1.1 workers and
  scripts need no change, and workers accept either kind of token in `-t`.
- Schema 3 adds the `worker_tokens` table and the `jobs.cancel_reason`
  column. Older coordinators refuse to open a schema-3 database:
  downgrading means restoring a backup.

### Fixed

- `benches/artifacts.rs` uses `as_chunks_mut` (clippy 1.100
  `chunks_exact_to_as_chunks`).
**Job dependencies.** Pipelines such as render → encode no longer need an
outer script. Protocol version stays 2; the new fields are optional and
gated by a new `dependencies` feature. Cancel reasons are stored in the
schema 3 `jobs.cancel_reason` column.

### Added

- `cmesh submit --after JOB` (repeatable): the job is accepted and
  committed at once, but none of its tasks is scheduled until every
  dependency has finished with every task succeeded. Already succeeded
  dependencies are satisfied immediately; unknown, deleted or already
  failed ones (and more than 64) are refused at submit. Ids only grow and
  only existing jobs can be named, so cycles are impossible.
- `cmesh submit --inputs-from JOB` (repeatable): `--after` plus the
  dependency's collected outputs in every task's workspace at
  `deps/<JOB>/<task index>/<path>`. The coordinator writes one combined
  input manifest referencing the already published blobs (no file is
  copied) and pins it `job:<id>`. Workers without artifact support never
  get such tasks. Manifest limits apply (1,000,000 files, 256 MiB, 1024-byte
  paths); exceeding them cancels the job with the reason.
- If a dependency fails, is cancelled or is missing, the dependent is
  cancelled with a reason (`JobView.cancel_reason`, shown by `cmesh job`,
  `cmesh status` and `--wait`), transitively. `cmesh wait` / `submit
  --wait` exit 2 for such a job.
- `blocked_reasons` of a waiting job say `waiting for job 12 (3/10 tasks
  done)` (or `preparing the outputs of job 12 as inputs`); a waiting job is
  never reported as unschedulable. `JobView.depends_on` lists the
  dependencies; `cmesh job` prints them.
- `examples/pipeline/`: render-like → encode with a failing branch.

### Changed

- Retention GC keeps a finished job for as long as an unfinished job
  depends on it, so `--max-finished-jobs` can be exceeded temporarily.
- `cmesh cancel` of a job also cancels the jobs depending on it, in the
  same committed batch.

### Compatibility

- `JobSpec.after` / `inputs_from` are `#[serde(default)]` and omitted when
  empty; the edges are stored inside the job's spec JSON. Everything
  derived from them (waiting, release, the combined manifest, cancel
  reasons) is recomputed on restore, including a cancel whose cause was
  committed just before a crash.
- A coordinator without `dependencies` would ignore the fields and run the
  job at once, so the CLI and `Client::submit` refuse to send them to it.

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
