# ADR 0003: Execution backends and Sandbox's broker

* **Status:** Accepted, implemented on branch `sandbox-backend` (unreleased, 1.3)
* **Date:** 2026-12-14
* **Context:** A ComputeMesh task runs as a process of the worker's user
  ([security-model.md](../security-model.md#non-goals)). That suits
  trusted work. Agent workloads, generated code and evaluations need a
  sandbox, brokered egress and credentials that never enter the task.
  Sandbox (github.com/Marioiubas/sandbox) provides that and publishes a
  versioned execution contract, `broker.exec/v1` (Sandbox ADR-050).

## Decision

* A job has an **isolation tier**: `native` (default, unchanged) or
  `broker`. `container` and `microvm` are reserved names, not accepted yet.
* A `broker` job names the **broker policy digest** it was authorised
  against, and the egress entries, credentials and MCP servers of that
  policy its tasks may use: names only, never a credential. The broker
  refuses anything the policy does not hold; a request only narrows.
* A worker started with `--broker PATH` probes it (`broker capabilities
  --json`) and refuses to start if the broker does not speak
  `broker.exec/v1` or cannot run sandboxes now. It reports the policy
  digest in `NodeInfo.broker`.
* The scheduler places a `broker` job **only** on a worker whose broker
  serves its digest (and has a workspace). Otherwise the job waits, with
  a blocked reason. Nothing falls back to `native`. A worker given a broker
  task without a broker fails it.
* Each broker task runs in a fresh workspace
  (`workspaces/job-J/task-S/lease-L`). The worker writes the request beside
  it, never inside: `lease-L` is the contract's `attempt_id`, so the
  broker's audit rows name the lease. The task's environment travels in
  the request. The broker CLI's own environment is the worker's minus
  `CMESH_*`.
* The coordinator announces the `isolation` feature. Clients refuse
  `--isolation` against a coordinator without it, which would drop the
  field and run the job natively.

## Consequences

* Broker jobs cannot reserve GPUs: the process sandbox does not isolate a
  device, and the submission is refused.
* Resource limits: a task's `timeout_secs` becomes the broker's
  wall-clock limit, which ends the whole sandboxed session (including
  processes that left its process group). Memory and CPU reservations
  remain scheduler bookkeeping; the broker enforces per-process rlimits
  only when a request asks for them (not exposed by `cmesh submit` yet).
* The broker shares the host kernel: it is not a boundary for hostile
  multi-tenant code (Sandbox's threat model).
* Windows workers cannot offer `broker` (no backend).
* Fail closed on old components: the `Client` library (not only the CLI)
  refuses to send a broker job to a coordinator without the `isolation`
  feature, and the database schema moves to 4 so a 1.0-1.2 coordinator
  refuses a 1.3 database rather than replaying broker jobs as native ones.
  Downgrading the coordinator needs a pre-upgrade backup.
* What the broker refuses on every attempt is refused earlier: request
  bounds and secret-looking environment names at submit, an unusable
  workspaces directory at worker start. Workspaces are `0700`. A refusal
  that still reaches the broker is retried like any failure (up to
  `max_attempts`); telling permanent refusals apart needs a protocol
  change and is left for later.
* A broker task without a timeout is ended after 24 hours (a broker
  request always carries an expiry).
* The worker re-probes the broker when it reconnects, so a changed policy
  digest is reported; a broker that stopped working is no longer offered.

## Tests

* `src/isolation/tests.rs`: placement only on a serving worker, native
  jobs anywhere, refusal of inconsistent submissions, dropped unusable
  claims, request shape against the contract fixture, result mapping,
  fail-closed probe, submit-time request bounds, workspace-root checks,
  results of another attempt or contract rejected.
* `src/worker.rs`: workspaces `0700` under umask 002; an aborted broker
  task's request and result removed, even with `--keep-workspaces`.
* `src/storage.rs`: a 1.3 database is newer than any 1.2 schema.
* `tests/mesh.rs`: the library never sends a broker job to a 1.1-style
  coordinator.
* `tests/broker.rs`: end to end against a real broker (`CMESH_TEST_BROKER`):
  outputs collected, writes outside the workspace denied, environment
  delivered, a stale digest never placed, timeout ends the task. A
  mutation running broker tasks natively fails it. Without
  `CMESH_TEST_BROKER` it prints SKIPPED and proves nothing; set to a
  missing file it fails.
