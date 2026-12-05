# Wire protocol

Source of truth: `src/protocol.rs`. This page describes protocol version
**2** (`PROTOCOL_VERSION = 2`), used by ComputeMesh 1.0.

## Transport

* TCP, default port 7878, wrapped in **TLS 1.3** (rustls). The coordinator
  presents a self-signed certificate; clients and workers accept it only if
  its SHA-256 fingerprint equals the one they were given
  (`sha256:<64 hex>`). See [security-model.md](security-model.md).
* No SNI is sent. Only TLS 1.3 is offered by clients.
* `TCP_NODELAY` is set on both sides.

## Framing

Every message is one frame:

```text
+----------------------+-----------------------------------+
| length: u32, big-end | body: `length` bytes of UTF-8 JSON |
+----------------------+-----------------------------------+
```

The body is one JSON object, a `Msg`, internally tagged by a `"type"` field
in `snake_case`, e.g. `{"type":"heartbeat","running":3}`.

| Limit | Value | Applies to |
|---|---|---|
| `MAX_HELLO_FRAME` | 64 KiB | The first frame of a connection, before authentication |
| `MAX_FRAME` | 16 MiB | Every later frame, both directions; a larger frame closes the connection, and a sender refuses to write one |
| TLS handshake timeout | 10 s | Client side |
| Pre-auth deadline | 5 s | Coordinator side: TLS handshake + hello frame together |
| Welcome timeout | 10 s | Worker waits this long for `Welcome`/`Rejected` |
| `WRITE_TIMEOUT` | 30 s | Any single frame write; a peer that stops reading is dropped |
| Pending handshakes | 16 per IP, 256 total | Concurrent unauthenticated connections; a new one waits up to 2 s for a slot, then is closed |
| Job report bytes | 8 MiB | `JobReport` is cut (with `truncated: true`) before it can exceed this |
| Status jobs | 1,000 unfinished + 100 finished | `StatusReport.jobs`; the rest is counted in `jobs_omitted` |
| Result sizes | 8 KiB per tail, 1 KiB error, 256 B worker name | Enforced by the coordinator on every `TaskDone` |
| `MAX_TASKS_PER_JOB` | 1,000,000 | `Submit` with more tasks is answered with `Error` |
| Job report page | 10,000 tasks (500 with output) | Server-side cap on `JobReport.tasks` |

A clean EOF between frames ends the connection normally. A malformed frame
(invalid JSON or an unknown `type`) is an error that closes the connection.

## Handshake

```text
client/worker                                  coordinator
     |------------- TCP + TLS 1.3 (pinned) ------------->|
     |-- HelloWorker{version, token, info}  ------------>|  (worker token)
     |   or HelloClient{version, token}                  |  (admin token)
     |<------------- Welcome{id} or Rejected{reason} ----|
```

The coordinator checks, in order: the frame is a hello; the token matches
the role (worker token for `HelloWorker`, admin token for `HelloClient`,
constant-time comparison); `version == PROTOCOL_VERSION`. Any failure is
answered with `Rejected { reason }` and the connection is closed. Reasons
are `"invalid token"`, `"expected hello"`, or
`"protocol version N unsupported (coordinator speaks 2)"`.

`Welcome.id` is the worker id for this connection (a new id on every
connection, never reused within one coordinator run) and `0` for clients.

### Feature negotiation (1.0.1+)

`Welcome` has an optional `features: [string]` field (default `[]`) listing
what the coordinator supports beyond 1.0.0. A 1.0.0 coordinator omits it, and
a 1.0.0 peer ignores it. A client must treat a missing feature as "behave
like 1.0.0":

| Feature | Meaning | Fallback without it |
|---|---|---|
| `durable_completion` | `JobView.durable` is maintained | Treat `finished` as complete (as 1.0 did) |
| `idempotent_submit` | `submit.request_id` is honoured | The key is ignored; do not retry a submit automatically |
| `blocked_reasons` | `JobView.blocked_reasons` is filled in | Only the generic `no_eligible_worker` flag |

Features only ever describe optional fields of existing messages. A message
*type* a peer might not know is never sent on the strength of a feature.

## Messages

Direction: **W** worker, **C** coordinator, **A** admin client (`cmesh`).

| `type` | Direction | Fields | Meaning |
|---|---|---|---|
| `hello_worker` | W → C | `version: u32`, `token: string`, `info: NodeInfo` | Join as a worker |
| `hello_client` | A → C | `version: u32`, `token: string` | Connect as an admin client |
| `welcome` | C → W/A | `id: u64`, `features: [string]` (default `[]`, 1.0.1+) | Handshake accepted |
| `rejected` | C → W/A | `reason: string` | Handshake refused; connection closes |
| `assign` | C → W | `task: TaskSpec` | Run this task |
| `heartbeat` | W → C, C → W | `running: u32` | Liveness. Workers send it every 3 s with their running count; the coordinator's writer sends `running: 0` as a ping every `heartbeat_timeout / 3` (clamped to 50 ms..5 s) |
| `task_done` | W → C | `result: TaskResult` | Outcome of one assignment |
| `abort` | C → W | `job: u64`, `slot: usize`, `lease: u64` | Kill the process of this assignment (job cancelled). Matched on all three fields, so a late abort can never kill a newer run of the same task. The worker answers with a `task_done` whose `error` is `"cancelled"` |
| `submit` | A → C | `job: JobSpec`, `request_id: string?` (optional, 1.0.1+, 1–128 bytes) | Create a job. With `request_id`: if a job with that key was already committed, reply with its `submitted` instead of creating another; concurrent submits with one key create one job. The key is stored with the job and deleted with it by retention. Omitted from the JSON when absent |
| `submitted` | C → A | `id: u64`, `tasks: usize` | Job created **and committed to storage** |
| `status` | A → C | none | Ask for workers and jobs |
| `status_report` | C → A | `workers: [WorkerView]`, `jobs: [JobView]`, `jobs_omitted: usize` (default 0) | Unfinished jobs first, then the most recent finished ones |
| `job_query` | A → C | `id: u64`, `tasks: bool`, `failed_only: bool`, `output: bool`, `limit: usize?` | One job's summary, optionally a page of its tasks (all but `id` default to false/null) |
| `job_report` | C → A | `job: JobView`, `tasks: [TaskView]`, `truncated: bool` | `truncated` is true when more tasks matched than were returned |
| `cancel_job` | A → C | `id: u64` | Cancel a job, including running tasks |
| `ok` | C → A | none | Cancel committed |
| `error` | C → A | `message: string` | Request failed (bad spec, unknown job, reserved `CMESH_*` key in `env`, bad `request_id`, `"job not saved, nothing was run: …"`, `"accepted but not persisted: …"` for cancel) |

Admin connections are strictly request/response: one request, one reply.
Worker connections are asynchronous in both directions.

### Types

`NodeInfo` (sent by workers):

| Field | Type | Meaning |
|---|---|---|
| `name` | string | Display name (default: hostname) |
| `os`, `arch` | string | e.g. `macos`, `aarch64` |
| `cpus` | u32 | Logical CPUs |
| `slots` | u32 | Concurrent task slots offered (at least 1) |
| `mem_mb` | u64 | Memory offered in MiB, 0 = unknown |
| `tags` | [string] | Capability labels |

`JobSpec` (fields marked *default* may be omitted):

| Field | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | | Display name |
| `command` | string | | Shell template; `{i}` → task index, `{job}` → job id |
| `start`, `end` | i64 | | Inclusive index range |
| `step` | i64 | 1 | Index step |
| `cpus` | u32 | 1 | Slots each task holds |
| `min_mem_mb` | u64 | 0 | Eligibility: worker total memory ≥ this |
| `mem_mb` | u64 | 0 | Reservation per running task |
| `require_tags` | [string] | [] | Worker must have all of them |
| `max_attempts` | u32 | 3 | Failed attempts before the task fails |
| `timeout_secs` | u64? | null | Kill after this many seconds |
| `cwd` | string? | null | Working directory on the worker |
| `env` | [[string, string]] | [] | Extra environment variables as `[key, value]` pairs. Keys starting with `CMESH_` (any ASCII case) are rejected at submit since 1.0.1, and dropped by 1.0.1+ workers |

`TaskSpec` (in `assign`): `job`, `slot` (0-based position in the job),
`index` (the `{i}` value), `attempt` (1-based: failed attempts + losses +
1), `lease` (u64, default 0), `command` (already rendered), `cpus`,
`timeout_secs`, `cwd`, `env`.

`TaskResult` (in `task_done`): `job`, `slot`, `index`, `attempt`, `lease`
(must be copied from the `TaskSpec`), `worker` (name), `success`,
`exit_code` (null if the task timed out, was killed by a signal, was
aborted, or never started), `duration_ms`,
`stdout_tail`, `stderr_tail` (last 8 KiB each, lossy UTF-8), `error`
(e.g. `"timed out after 60s"`, `"failed to start: …"`, `"cancelled"`).

`WorkerView`: `id`, `info`, `addr`, `busy_slots`, `reserved_mem_mb`,
`running`, `completed`, `failed`, `connected_secs`.

`JobView`: `id`, `name`, `total`, `pending`, `running`, `succeeded`,
`failed`, `cancelled`, `elapsed_ms`, `finished`, `no_eligible_worker`
(workers are connected but none could ever run the job), and since 1.0.1
(both default when absent):

* `durable: bool`: the job is finished **and** its finish mark has been
  committed to the coordinator's database, after every result of the job
  that was written. Outcomes seen before this can still be replaced by a
  rerun if the coordinator crashes (see
  [failure-semantics.md](failure-semantics.md)). Jobs restored from disk as
  finished are durable. A client waiting for a job should wait for
  `finished && durable` when the coordinator announced
  `durable_completion`, else for `finished`.
* `blocked_reasons: [string]`: why an unfinished job with queued tasks
  cannot be placed on any *connected* worker, one reason each, e.g. `no
  workers connected`, `requires tag gpu: no connected worker has it`,
  `needs 8 cpus per task: largest worker has 4 slots`, `needs 12000 MiB per
  task: largest worker offers 8000`, `needs a worker with at least 64000
  MiB of memory: largest worker offers 8000`, or `no single connected
  worker has all of: …` when each requirement is met by some worker but not
  all by one. Empty otherwise. The text is for humans and may change.

`TaskView`: `slot`, `index`, `status`, `attempts` (failed attempts so far),
`worker` (name), `last` (`TaskResult` or null; tails are empty unless
`output` was requested).

`status` values are the strings `"Pending"`, `"Running"`, `"Succeeded"`,
`"Failed"`, `"Cancelled"` (capitalised, unlike message types).

### Example

```json
{"type":"assign","task":{"job":4,"slot":0,"index":1,"attempt":1,
 "lease":1099511627777,"command":"render.sh 1","cpus":1,
 "timeout_secs":600,"cwd":null,"env":[["SCENE","a.blend"]]}}

{"type":"task_done","result":{"job":4,"slot":0,"index":1,"attempt":1,
 "lease":1099511627777,"worker":"tower","success":true,"exit_code":0,
 "duration_ms":5321,"stdout_tail":"saved frame 1\n","stderr_tail":"",
 "error":null}}
```

## Leases

Every `assign` carries a lease (fencing token) that is unique across
coordinator restarts: `epoch << 40 | counter`, where `epoch` is a persisted
restart counter. The coordinator applies a `task_done` only if the sending
connection currently holds that task **and** the lease matches. Anything
else (a duplicate, a result from a run that was requeued, a result that
arrives after a restart) is silently ignored. Workers must echo the lease
unchanged. See [failure-semantics.md](failure-semantics.md).

## Versioning and compatibility

`PROTOCOL_VERSION` is sent in every hello. The coordinator accepts only an
exact match and rejects anything else with a readable reason, so mixing
incompatible versions fails loudly at connect time rather than misbehaving
later. Version history: 1 = ComputeMesh 0.1 (plaintext TCP, single token);
2 = ComputeMesh 1.0 (TLS, separate tokens, leases, abort, memory
reservations, cancelled status). 1.0.1 stays on version 2 and only adds
optional fields: `welcome.features`, `submit.request_id`, `JobView.durable`
and `JobView.blocked_reasons`.

**Promise for 1.x:**

* `PROTOCOL_VERSION` stays 2 for every 1.x release, so any 1.x worker or
  CLI works with any 1.x coordinator.
* Changes within 1.x are additive only: new fields are optional with a
  default (`#[serde(default)]`), and receivers ignore fields they don't know
  (serde's default behaviour). No field is removed, renamed or changes type
  or meaning.
* A new message *type* is never sent to a peer that hasn't announced support
  for it (for example via a new optional field in its hello). This matters
  because an unknown `type` is a decode error that closes the connection.
* Limits in the table above may be raised but not lowered.
* An incompatible change bumps `PROTOCOL_VERSION` and the major version
  (2.0).

The on-disk SQLite schema is versioned separately (`PRAGMA user_version`)
with forward-only migrations; a 1.x coordinator refuses a database written
by a newer schema instead of misreading it. Schema 1 = 1.0.0; schema 2 =
1.0.1 (adds the `submissions` table of idempotency keys). A 1.0.0 database
is migrated in place on first start; after that, 1.0.0 refuses to open it,
so downgrading means restoring a backup of the state directory.
