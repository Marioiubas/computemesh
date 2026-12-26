# Wire protocol

Source of truth: `src/protocol.rs`. This page describes protocol version
**2** (`PROTOCOL_VERSION = 2`), used by every ComputeMesh 1.x. The data
connections that carry job inputs and outputs (1.1) are described in
[TRANSFER_PROTOCOL.md](TRANSFER_PROTOCOL.md).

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
     |-- HelloWorker{version, token, info}  ------------>|  (shared or per-worker token)
     |   or HelloClient{version, token}                  |  (admin token)
     |<------------- Welcome{id} or Rejected{reason} ----|
```

The coordinator checks, in order: the frame is a hello; the token matches
the role (a worker token for `HelloWorker`, the admin token for
`HelloClient`, constant-time comparison); `version == PROTOCOL_VERSION`. Any
failure is answered with `Rejected { reason }` and the connection is closed.
Reasons are `"invalid token"`, `"expected hello"`, or
`"protocol version N unsupported (coordinator speaks 2)"`.

A worker token is either the shared worker token (`w_…`, from
`credentials.json`; refused when the coordinator runs with
`--no-shared-worker-token`) or a per-worker token `cmw_<id>_<secret>`
(12 + 64 lowercase hex characters) issued by `token_create`. Every way a
per-worker token can fail (unknown id, wrong secret, revoked, expired,
malformed) gives the same `"invalid token"`; see
[security-model.md](security-model.md#per-worker-tokens). The worker side
of the protocol is unchanged: it sends whatever `-t` holds.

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
| `artifacts` (1.1) | Artifact store: `HelloData` data connections, `ArtifactStatus`/`ArtifactGc`, `JobSpec.inputs`/`collect`/`max_output_bytes`, `TaskResult.outputs`, `JobQuery.offset`, `Welcome.session` for workers | Refuse `--input`, `--collect`, `fetch`, `artifacts`: a 1.0 coordinator would drop the fields (and close the connection on the new message types) |
| `gpus` (1.2) | GPU reservations: `JobSpec.gpus`/`vram_mb` are honoured, `TaskSpec.gpus` names the reserved devices, `WorkerView.busy_gpus` | Refuse `--gpus`/`--vram`: an older coordinator would ignore the fields and run the task on any machine without reserving a device |
| `worker_tokens` (1.2) | Per-worker tokens: `cmw_…` tokens accepted in `HelloWorker`/`HelloData`, `TokenCreate`/`TokenList`/`TokenRevoke`, `WorkerView.token` | Refuse `cmesh token …` with a clear error before sending anything (an older coordinator would close the connection on the new message types); `status` shows no TOKEN column |
| `dependencies` (1.2) | `JobSpec.after` / `JobSpec.inputs_from` are honoured; `JobView.depends_on` / `cancel_reason` are filled in | Refuse `--after` and `--inputs-from`: an older coordinator would drop the fields and **run the job at once**, before its dependencies finished |
| `services` (1.3) | `JobSpec.service` is honoured (replicas restart instead of finishing), `replica_status` is accepted, and `JobView.service` / `endpoints` / `restarts` (and, from 1.3.0-rc.10, `ready`: ready replicas with or without an endpoint) and `TaskView.replica` / `endpoint` are filled in. From a worker: it allocates ports, runs health checks and reports `replica_status` | Refuse `cmesh service run`: an older coordinator would run each replica **once, as a plain task** |
| `isolation` (1.3) | `JobSpec.isolation` / `JobSpec.broker` are honoured: a `broker` job is placed only on a worker whose `NodeInfo.broker` serves its policy digest ([ADR 0003](decisions/0003-execution-backends.md)) | Refuse `--isolation`: an older coordinator would drop the fields and run the job **natively**, as the worker's user |

Workers announce their own capabilities in `NodeInfo.features` (1.1+,
default `[]`): `artifacts` makes them eligible for jobs with inputs or
outputs; `gpus` (1.2) means they expose `TaskSpec.gpus` to the task, and
only then is their `NodeInfo.gpus` inventory used (a worker without it is
treated as having no GPUs). A 1.3 worker started with `--broker` reports
`NodeInfo.broker` (`contract`, `policy_digest`), probed from the broker
itself; a claim with another contract or a malformed digest is dropped.

Before 1.1, features only described optional fields of existing messages.
1.1's `artifacts` also gates new message *types*: they are only ever sent to
a coordinator that announced it, in a connection that coordinator accepted.
A coordinator never sends a new message type to a peer that did not ask for
it (replies to new requests only).

## Messages

Direction: **W** worker, **C** coordinator, **A** admin client (`cmesh`).

| `type` | Direction | Fields | Meaning |
|---|---|---|---|
| `hello_worker` | W → C | `version: u32`, `token: string`, `info: NodeInfo` | Join as a worker |
| `hello_client` | A → C | `version: u32`, `token: string` | Connect as an admin client |
| `hello_data` | A/W → C | `version`, `token`, `purpose` (1.1, see [TRANSFER_PROTOCOL.md](TRANSFER_PROTOCOL.md)) | Open a data connection |
| `welcome` | C → W/A | `id: u64`, `features: [string]` (default `[]`, 1.0.1+), `session: string?` (1.1, worker connections only, omitted otherwise) | Handshake accepted |
| `rejected` | C → W/A | `reason: string` | Handshake refused; connection closes |
| `assign` | C → W | `task: TaskSpec` | Run this task |
| `heartbeat` | W → C, C → W | `running: u32` | Liveness. Workers send it every 3 s with their running count; the coordinator's writer sends `running: 0` as a ping every `heartbeat_timeout / 3` (clamped to 50 ms..5 s) |
| `task_done` | W → C | `result: TaskResult` | Outcome of one assignment |
| `abort` | C → W | `job: u64`, `slot: usize`, `lease: u64` | Kill the process of this assignment (job cancelled). Matched on all three fields, so a late abort can never kill a newer run of the same task. The worker answers with a `task_done` whose `error` is `"cancelled"` |
| `replica_status` | W → C | `job: u64`, `slot: usize`, `lease: u64`, `state: "starting"\|"ready"\|"unhealthy"`, `port: u16?` (1.3, `services`) | A service replica's health changed. Applied only from the worker holding that replica under `lease`, as for `task_done`. The coordinator lists `ready` replicas as endpoints `<worker address>:<port>` |
| `submit` | A → C | `job: JobSpec`, `request_id: string?` (optional, 1.0.1+, 1–128 bytes) | Create a job. With `request_id`: if a job with that key was already committed, reply with its `submitted` instead of creating another; concurrent submits with one key create one job. The key is stored with the job and deleted with it by retention. Omitted from the JSON when absent |
| `submitted` | C → A | `id: u64`, `tasks: usize` | Job created **and committed to storage** |
| `status` | A → C | none | Ask for workers and jobs |
| `status_report` | C → A | `workers: [WorkerView]`, `jobs: [JobView]`, `jobs_omitted: usize` (default 0) | Unfinished jobs first, then the most recent finished ones |
| `job_query` | A → C | `id: u64`, `tasks: bool`, `failed_only: bool`, `output: bool`, `limit: usize?`, `offset: usize` (1.1, default 0, omitted when 0) | One job's summary, optionally a page of its tasks (all but `id` default to false/null/0) |
| `job_report` | C → A | `job: JobView`, `tasks: [TaskView]`, `truncated: bool` | `truncated` is true when more tasks matched than were returned |
| `cancel_job` | A → C | `id: u64` | Cancel a job, including running tasks |
| `ok` | C → A | none | Cancel committed |
| `error` | C → A | `message: string` | Request failed (bad spec, unknown job, reserved `CMESH_*` key in `env`, bad `request_id`, `"job not saved, nothing was run: …"`, `"accepted but not persisted: …"` for cancel, missing inputs, bad collect pattern) |
| `artifact_status` | A → C | none (1.1) | Hub store statistics |
| `artifact_status_report` | C → A | `stats: ArtifactStats` | `blob_count`, `total_bytes`, `max_total_bytes`, `reserved_bytes`, `active_uploads`, `uploaded_bytes`, `uploaded_blobs`, `downloaded_bytes`, `data_connections` (counters since start) |
| `artifact_gc` | A → C | `min_idle_secs: u64` (1.1) | Delete every unpinned hub blob idle at least that long |
| `artifact_gc_report` | C → A | `deleted`, `freed_bytes`, `remaining_bytes` | |
| `token_create` | A → C | `name: string?`, `expires_secs: u64?` (both omitted when absent; `worker_tokens`) | Issue a per-worker token. `name`: 1–64 of `[A-Za-z0-9._-]`, not 12 hex characters, unique among non-revoked tokens. `expires_secs`: 1 s to 100 years from now |
| `token_created` | C → A | `token: string`, `info: WorkerTokenInfo` | Sent only after the token is **committed**; the only time the token is ever sent (only its SHA-256 is stored) |
| `token_list` | A → C | none (`worker_tokens`) | List per-worker tokens |
| `token_list_report` | C → A | `tokens: [WorkerTokenInfo]` (oldest first), `shared_token_enabled: bool`, `shared_token_workers: [WorkerRef]` | Never contains a secret or hash |
| `token_revoke` | A → C | `token: string` (`worker_tokens`) | Revoke by id, by the name of a non-revoked token, or by a full token string. The token is refused at once, every worker session using it is ended (its running tasks requeued as on any disconnect) and its data connections closed. Repeating it with the id is harmless |
| `token_revoked` | C → A | `info: WorkerTokenInfo`, `disconnected: usize` | Sent after the revocation is **committed** and the ended sessions were torn down (up to 5 s) |

Data-connection requests and replies (`missing`, `missing_reply`,
`put_blob`, `put_manifest`, `upload_offset`, `stored`, `get_blob`,
`get_manifest`, `sending`) are listed in
[TRANSFER_PROTOCOL.md](TRANSFER_PROTOCOL.md#operations).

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
| `features` | [string] | 1.1: protocol capabilities, e.g. `artifacts`, `gpus` (default `[]`, omitted when empty) |
| `gpus` | [GpuInfo] | 1.2: GPU inventory (default `[]`, omitted when empty); ignored without the `gpus` feature |
| `cpu_model` | string | 1.3, informational: CPU model name (absent when unknown; truncated to 128 bytes) |

`GpuInfo`: `index` (u32, the vendor's device index, i.e. the `nvidia-smi`
index in PCI bus order), `name` (string), `vram_mb` (u64, 0 = unknown or
shared, as on Apple Silicon), `kind` (`cuda`, `metal` or `generic`), and in
1.3, informational and absent when unknown: `uuid` (NVIDIA `GPU-…`),
`driver` (driver version) and `compute_capability` (e.g. `8.9`). The
coordinator keeps the first device per index, at most 64 devices, and
truncates names to 128 bytes and the 1.3 strings to 64 bytes.

The 1.3 fields need no feature string: they only describe the machine, an
older coordinator ignores them, and an older worker omits them. A 1.3 worker
also adds tags for the model servers on its `PATH` (`llama.cpp`, `vllm`,
`mlx`; see [services.md](services.md)).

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
| `inputs` | digest? | null | 1.1: input manifest in the hub; rejected at submit unless the manifest and every blob are there (then pinned `job:<id>`). Incompatible with `cwd` |
| `collect` | [string] | [] | 1.1: output glob patterns, validated at submit (at most 64) |
| `max_output_bytes` | u64? | null | 1.1: output limit per task (default 16 GiB) |
| `gpus` | u32 | 0 | 1.2: whole GPUs reserved per task (at most 64) |
| `vram_mb` | u64 | 0 | 1.2: eligibility: every assigned GPU has at least this much VRAM (requires `gpus ≥ 1`; devices with unknown VRAM never qualify) |
| `after` | [u64] | [] | `dependencies`: jobs that must finish with every task succeeded before any task of this job is scheduled |
| `inputs_from` | [u64] | [] | `dependencies`: like `after`, and every task's workspace gets each of these jobs' collected outputs at `deps/<job id>/<task index>/<path>`. Incompatible with `cwd` |

The three 1.1 fields are omitted from the JSON when unset, so a job without
artifacts serialises exactly as in 1.0. A job with `inputs`, `collect` or
`inputs_from` is only placed on workers whose `NodeInfo.features` contains `artifacts`
(otherwise `blocked_reasons` says `needs artifact support: no connected
worker runs ComputeMesh 1.1+ with artifacts enabled`). The two 1.2 fields
are likewise omitted when 0; a job with `gpus > 0` is only placed on a
worker with the `gpus` feature that has that many free devices with enough
VRAM (otherwise e.g. `needs 2 gpus with 16000 MiB VRAM: no connected
worker has them`).

**Dependencies** (`after`, `inputs_from`, omitted when empty). At submit,
at most 128 entries in the two lists together (repeats included) and at
most 64 distinct dependencies; the coordinator stores both lists sorted
and without repeats. Each dependency must be an existing job (so it was
submitted earlier and has a lower id: a job cannot depend on itself and
cycles cannot be formed), must not have finished without succeeding, and an
`inputs_from` job must `collect` something. Anything else is an `error`
reply and nothing is created. The job is committed and acknowledged at
once, but stays pending (`blocked_reasons`: `waiting for job 12 (3/10
tasks done)`, never an eligibility reason or `no_eligible_worker`) until
every dependency finished with all tasks succeeded. If one fails, is
cancelled, or is gone, the coordinator cancels the job (`cancel_reason`
says why) and, transitively, the jobs that depend on it. A dependency is
never deleted by retention while an unfinished job depends on it. For
`inputs_from`, once the dependencies succeeded the coordinator writes one
input manifest combining the job's own `inputs` with every output manifest
of every task of each `inputs_from` job (`blocked_reasons`: `preparing the
outputs of job 12 as inputs` meanwhile), pins it and its blobs `job:<id>`,
and sends it as `TaskSpec.inputs`. Only that manifest is new: the files are
the blobs the dependencies already published. The combined manifest obeys
the manifest limits (at most 1,000,000 entries, 256 MiB, paths of at most
1024 bytes after the `deps/<job>/<index>/` prefix, no path also used by the
job's own inputs); if it cannot be built, the job is cancelled with that
reason.

`TaskSpec` (in `assign`): `job`, `slot` (0-based position in the job),
`index` (the `{i}` value), `attempt` (1-based: failed attempts + losses +
1), `lease` (u64, default 0), `command` (already rendered), `cpus`,
`timeout_secs`, `cwd`, `env`, and in 1.1 (omitted when unset) `inputs`,
`collect`, `max_output_bytes` copied from the job, and in 1.2 `gpus`:
the `GpuInfo.index` values of the devices reserved for this assignment
(omitted when empty). The worker sets `CUDA_VISIBLE_DEVICES` and
`CMESH_GPUS` to them (comma-separated) and `CUDA_DEVICE_ORDER=PCI_BUS_ID`.

`TaskResult` (in `task_done`): `job`, `slot`, `index`, `attempt`, `lease`
(must be copied from the `TaskSpec`), `worker` (name), `success`,
`exit_code` (null if the task timed out, was killed by a signal, was
aborted, or never started), `duration_ms`,
`stdout_tail`, `stderr_tail` (last 8 KiB each, lossy UTF-8), `error`
(e.g. `"timed out after 60s"`, `"failed to start: …"`, `"cancelled"`,
`"collecting outputs: …"`, `"outputs rejected: …"`), and in 1.1 `outputs`
(digest of the output manifest; omitted when null). The coordinator keeps
`outputs` only in an accepted, successful result whose manifest and blobs
it verified; see [failure-semantics.md](failure-semantics.md#outputs).
In 1.3 (1.3.0-rc.7 and later), `started` (bool, omitted when unknown):
`false` when the worker knows the task's process never started (no free
port, no workspace, inputs not fetched or staged, a failed spawn, a broker
`refused` result), `true` once it has. A missing `started` is read as
started, so results of older workers are counted as before, and an older
coordinator ignores the field. A service replica's attempt with
`started: false` is retried but is not counted in `restarts`.
From 1.6, `usage` (omitted when unknown): what the task's
processes used, as `cpu_ms` and `peak_mem_mb`, each optional. See
[platforms.md](platforms.md#what-a-task-used).

`WorkerView`: `id`, `info`, `addr`, `busy_slots`, `reserved_mem_mb`,
`running`, `completed`, `failed`, `connected_secs`, and in 1.2 `busy_gpus`
([u32], indices reserved by running tasks; omitted when empty).
`running`, `completed`, `failed`, `connected_secs`, and with
`worker_tokens` `token: {id, name?}?`: the per-worker token the worker
connected with (omitted for the shared worker token).

`WorkerTokenInfo`: `id`, `name?`, `created_ms`, `last_used_ms?` (last
successful authentication; written to disk in batches, see
[security-model.md](security-model.md#per-worker-tokens)), `expires_ms?`,
`revoked_ms?` (all Unix milliseconds, omitted when null), `workers:
[WorkerRef]` (connected now). `WorkerRef`: `id`, `name`.

`JobView`: `id`, `name`, `total`, `pending`, `running`, `succeeded`,
`failed`, `cancelled`, `elapsed_ms`, `finished`, `no_eligible_worker`
(workers are connected but none could ever run the job), and since 1.0.1
(both default when absent):

* `durable: bool`: the job is finished **and** its finish mark has been
  committed to the coordinator's database, after every result of the job.
  From 1.5 its outputs are published by then, too. Outcomes seen before this can still be replaced by a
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
  all by one. From 1.5.1 also `waiting for disk space on the coordinator
  to store the outputs of finished tasks`, even if none of the job's
  tasks is queued. Empty otherwise. The text is for humans and may change.

From 1.6 (omitted when empty, so a client cannot tell an older coordinator
from a job that does not wait):

* `wait_reasons: [string]`: why queued tasks are not running yet although a
  connected worker could run them: every slot is busy and which jobs use
  them, too few free slots on one machine, memory or GPUs reserved,
  services that hold what is needed, a failed task waiting for another
  machine, a service replica pausing before its restart. A second entry
  says which older jobs are certain to be served first. A job with only
  these is not blocked. `status` fills it in for the 100 oldest waiting
  jobs, a job report always. The text is for humans and may change.

With the `dependencies` feature (both omitted when empty):

* `depends_on: [u64]`: the job's dependencies (`after` and `inputs_from`,
  sorted, without duplicates).
* `cancel_reason: string?`: set when the coordinator cancelled the job on
  its own, e.g. `dependency job 12 failed (2 of 10 tasks failed)`,
  `dependency job 12 was cancelled`, `dependency job 12 no longer exists`,
  `cannot stage the outputs of its dependencies: …`. Null for a job a user
  cancelled. Stored with the cancel, so it survives restarts.

From 1.4 (absent from older coordinators, which means unknown, not
native):

* `isolation: string?`: the isolation the job asked for, `native` or
  `broker`. A job is never run in a weaker tier.
* `broker_policy: string?`: the broker policy digest of a `broker` job.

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
and `JobView.blocked_reasons`. 1.1 stays on version 2: optional fields
(`NodeInfo.features`, `Welcome.session`, the artifact fields of `JobSpec`,
`TaskSpec` and `TaskResult`, `JobQuery.offset`) plus new message types that
are only sent after `artifacts` was announced. 1.2 stays on version 2 and
only adds optional fields (`NodeInfo.gpus`, `JobSpec.gpus`/`vram_mb`,
`TaskSpec.gpus`, `WorkerView.busy_gpus`), new message types and the `gpus`,
`worker_tokens` and `dependencies` features:

* Per-worker tokens: the optional `WorkerView.token` and the `token_*`
  messages, sent only after `worker_tokens` was announced. A per-worker token
  presented to an older coordinator is simply an `invalid token`.
* Job dependencies: `JobSpec.after`/`inputs_from` and
  `JobView.depends_on`/`cancel_reason`, optional fields gated by the
  `dependencies` feature. A coordinator without it would *silently* run a
  dependent job at once, so the CLI and `Client::submit` refuse to send
  dependencies to it rather than degrade.

**Compatibility of 1.2 with 1.1/1.0**: a 1.0/1.1 worker announces no `gpus`
feature, so a 1.2 coordinator treats it as GPU-less and never sends it a
GPU task (it would not restrict the devices). A 1.2 worker on an older
coordinator just has its inventory ignored. A 1.2 CLI refuses `--gpus` and
`--vram` unless the coordinator announced `gpus`, because an older
coordinator would silently drop the fields and run the task anywhere. Jobs
without GPUs serialise byte-for-byte as in 1.1.

**Compatibility of 1.1 with 1.0.x**, for jobs without artifacts:

* *1.0.x worker or CLI → 1.1 coordinator:* unchanged. The coordinator
  never places artifact jobs on a worker without `artifacts` in
  `NodeInfo.features` (absent from 1.0 workers), sends `session` only as
  an ignored optional field, and never sends new message types unasked.
* *1.1 worker or CLI → 1.0.x coordinator:* unchanged. A 1.1 worker's extra
  `NodeInfo.features` is ignored, it receives no `session` and the missing
  `artifacts` feature stops it from opening data connections; a 1.1 CLI
  sends no artifact field or message unless the feature is present, and
  refuses `--input`/`--collect`/`fetch`/`artifacts` otherwise. Jobs
  without artifacts serialise byte-for-byte as in 1.0.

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

CI tests this promise against the last release of every 1.x since 1.1
(`scripts/test-versions.py`).

The on-disk SQLite schema is versioned separately (`PRAGMA user_version`)
with forward-only migrations; a 1.x coordinator refuses a database written
by a newer schema instead of misreading it. Schema 1 = 1.0.0; schema 2 =
1.0.1 (adds the `submissions` table of idempotency keys); schema 3 = the
release after 1.1 (adds the `worker_tokens` table). 1.1 needs no
migration: job specs and task results are stored as JSON and gain only
optional fields, and artifact pins live in the store's own
`<state_dir>/artifacts/index.db`. (A 1.0.1 coordinator can open a 1.1
database, but would ignore artifact fields of jobs submitted under 1.1;
don't downgrade with artifact jobs in flight.) 1.2 adds one migration,
schema 3 (the `worker_tokens` table for per-worker tokens; an older
coordinator refuses a schema-3 database, so downgrading means restoring
a backup). GPU fields and dependency edges need none: they live in the
job spec JSON. Device reservations, like slot reservations, are never
persisted (a restored running task is requeued and gets devices anew),
and everything derived from dependencies (waiting, release, the
`inputs_from` manifest, cancel reasons) is recomputed on restore. A 1.0.0 database
is migrated in place on first start; after that, 1.0.0 refuses to open it,
so downgrading means restoring a backup of the state directory.
