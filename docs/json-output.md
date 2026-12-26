# JSON output (`--json`)

From 1.3, the `cmesh` commands that report or change cluster state take
`--json`. With it they print **exactly one JSON document on one line on
stdout**, and nothing else there. Warnings, upload progress and other
messages for people still go to stderr. This is the supported way for
programs (IntelligenceOS, CodeProof adapters, scripts) to read ComputeMesh
state; the human tables may change at any time.

```sh
cmesh status --json | jq '.workers[] | {name, busy_slots, slots}'
id=$(cmesh submit --json -r 0:99 -- ./sim {i} | jq .job_id)
cmesh wait --json "$id" | jq -r .job.state      # succeeded | failed | cancelled
```

## Schema and compatibility

Every document starts with two fields:

```json
{"schema":"computemesh.cli/v1","kind":"status", ...}
```

- `schema` is `computemesh.cli/v1` for every 1.x release that has `--json`.
- `kind` says which shape follows (see the table below).

Within `v1`:

- **Fields may be added**, to any object. Ignore fields you don't know.
- **Existing fields keep their name, type and meaning.**
- **Optional values are always present**, as `null` when unknown or not
  asked for, so `doc["field"]` never fails on a known field.
- Enumerations (`state`, `status`, `replica`) may gain new values. Treat an
  unknown value as "not finished / not ready".
- A breaking change gets a new schema id (`computemesh.cli/v2`), announced
  in the changelog.

The JSON schema is separate from the wire protocol ([protocol.md](protocol.md)):
it is built from the coordinator's replies by the CLI, and stays the same
even when the protocol grows. Not every protocol field is exposed (worker
network addresses, leases and the 1.0 `no_eligible_worker` flag are left
out).

## Commands

| Command | `kind` on success | Exit code |
|---|---|---|
| `cmesh status --json` | `status` | 0 |
| `cmesh job <id> --json [--failed] [--output] [--limit N]` | `job` | 0 |
| `cmesh wait <id> --json` | `job` (when the outcome is complete) | 0 if `state` is `succeeded`, else 2 (`failed` or `cancelled`) |
| `cmesh submit --json …` | `submitted` (`job` is `null`) | 0 |
| `cmesh submit --json --wait …` | `submitted` (with the finished `job`) | as `wait` |
| `cmesh cancel <id> --json` | `cancelled` | 0 |
| `cmesh service run --json …` | `submitted` | 0 |
| `cmesh service list --json` | `services` | 0 |
| `cmesh service stop <id> --json` | `cancelled` | 0 |
| `cmesh doctor --json` | `doctor` | 0, or 1 if a check failed |
| any of these, on failure | `error` | 1 |

`--wait` and `wait` print nothing until the job is complete: with a 1.0.1+
coordinator, until its outcome is committed to disk (`durable: true`). They
poll every 300 ms, as the text mode does.

Usage errors (an unknown flag, a missing argument) are reported by the
argument parser before any command runs: text on stderr, exit 2, **no JSON
document**. Check for an empty stdout.

## Documents

### `error`

```json
{"schema":"computemesh.cli/v1","kind":"error","error":"connecting to 10.0.0.5:7878: …"}
```

`error` is the same text the human mode prints after `error:` on stderr
(which it also still prints). It is for people and logs; don't match on it.

### `status`

```json
{
  "schema": "computemesh.cli/v1", "kind": "status",
  "workers": [Worker, …],
  "jobs": [Job, …],
  "jobs_omitted": 0
}
```

`jobs` holds every unfinished job and the most recent finished ones;
`jobs_omitted` counts older finished jobs left out (look them up with
`cmesh job <id>`).

### `job`

```json
{
  "schema": "computemesh.cli/v1", "kind": "job",
  "job": Job,
  "tasks": [Task, …],
  "tasks_truncated": false
}
```

`tasks` follows `--failed` and `--limit`, and is empty for `cmesh wait`.
`tasks_truncated` is true when more tasks matched than were returned.

### `submitted`

```json
{"schema":"computemesh.cli/v1","kind":"submitted","job_id":12,"tasks":100,"job":null}
```

`tasks` is the number of tasks (replicas, for a service). `job` is the
finished `Job` with `submit --wait`, else `null`.

### `services`

```json
{"schema":"computemesh.cli/v1","kind":"services","services":[Service, …]}
```

Running services only (stopped ones are finished jobs; see `status`).

### `cancelled`

```json
{"schema":"computemesh.cli/v1","kind":"cancelled","job_id":12}
```

### `doctor`

```json
{
  "schema": "computemesh.cli/v1", "kind": "doctor",
  "version": "1.6.0",
  "checks": [{"section": "Machine", "level": "ok", "name": "cpu", "detail": "Apple M4, 10 logical CPUs"}, …]
}
```

`level` is `ok`, `info`, `warn` or `fail`. `version` is the `cmesh` that ran
the checks. Check names and details are for people.

## Objects

### Worker

| Field | Type | Meaning |
|---|---|---|
| `id` | integer | Coordinator-assigned, unique while the coordinator runs |
| `name` | string | `--name`, default the hostname |
| `os`, `arch` | string | e.g. `linux`, `x86_64` |
| `cpus` | integer | Logical CPUs |
| `cpu_model` | string \| null | e.g. `AMD Ryzen 9 7950X`; null from pre-1.3 workers |
| `slots`, `busy_slots` | integer | Task slots and how many are in use |
| `mem_mb` | integer | Memory offered; `0` if it could not be detected |
| `reserved_mem_mb` | integer | Reserved by running tasks. **Bookkeeping, not a limit** |
| `tags` | string[] | `--tag` values plus automatic ones (`cuda`, `metal`, `llama.cpp`, `vllm`, `mlx`) |
| `gpus` | Gpu[] | |
| `running` | integer | Tasks running now |
| `completed`, `failed` | integer | Task attempts finished since it connected |
| `connected_secs` | integer | |
| `token` | `{id, name}` \| null | The per-worker token it joined with; null for the shared token |
| `broker` | `{contract, policy_digest}` \| null | The Sandbox broker the worker offers for `--isolation broker` jobs; null: native execution only |

### Gpu

| Field | Type | Meaning |
|---|---|---|
| `index` | integer | Device index on that worker |
| `name` | string | |
| `kind` | string | `cuda`, `metal`, … (may be empty from old workers) |
| `vram_mb` | integer | |
| `busy` | boolean | Reserved by a running task |
| `uuid`, `driver`, `compute_capability` | string \| null | NVIDIA only, from 1.3 workers |

### Job

| Field | Type | Meaning |
|---|---|---|
| `id`, `name` | | |
| `state` | string | See below |
| `finished` | boolean | Every task reached a final status |
| `durable` | boolean | The outcome is committed to the coordinator's database |
| `service` | boolean | The job is a service |
| `total`, `pending`, `running`, `succeeded`, `failed`, `cancelled` | integer | Task counts |
| `elapsed_ms` | integer | |
| `blocked_reasons` | string[] | Why it cannot be placed now, e.g. `requires tag gpu: no connected worker has it`, or that finished tasks wait for disk space on the coordinator (then `state` is `running`). Text for people |
| `wait_reasons` | string[] | Why its queued tasks are not running yet although a connected worker could run them, e.g. `every slot it could use is busy (8 on 2 machines): job 12 uses 8`. It does not change `state`: such a job is `pending`, or `running` if other tasks of it run. `status` fills it in for the 100 oldest waiting jobs, `job` always. Empty from an older coordinator. Text for people. From 1.6 |
| `depends_on` | integer[] | Jobs it waits for (`--after`, `--inputs-from`) |
| `cancel_reason` | string \| null | Set when the coordinator cancelled it (a dependency failed); null when a user cancelled it |
| `endpoints` | string[] | Services: `host:port` of each ready replica |
| `restarts` | integer | Services: replica restarts so far. A restart is counted when it becomes due: when a replica exits, when its worker is lost, and when a coordinator restart finds it running. An attempt whose process never started is not counted (1.3.0-rc.7 and later workers). It is the sum over the service's replicas, and is counted per replica: each replica contributes at least its actual starts minus one. A replica contributes one more than that while it waits for its next start (restart backoff, or no worker free), and keeps it if the service is stopped in that gap; so a service with several replicas waiting can be that many ahead. Each replica can also contribute one more per coordinator crash or lost worker that falls between its start being committed and the worker starting the process. See [failure semantics](failure-semantics.md#service-replica-starts-and-restarts-13-services). |
| `isolation` | string \| null | `native` or `broker`: what the job asked for. It is never run in a weaker tier. Null when the coordinator is 1.3.0 or older and does not report it: unknown, **not** native. From 1.4 |
| `broker_policy` | string \| null | The policy digest (`sha256:…`) a broker job is authorised against; null for a native job. From 1.4 |

`state` is one word for where the job stands:

| `state` | When |
|---|---|
| `pending` | Not finished, nothing running, nothing reported blocking it |
| `blocked` | Not finished, nothing running, and the coordinator reports why it cannot be placed |
| `running` | At least one task (replica) is running |
| `succeeded` | Finished, no task failed or was cancelled |
| `failed` | Finished, at least one task failed |
| `cancelled` | Finished, none failed, at least one was cancelled (by a user or the coordinator) |

A running service stays `running`; use `endpoints` (or `Service.ready`) to
tell whether it serves.

### Task

| Field | Type | Meaning |
|---|---|---|
| `slot` | integer | Position in the job, from 0 |
| `index` | integer | The `{i}` value |
| `status` | string | `pending`, `running`, `succeeded`, `failed`, `cancelled` |
| `attempts` | integer | Batch tasks: failed attempts so far. Service replicas: exits so far, whatever the exit code; an attempt whose process never started is not counted (1.3.0-rc.7 and later workers). Restarts after a lost worker or a coordinator restart are not counted here; they appear only in the service's `restarts`. |
| `worker` | string \| null | Worker of the current or last attempt |
| `exit_code` | integer \| null | Of the last finished attempt; null if it never exited (spawn failure, timeout, killed) |
| `duration_ms` | integer \| null | Of the last finished attempt |
| `cpu_ms` | integer \| null | CPU time of the last finished attempt, all its processes together. Null if unknown: a worker or coordinator older than 1.6, broker tasks, a process that never started. See [what a task used](platforms.md#what-a-task-used). From 1.6 |
| `peak_mem_mb` | integer \| null | The most memory, in MiB, that all processes of the last finished attempt held at one time. Null if unknown, which includes tasks too short to be looked at. From 1.6 |
| `error` | string \| null | Why the last attempt could not run |
| `stdout_tail`, `stderr_tail` | string \| null | The last few KiB of output; null unless `--output` was given |
| `replica` | string \| null | Services: `starting`, `ready` or `unhealthy` |
| `endpoint` | string \| null | Services: `host:port` once the replica has a port |

### Service

| Field | Type | Meaning |
|---|---|---|
| `id`, `name` | | |
| `state` | string | `pending`, `blocked` or `running` (as for Job) |
| `replicas` | integer | Replicas asked for |
| `ready` | integer | Replicas whose health check passes (or that have started, for a service without `--health`), with or without an endpoint. Up to 1.3.0-rc.9 this counted endpoints only, so a service without `--port` showed 0 |
| `restarts` | integer | |
| `endpoints` | string[] | `host:port` of the ready replicas |
| `blocked_reasons` | string[] | |
| `wait_reasons` | string[] | As for Job. From 1.6 |

## What it does not do yet

- **No event stream.** Poll `status` or `job`; a `Watch` stream is planned
  for a later release.
- **No HTTP API.** The versioned management API is planned for a later
  release; it will reuse these shapes.
- `fetch`, `token`, `artifacts`, `worker` and `coordinator` have no
  `--json` yet.
