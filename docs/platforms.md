# Platform capabilities (1.3)

What ComputeMesh does on each operating system, and what it refuses. When a
security or isolation requirement cannot be met, ComputeMesh says no: it
never quietly runs the work with weaker protection.

## Execution

| Capability | Linux | macOS | Windows |
|---|---|---|---|
| Native tasks, services | Yes | Yes | Yes |
| Process-tree cleanup (timeout, cancel, lost worker) | Process group | Process group | Job Object |
| Exec health-check tree ended when the check ends or is abandoned | Process group | Process group | Job Object |
| `--isolation broker` (Sandbox `broker.exec/v1`) | Yes, via Sandbox's `linux-native` backend (bubblewrap) | Yes, via Sandbox's `macos-seatbelt` backend | **Refused.** A worker given `--broker` will not start. |
| Services under `--isolation broker` | Refused at submit | Refused at submit | Refused at submit |
| GPUs under `--isolation broker` | Refused at submit (the sandbox does not isolate GPUs) | Refused at submit | Refused at submit |

### Isolation tiers beyond `broker` (proposal, not in 1.3.0)

`--isolation container` and `--isolation microvm` name two further Sandbox
tiers ([ADR 0005](decisions/0005-isolation-tiers.md)). **No released Sandbox
offers either**, so today such a job waits. `cmesh status --hardware` shows
what each worker's broker offers, its KVM state, and why the rest is
unavailable.

| | `broker` | `container` | `microvm` |
|---|---|---|---|
| Needs | Linux or macOS | What the broker reports | KVM usable by the worker's user |
| Task runs in | The workspace itself | The workspace itself | A copy of it |
| `--collect` | Patterns | Patterns | Exact file paths only |
| MCP servers | Yes | Yes, each in its own session of the same tier | Refused at submit |

A job runs in exactly the tier it names. When no worker offers it, the job
waits with the reason. It never runs in a weaker tier, nor in a stronger one.

### Broker jobs never fall back to native execution

A broker job runs only on a worker whose broker serves the job's policy
digest. It never runs natively instead:

- **With no such worker**, the job waits and gives a reason.
- **If a worker's broker breaks after the worker registered**, broker tasks
  fail on it. They are not run natively.
- **A worker whose `--broker` is missing or does not work refuses to start.**
  On Windows it refuses before running the named binary.

## Reservations are not limits

`--cpus`, `--mem`, `--min-mem`, `--gpus` and `--vram` are **scheduling
reservations**. The scheduler places a task only where the amount is free,
and holds it while the task runs. They are bookkeeping, **not enforced
limits**. A task can use more CPU or memory than it reserved, natively or
under the broker.

Under the broker, the following limits are **enforced**:

| Limit | Linux backend (`linux-native`) | macOS backend (`macos-seatbelt`) |
|---|---|---|
| Wall clock (`--timeout`; untimed jobs are capped at 24 hours) | Enforced for the whole sandboxed session | Enforced for the whole sandboxed session |
| CPU seconds, file size, open files | Per process | Per process |
| Memory | Per process (`memory_bytes: per_process`) | **Not enforced** (`unsupported`) |
| Process count | **Not enforced** (`unsupported`) | **Not enforced** (`unsupported`) |

- **ComputeMesh adds no limits of its own.** It passes only the wall-clock
  limit to the broker. It never advertises enforcement the backend lacks.
- **How to check a host:** run `broker capabilities` on it. The CI `broker`
  job prints this for every run.
- **Source of these values.** They are what `broker capabilities` reported
  for Sandbox `1893840` in CI on ubuntu-24.04 and macos-15 (2026-12-20).
  A different Sandbox revision or host may differ. Check `broker
  capabilities` on the host itself.
- **Not passed today.** ComputeMesh does not pass CPU, memory or file
  limits to the broker. Only the wall clock is requested. The backend's
  per-process limits apply as its policy sets them.

## Verification status

| Platform | Native suite | Broker suite (real Sandbox, required mode) |
|---|---|---|
| Linux (ubuntu-24.04) | CI | CI `broker` job (Sandbox pinned in `ci.yml`) |
| macOS (macos-15; locally aarch64) | CI | CI `broker` job; also run locally |
| Windows | CI (`tests/windows.rs`, including refusing `--broker`) | Not applicable: refused |
