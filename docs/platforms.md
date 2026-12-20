# Platform capabilities (1.3)

What ComputeMesh does on each operating system, and what it refuses. When a
security or isolation requirement cannot be met, ComputeMesh says no: it
never quietly runs the work with weaker protection.

## Execution

| Capability | Linux | macOS | Windows |
|---|---|---|---|
| Native tasks, services | Yes | Yes | Yes |
| Process-tree cleanup (timeout, cancel, lost worker) | Process group | Process group | Job Object |
| `--isolation broker` (Sandbox `broker.exec/v1`) | Yes, via Sandbox's `linux-native` backend (bubblewrap) | Yes, via Sandbox's `macos-seatbelt` backend | **Refused.** A worker given `--broker` will not start. |
| Services under `--isolation broker` | Refused at submit | Refused at submit | Refused at submit |
| GPUs under `--isolation broker` | Refused at submit (the sandbox does not isolate GPUs) | Refused at submit | Refused at submit |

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

| Limit | Linux backend | macOS backend (`macos-seatbelt`) |
|---|---|---|
| Wall clock (`--timeout`; untimed jobs are capped at 24 hours) | Enforced for the whole sandboxed session | Enforced for the whole sandboxed session |
| CPU seconds, file size, open files | Whatever that host's `broker capabilities` reports | Per process (`broker capabilities`: `per_process`) |
| Memory | Whatever that host's `broker capabilities` reports | **Not enforced** (`unsupported`) |
| Process count | Whatever that host's `broker capabilities` reports | **Not enforced** (`unsupported`) |

- **ComputeMesh adds no limits of its own.** It passes only the wall-clock
  limit to the broker. It never advertises enforcement the backend lacks.
- **How to check a host:** run `broker capabilities` on it. The CI `broker`
  job prints this for every run.
- **Linux limits not yet recorded.** The Linux backend's per-limit report is
  not written down here. Read it from that host's `broker capabilities`.

## Verification status

| Platform | Native suite | Broker suite (real Sandbox, required mode) |
|---|---|---|
| Linux (ubuntu-24.04) | CI | CI `broker` job (Sandbox pinned in `ci.yml`) |
| macOS (macos-15; locally aarch64) | CI | CI `broker` job; also run locally |
| Windows | CI (`tests/windows.rs`, including refusing `--broker`) | Not applicable: refused |
