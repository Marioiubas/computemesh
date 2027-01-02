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

### Broker jobs never fall back to native execution

A broker job runs only on a worker whose broker serves the job's policy
digest. It never runs natively instead:

- **With no such worker**, the job waits and gives a reason.
- **If a worker's broker breaks after the worker registered**, broker tasks
  fail on it. They are not run natively.
- **A worker whose `--broker` is missing or does not work refuses to start.**
  On Windows it refuses before running the named binary.
- **Broker grants without a policy are refused** (1.3.0-rc.10).
  `cmesh submit` refuses `--broker-network`, `--broker-credential` and
  `--broker-mcp` unless `--broker-policy` is given, and the coordinator
  refuses grants on a native job. Up to rc.9 the CLI dropped those flags
  without a policy and ran the job natively.
- **Isolation options after the command are refused** (1.3.0-rc.11).
  Everything after the command's first word belongs to the command, so
  `cmesh submit ./tool.sh --isolation broker` would run `tool.sh` natively
  with two extra arguments. `cmesh submit` and `cmesh service run` refuse
  `--isolation` and the `--broker-*` options there. If the option is the
  command's own, put `--` before the command:
  `cmesh submit -- docker run --isolation process …`. Other cmesh options
  after the command are passed to it with a warning (without one up to
  1.3.0), so put every cmesh option first.

**To see how a job is isolated**, use `cmesh job <id>`: it prints
`isolation: native`, or `isolation: broker` with the policy digest. `cmesh
status` marks broker jobs the same way, and `--json` has `isolation` and
`broker_policy` for every job. This needs a 1.4 coordinator and
client. With an older coordinator the isolation is shown as unknown
(`null` in JSON).

These checks are in the `cmesh` client. **Upgrade every client, not only the
coordinator**: an older `cmesh` (1.3.0-rc.10 or earlier) still drops
misplaced isolation options, and one up to rc.9 still drops grants without a
policy. The coordinator then receives an ordinary native job and cannot
tell. After submitting with an older client, check the job's isolation with
`cmesh job <id>`.

### Which Sandbox versions work

ComputeMesh needs a Sandbox whose broker speaks `broker.exec/v1`. Sandbox has
no releases yet, so these are commits of its repository. Each was tested on
2026-12-28 with ComputeMesh 1.6.2, on ubuntu-24.04 and macos-15:

| Sandbox commit | Broker jobs | `brokerd` dies during a task, macOS | `brokerd` dies during a task, Linux |
|---|---|---|---|
| `3aa9802` and older (to 2026-12-14) | **Refused.** The broker has no `capabilities` command, so a worker given `--broker` will not start. | – | – |
| `cfc27d5` (2026-12-14), the first with `broker exec` | Work | The task's processes keep running | The task fails at once, nothing is left |
| `1893840` (2026-12-15), used in CI for every change | Work | The task's processes keep running | The task fails at once, nothing is left |
| `4ac5a20` (2026-12-20) | Work | The task's processes keep running | The task fails at once, nothing is left |
| `6fefcac` (2026-12-20) | Work | The task fails at once, nothing is left | The task fails at once, nothing is left |
| `73c0caf` (2026-12-23) | Work | The task fails at once, nothing is left | The task fails at once, nothing is left |
| `60b4208` (2026-12-28) | Work | The task fails at once, nothing is left | The task fails at once, nothing is left |

- **"Work" means that the broker tests pass** (`tests/broker.rs`): outputs,
  no writes outside the workspace, the environment, the policy digest,
  timeout and cancel with no process left, the output of stopped tasks, and
  no native run when the broker breaks. They use a policy without network,
  credentials or MCP servers, so those grants are not covered.
- **On macOS, `6fefcac` or newer is the better choice**, because of the
  `brokerd` column.
- **What newer versions add is not used.** From `4ac5a20` on in this table,
  `broker capabilities` lists `features`; `fencing/v1` and `leases/v1` are
  there from `73c0caf` on. ComputeMesh does not read the list and sends the
  same request to every version. It asks only for the `broker` tier.
- **Versions in between and newer ones** are not tested, but a worker checks
  its broker's contract when it starts.

`scripts/test-sandbox-versions.py` runs these tests. CI does so when the
broker backend or its tests change.

### Ubuntu 26.04: do not add Sandbox's `broker-bwrap` profile

Ubuntu 23.10 and newer let a program create the sandbox only if an AppArmor
profile allows it.

- **Ubuntu 24.04** has no such profile for `bwrap`. Install the one that
  Sandbox ships.
- **Ubuntu 26.04** has its own profile for `/usr/bin/bwrap`, and isolated
  jobs work without any setup. Do not add `broker-bwrap` from Sandbox: two
  profiles for the same program cancel each other, and then `bwrap` fails
  for every program on the computer. Isolated tasks fail with `bwrap:
  loopback: Failed RTM_NEWADDR: Operation not permitted`; they do not run
  without isolation.

If `broker-bwrap` is on a 26.04 host, for example after an upgrade from
24.04, remove it:

```bash
sudo apparmor_parser -R /etc/apparmor.d/broker-bwrap && sudo rm /etc/apparmor.d/broker-bwrap
```

Tested on 2027-01-01 with ComputeMesh 1.7.0 and Sandbox `1893840` and
`60b4208`: on a Mac mini with Ubuntu 26.04 and on GitHub's ubuntu-26.04, where
the jobs failed with both profiles and worked again after the removal.

### What the broker sandbox does not do

Found by the independent broker acceptance of 1.3.0-rc.9 (Sandbox
`1893840`, `macos-seatbelt`). They are properties of the sandbox and of how
a worker is deployed, not fallbacks to native execution.

- **Reads are not confined to the workspace.** The sandbox blocks writes
  outside the workspace and network access outside the policy's grants, but
  a sandboxed task can read whatever the worker's user can read, apart from
  the paths in Sandbox's own deny list. That includes the artifact cache of
  every worker that user can read on the machine, which holds other jobs'
  inputs, and, if the coordinator runs as the same user, the coordinator's
  state directory and its admin token.
  - Run broker workers as a dedicated user that owns nothing else.
  - Never run a broker worker as the coordinator's user.
  - In `broker.toml`, add to `filesystem.deny_read`: the coordinator's state
    directory, if it is on the same machine, and the `artifacts` directory
    inside the state directory of **every** worker on the machine.
  - **Never deny a worker's whole state directory.** Task workspaces are in
    it (`workspaces`), so every broker task on that worker would fail.
    (The 1.3.0-rc.10 documentation wrongly advised this.)
  - **Running tasks' workspaces stay readable with that list.** They hold
    the inputs, outputs and working files of every task running at that
    moment, native ones included. To protect the workspaces of a worker
    that does **not** use this `broker.toml`, deny its whole state
    directory here, not only its `artifacts`.
  - **Tasks running at the same time on one broker worker, or on workers
    that share a `broker.toml`, can read each other's files.** No deny list
    prevents that. For jobs that must not see each other, use separate
    workers, each with its own `broker.toml` that denies the others' state
    directories. `--slots 1` limits a worker to one task at a time.
- **The environment is the job's plus Sandbox's baseline.** Only the job's
  `--env` variables are passed from ComputeMesh, but Sandbox adds its own
  baseline (`HOME`, `PATH`, proxy variables for brokered egress).
- **On macOS, before Sandbox `6fefcac`: if `brokerd` dies mid-task, the
  sandboxed processes keep running.** The task's timeout and cancel are
  reported as done, but the processes outlive them until they exit. They
  stay inside the sandbox, so nothing escapes; restart the broker service
  and, if needed, end them by hand. A task without `--timeout` can stay
  `running` for up to 24 hours, the cap on untimed broker tasks, so give
  broker tasks a `--timeout`. On Linux, and on macOS from `6fefcac` on, the
  processes are stopped and the task fails at once
  ([versions](#which-sandbox-versions-work)).
- **`broker capabilities` does not validate `broker.toml` fully.** A worker
  can advertise a policy its broker then refuses for every job; those tasks
  fail and use up attempts. Check a new policy with a test job.
- **A worker whose broker breaks keeps receiving broker tasks** until it
  reconnects. They fail (never run natively) and use up attempts; restart
  the worker after fixing the broker.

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
  A different Sandbox revision or host may differ: on Linux, Sandbox
  `4ac5a20` and newer can also limit the process count, memory and CPU of a
  whole session (`aggregate`). Check `broker capabilities` on the host
  itself.
- **Not passed today.** ComputeMesh does not pass CPU, memory or file
  limits to the broker. Only the wall clock is requested. The backend's
  per-process limits apply as its policy sets them.

## What a task used

The worker measures each native task, and `cmesh job` shows the result:
`cpu` is the CPU time of all its processes, `mem` the most memory they held
together at one time. Use them to choose `--cpus` and `--mem`. They limit
nothing, and the scheduler does not read them. The worker, the coordinator
and the client must all be 1.6 or newer.

| | Linux and macOS | Windows |
|---|---|---|
| How | The worker looks at the task's process group once a second (macOS: every 0.1 s during the first second). For CPU time it also asks the system when the task ends | The task's Job Object counts everything |
| Memory that counts | Linux: private and shared memory, without mapped files. macOS: the "memory" of Activity Monitor | Committed memory, which can be more than what is in use |
| Can be too low | A peak between two looks is missed. So is a process that left the task's process group (`setsid`) | No |

- **Leave room above `mem`.** On Linux and macOS it is a lower bound, and
  the next input can need more.
- **Very short tasks** may have no `mem`. On Linux they can instead show the
  largest single process.
- **Mapped files do not count**, for example a model that llama.cpp maps. The
  system can drop them from memory, but the task is slow without them.
- **GPU memory is not measured.** On Apple silicon it is part of the
  machine's memory and may be counted there.
- **Not for broker tasks:** the worker only sees the broker's client.
- **A failed or timed-out task is measured too.** A cancelled one is not.
- `cpu` divided by the run time tells how many CPUs were busy on average.

## Verification status

| Platform | Native suite | Broker suite (real Sandbox, required mode) |
|---|---|---|
| Linux (ubuntu-24.04) | CI | CI `broker` job (Sandbox pinned in `ci.yml`) |
| Linux (ubuntu-26.04) | Not run | CI `broker` job |
| macOS (macos-15; locally aarch64) | CI | CI `broker` job; also run locally |
| Windows | CI (`tests/windows.rs`, including refusing `--broker`) | Not applicable: refused |
