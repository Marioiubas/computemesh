# ComputeMesh

[![CI](https://github.com/Marioiubas/computemesh/actions/workflows/ci.yml/badge.svg)](https://github.com/Marioiubas/computemesh/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/computemesh.svg)](https://crates.io/crates/computemesh)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
![Rust 1.89+](https://img.shields.io/badge/rust-1.89%2B-orange.svg)

**Turn the computers you already own into one compute cluster for batch
jobs.**

Run a single binary on your laptop, your desktop tower and that Mac mini in
the corner. Submit a batch of work once; ComputeMesh spreads it across every
machine according to its hardware, survives machines (and itself) crashing,
and tells you what failed and why.

```bash
cmesh submit --input ./sweep.py --collect 'out/*.json' -r 0:999 --wait \
  -- python3 sweep.py --seed {i} --out out/{i}.json
cmesh fetch 1          # -> ./cmesh-job-1/<i>/out/<i>.json
```

<p align="center">
  <img src="docs/img/demo.svg" width="860" alt="Terminal recording: cmesh submit spreads 48 one-second tasks over three workers with 4 slots each and finishes in 4.1 seconds, then cmesh status lists the workers and jobs">
</p>

Jobs carry their own files: `--input` files are uploaded once, cached on
every worker and copied into a fresh workspace per task, and `--collect`
outputs come back with `cmesh fetch`. The same works for a Blender render:

```bash
cmesh submit --input ./scene.blend --input ./textures --collect 'renders/*.png' \
  -r 1:300 --wait -- blender -b scene.blend -o ./renders/frame_ -f {i}
cmesh fetch 1          # -> ./cmesh-job-1/<frame>/renders/frame_<frame>.png
```

A task only sees the files shipped with `--input` (or already present on
the worker machine): a path like `scene.blend` without `--input` is looked
up on the worker, not on your machine.

Good fits: Blender/ffmpeg frame rendering, Monte Carlo simulations,
parameter sweeps and backtests, hyper-parameter search, batch inference,
large test matrices: workloads made of many **independent** tasks.

- **Single binary, no services.** No Kubernetes, Docker, Redis or database
  server. State is one SQLite file on the coordinator.
- **Encrypted and authenticated.** TLS 1.3 with the coordinator's
  certificate pinned by fingerprint, and separate tokens for workers and for
  admins.
- **Hardware-aware placement.** Tasks can ask for N CPU slots, a memory
  *reservation*, a minimum machine size, whole **GPUs** (optionally with a
  minimum VRAM), or tags such as `cuda`. Each task goes to the least-loaded
  machine that qualifies; a GPU task gets specific devices that no other
  task holds at the same time.
- **Fault tolerant.** Crashed, frozen or partitioned workers are detected
  and their tasks requeued. Every assignment carries a lease, so a late
  result from a run that no longer owns the task is ignored.
- **Durable.** Jobs survive a coordinator restart; workers reconnect on
  their own and unfinished work resumes.
- **Retries and cancellation.** Failed tasks retry up to `--attempts` times;
  `cmesh cancel` also kills tasks that are already running.
- **Scales to big jobs.** Up to 1,000,000 tasks per job; scheduling cost
  does not grow with queue length (the scheduler alone handles about 3.6
  million task completions per second on an Apple M4; end to end over TLS
  with real processes, about 1,800 tiny tasks per second on one machine. See
  [benchmarks](docs/benchmarks.md)).

Execution is **at-least-once**: a task can run twice, so make tasks
idempotent (write `frame_{i}.png`, don't append to a shared file). See
[failure semantics](docs/failure-semantics.md).

## Install

One binary, `cmesh`, for every role. Install it on each machine:

```bash
# Linux (x86_64, arm64 incl. Raspberry Pi) and macOS: prebuilt binary,
# checked against the release's SHA-256, installed to ~/.local/bin
curl -fsSL https://raw.githubusercontent.com/Marioiubas/computemesh/main/install.sh | sh

# Homebrew, on macOS and Linux
brew install Marioiubas/tap/computemesh

# Any platform with Rust 1.89+
cargo install --locked computemesh
```

Debian and Ubuntu: releases from 1.5.0 also have a `.deb`, with a systemd
unit for the worker. See [docs/packaging.md](docs/packaging.md).

Windows: download `cmesh-<version>-x86_64-pc-windows-msvc.zip` from the
[releases page](https://github.com/Marioiubas/computemesh/releases). To
read the installer before running it, download
[`install.sh`](install.sh) first; `CMESH_VERSION` and `CMESH_INSTALL_DIR`
change what and where it installs.

## Quick start

**1. Start a coordinator** on any one machine:

```console
$ cmesh coordinator
ComputeMesh coordinator listening on 0.0.0.0:7878 (TLS, epoch 1, state in /home/me/.computemesh)

  fingerprint:  sha256:d3a661fa9739a509af5527529d0be131723f6f286a8c5367075c2f60bfb98f7a
  worker token: w_<worker-token>
  admin token:  a_<admin-token>

Join a machine:
  cmesh worker -c <this-host>:7878 -f sha256:d3a661fa… -t w_<worker-token>
  (or give each machine its own, revocable token: cmesh token create --name <machine>)

Use the mesh:
  export CMESH_COORDINATOR=<this-host>:7878 CMESH_FINGERPRINT=sha256:d3a661fa… CMESH_ADMIN_TOKEN=a_<admin-token>
  cmesh submit -r 1:100 --wait -- echo {i}
```

The identity, tokens and job database live in `--state-dir` (default
`~/.computemesh`), so the fingerprint and tokens stay the same across
restarts. [Back it up](docs/backup.md) if losing it would hurt.

**2. Join every machine.** The worker token lets a machine join; it cannot
submit jobs. To also use the coordinator's machine for work, run its worker
as a **separate OS user** (e.g. `sudo useradd -m cmesh-worker` on Linux, or
a second user account on macOS/Windows): tasks run with the worker user's
rights, and a task running as the coordinator's user could read the
coordinator's state directory.

```bash
export CMESH_COORDINATOR=192.168.1.10:7878
export CMESH_FINGERPRINT=sha256:d3a661fa9739a509af5527529d0be131723f6f286a8c5367075c2f60bfb98f7a
export CMESH_WORKER_TOKEN=w_<worker-token>

cmesh worker                                    # all cores, all memory
cmesh worker --slots 6 --memory 32000 --tag blender # 6 slots, offer 32 GB, tagged
cmesh worker --gpu-ids 0,2                      # only offer GPUs 0 and 2
```

or, without environment variables:
`cmesh worker -c 192.168.1.10:7878 -f sha256:d3a6… -t w_<worker-token>`.

**Better: one token per machine.** The shared worker token is convenient,
but revoking it means re-keying every machine. Instead, issue each machine
its own token (with the admin token, from anywhere the CLI runs) and pass
that as `CMESH_WORKER_TOKEN`; workers need no other change:

```bash
cmesh token create --name tower            # prints cmw_… once; only a hash is kept
cmesh token create --name laptop --expires 30d
cmesh token list                           # who uses which token (never secrets)
cmesh token revoke laptop                  # disconnects it now; its tasks are requeued
```

Once every machine has its own token, restart the coordinator with
`--no-shared-worker-token` to refuse the shared one (see
[docs/security-model.md](docs/security-model.md#migrating-off-the-shared-worker-token)).

**3. Submit work** with the admin token. `{i}` is replaced by the task index
and `{job}` by the job id:

```bash
export CMESH_COORDINATOR=192.168.1.10:7878 CMESH_FINGERPRINT=sha256:d3a6… CMESH_ADMIN_TOKEN=a_<admin-token>

cmesh submit -r 1:100 --wait -- echo {i}       # runs in the worker's directory
cmesh submit --input ./sim.py -r 0:999 --cpus 2 --timeout 600 -- python3 sim.py --seed {i}
cmesh submit --input ./train.py --input ./data -r 1:8 --gpus 1 --vram 16000 --mem 12000 \
  -- python3 train.py --fold {i}
```

Without `--input`, a task runs in the directory the worker was started
from, so any file it names must already be on that machine.

`--mem 12000` **reserves** 12 GB per running task (`cmesh job` shows what a
task really used, to choose the number), so a 32 GB machine runs
at most two of them at once. `--min-mem 64000` instead only *filters*
machines by total memory and reserves nothing. Neither is enforced by the
OS. `$CMESH_ATTEMPT`, `$CMESH_TASK_INDEX`, `$CMESH_JOB` and `$CMESH_CPUS`
are set for every task; every other `CMESH_*` variable (including the
tokens) is removed from task environments, and `--env` cannot set one.

Don't put keys or passwords in `--env`: the values are stored unencrypted on
the coordinator and go to whichever worker runs the task. `cmesh` warns when
a name looks like a secret. Tasks also inherit the worker's own environment;
`cmesh worker --env-allow PATH,HOME` limits that to the variables you list.
See [keys and credentials](docs/security-model.md#keys-and-credentials).

If a job cannot be placed, `cmesh status` says why, e.g. `waiting: no
workers connected`, `waiting: requires tag gpu: no connected worker has
it` or `waiting: needs 2 gpus with 16000 MiB VRAM: no connected worker has
them`. If machines could run it but are busy, a `queued: …` line says which
jobs it waits for. `cmesh submit` sends an idempotency key and retries once on a dropped
connection without creating a duplicate; pass `--request-id <ID>` to make
your own retries safe too.

**4. Watch it.**

```text
$ cmesh status
WORKERS  2   slots 0/10 busy   memory 24.0 GiB
  ID   NAME                 PLATFORM         SLOTS       MEM   DONE   FAIL  TAGS
  1    tower                macos/aarch64      0/6      0/8G     16      6  gpu
  2    laptop               macos/aarch64      0/4     0/16G      8      0

JOBS  3
  ID   NAME                     PROGRESS                 DONE  RUNNING   FAIL   ELAPSED
  1    echo frame {i} of job {… [####################]  20/20        0      0     455ms
  2    echo gpu task {i}        [####################]    4/4        0      0       9ms
  3    echo attempt $CMESH_ATT… [####################]    0/3        0      3      14ms

$ cmesh job 3 --failed --output     # failures with their stderr tail
$ cmesh wait 3                      # exit code 2 if any task failed or was cancelled
$ cmesh cancel 3                    # drop pending tasks, kill running ones
```

The output above is from a real run with two workers on one machine (the
coordinator banner has its address and state path changed, and long values
shortened with `…`).

## Examples

Each example starts its own local coordinator and two workers, runs, checks
its result and cleans up; its README shows the same commands against a real
mesh.

| Example | What it shows |
|---|---|
| [Blender render farm](examples/blender-render-farm/) | Renders an animation one frame per task with the `.blend` shipped as an input, then a dependent job builds a contact sheet from the fetched frames (below) |
| [Batch transcode with ffmpeg](examples/ffmpeg-transcode/) | Transcodes a folder of clips one per task and checks each result against its source with `ffprobe` |
| [Python hyper-parameter sweep](examples/python-sweep/) | Trains a model per grid point, collects each result as JSON, and ranks them in a final job that starts when the sweep succeeds |
| [Pipeline](examples/pipeline/) | `--after` and `--inputs-from`, and how a failure cancels the jobs that depend on it |
| [Render-like](examples/render-like/) | A Blender-shaped job using only `sh` and `awk`, so it runs anywhere |
| [Monte Carlo pi](examples/monte-carlo-pi/) and [parameter sweep](examples/parameter-sweep/) | Stdout-only jobs: no inputs or outputs to move |

<p align="center">
  <img src="docs/img/blender-contact-sheet.jpg" width="640" alt="Contact sheet of eight frames rendered by the Blender render farm example: a gold monkey head among coloured cubes and spheres, seen from a camera orbiting the scene">
</p>

## GPUs

Workers find their GPUs on their own: every NVIDIA GPU that `nvidia-smi`
lists (index, name, VRAM; a missing or hung `nvidia-smi` just means no
NVIDIA GPUs), or the integrated GPU of an Apple Silicon Mac. `cmesh worker`
prints what it found. `--gpus N` offers only the first N, `--gpus none`
none, `--gpu-ids 0,2` exactly those indices. On a machine where nothing is
detected (AMD, Intel, …) the same flags *declare* devices with unknown VRAM.
Detected GPUs add tags: `gpu` and `cuda` for NVIDIA, `metal` for Apple
(deliberately not `gpu`, so an upgraded Mac does not start receiving jobs
that used `--require gpu` to mean "has CUDA"); tags you pass are kept.

`cmesh submit --gpus N` reserves N whole GPUs per task; the task sees
`CUDA_VISIBLE_DEVICES` (with `CUDA_DEVICE_ORDER=PCI_BUS_ID`, so indices
match `nvidia-smi`) and `CMESH_GPUS` set to exactly its devices, and no other
GPU task gets them until it ends. `--vram MiB` only uses GPUs with at least
that much memory. Two 1-GPU tasks on a 2-GPU machine run side by side on
different devices; a third waits. Add `--require cuda` if the job needs
NVIDIA rather than any GPU.

Apple Silicon has *unified* memory: it is already offered as the machine's
RAM (`--mem` reserves it), so the GPU reports VRAM as unknown (0) and is
never chosen for a job with `--vram`. Reservations are bookkeeping, like
`--mem`: tasks without `--gpus` are not stopped from opening a GPU.
`--gpus` needs a 1.2+ coordinator (the CLI refuses otherwise) and only
1.2+ workers receive GPU tasks.

## Portable workloads

With `--input`, the files travel with the job: no shared filesystem and no
manual copying. The CLI hashes the inputs and uploads to the coordinator
only the files it does not already have; each worker downloads what its
cache lacks, verifies it, copies it into a fresh per-task workspace and runs
the command there; files matching `--collect` are uploaded back and fetched
with `cmesh fetch`. Re-submitting unchanged inputs uploads nothing.

A real run (coordinator and two workers on one machine; `blender` here is a
small stand-in script shipped as an input, so the example runs anywhere;
progress lines trimmed, digests shortened):

```console
$ cmesh submit --input ./blender --input ./scene.blend --input ./textures \
    --collect 'renders/*.png' -r 1:6 --wait -- ./blender -b scene.blend -o ./renders/frame_ -f {i}
hashing inputs… 4 files, 3.1 MiB
uploading 3.1 MiB / 3.1 MiB
inputs sha256:6c11e0bf…: uploaded 3.1 MiB, skipped 0 B already on the coordinator (deduplicated per whole file)
submitted job 1 (6 tasks)
[##############################] 6/6 done, 0 running, 0 failed, 1.6s
job 1 "./blender -b scene.blend -o ./renders/fr": 6 succeeded, 0 failed, 0 running, 0 pending of 6 (finished in 1.6s)

$ cmesh fetch 1 --out out-1
fetched 6 files (612 B) from 6 task(s) into out-1
$ cat out-1/3/renders/frame_3.png
frame 3 of BLENDER-SCENE v1
3291555531 700000 textures/metal.png
3747993330 2500000 textures/wood.png

$ cmesh submit --input ./blender --input ./scene.blend --input ./textures \
    --collect 'renders/*.png' -r 1:6 --wait -- ./blender -b scene.blend -o ./renders/frame_ -f {i}
hashing inputs… 4 files, 3.1 MiB
inputs sha256:6c11e0bf…: uploaded 0 B, skipped 3.1 MiB already on the coordinator (deduplicated per whole file)
submitted job 2 (6 tasks)
…
$ cmesh artifacts status
ARTIFACT STORE  17 blobs, 3.1 MiB of 256.0 GiB used
  since start: uploaded 3.1 MiB in 17 new blob(s), downloaded 6.1 MiB; 0 data connection(s) open
```

The 6.1 MiB downloaded are one copy of the inputs per worker; the second
job downloaded nothing (both workers had them cached).

* `--input PATH[:DEST]` (repeatable): a file or directory, placed at `DEST`
  in the workspace (default: its name). `--collect PATTERN` (repeatable):
  globs relative to the workspace (`*`, `?`, `[a-z]`, `**`); quote them.
  `--max-output-bytes` caps what one task may return. `--input` and
  `--cwd` are mutually exclusive.
* `cmesh fetch JOB [--out DIR] [--task INDEX] [--flatten] [--force]` writes
  each task's outputs to `DIR/<task index>/<path>`, verifying every file,
  never writing outside `DIR`, never overwriting without `--force`. With
  `--flatten` it writes them to `DIR/<file name>`, which suits rendered
  frames: `out/frame_3.png` instead of `out/3/renders/frame_3.png`. If two
  outputs have the same file name, it lists them and fetches nothing;
  `--force` then keeps the one from the highest task index.
* `cmesh artifacts status` / `cmesh artifacts gc` inspect and clean the
  coordinator's store (`<state-dir>/artifacts`, `--artifacts-max-bytes`).
  Workers keep a cache in `--state-dir` (default `~/.computemesh/worker`,
  limited by `--cache-max-bytes`).
* **Deduplication is per whole file.** An unchanged file is never sent
  again, but changing one byte of a 2 GB `.blend` re-sends all 2 GB. For
  projects dominated by one big file the savings are small; see
  [ARTIFACT_STORE.md](docs/ARTIFACT_STORE.md#what-deduplication-buys-and-what-it-does-not).
* Every byte goes through the coordinator (no worker-to-worker transfer),
  so its disk and network are the bottleneck; put it on the best-connected
  machine. It sends large new inputs to two workers at a time (more if the
  link has room), so that the first ones start sooner. `--input-workers`
  changes the number, 0 means all at once; see
  [TRANSFER_PROTOCOL.md](docs/TRANSFER_PROTOCOL.md#two-workers-at-a-time).
* Outputs are lease-fenced: only the run the coordinator accepts publishes
  its files; a stale or evicted run's uploads are discarded.
* A workspace is a fresh directory, not a sandbox: tasks still run with the
  worker user's full rights.

All of this needs a 1.1 coordinator and 1.1 workers; the CLI refuses these
options against an older coordinator, and artifact jobs wait (with the
reason shown) until a 1.1 worker is connected. Plain jobs work across 1.0
and 1.1 in any combination. Details:
[transfer protocol](docs/TRANSFER_PROTOCOL.md),
[workspaces](docs/WORKSPACE_SEMANTICS.md),
[ADR 0002](docs/decisions/0002-artifact-cli.md).

### Pipelines: `--after` and `--inputs-from`

A job can wait for other jobs, so a render → encode pipeline needs no outer
script. Submit both stages at once:

```console
$ cmesh submit --name render -r 1:8 --collect 'frames/*' -- \
    'mkdir -p frames && echo "frame {i}" > frames/frame_{i}.txt'
submitted job 1 (8 tasks)
$ cmesh submit --name encode --inputs-from 1 --collect video.txt --wait -- \
    "cat deps/1/*/frames/frame_*.txt | sort -t' ' -k2,2n > video.txt"
submitted job 2 (1 tasks)

waiting for job 1 (0/8 tasks done)
[##############################] 1/1 done, 0 running, 0 failed, 898ms
job 2 "encode": 1 succeeded, 0 failed, 0 running, 0 pending of 1 (finished in 898ms)
  depends on job 1
```

* `--after JOB` (repeatable): none of this job's tasks is scheduled until
  `JOB` has finished with **every** task succeeded. If it fails or is
  cancelled, this job is cancelled with the reason (`cmesh job` shows
  `cancelled: dependency job 1 failed (2 of 8 tasks failed)`), and so is
  everything depending on it; `cmesh wait` exits with status 2.
* `--inputs-from JOB` (repeatable): `--after`, plus `JOB`'s collected
  outputs in every task's workspace at `deps/<JOB>/<task index>/<path>`.
  The coordinator copies nothing: it writes one manifest pointing at the
  files `JOB` already published.
* Only existing jobs that have not already failed can be named (so cycles
  are impossible); a job that already succeeded is satisfied at once. A job
  something unfinished depends on is kept past retention until that
  finishes. Dependencies survive a coordinator restart.

Needs a coordinator announcing the `dependencies` feature; the CLI refuses
both options against an older one, which would run the job immediately.
See [examples/pipeline](examples/pipeline) and
[failure semantics](docs/failure-semantics.md#a-dependency-fails-is-cancelled-or-disappears).

### Command reference

| Command | Purpose | Key options |
|---|---|---|
| `cmesh coordinator` | Run the coordinator (one per mesh) | `-l/--listen` (default `0.0.0.0:7878`), `--state-dir`, `--heartbeat-timeout` (15 s), `--rotate-credentials`, `--no-shared-worker-token`, `--max-finished-jobs` (1000), `--finished-ttl-hours` (168), `--durable-fsync`, `--artifacts-max-bytes` (256G), `--artifacts-max-blob-bytes` (64G), `--input-workers` (2) |
| `cmesh token create\|list\|revoke` | Per-worker tokens | `create [--name NAME] [--expires 30d]` (prints the token once), `list`, `revoke <ID\|NAME>` |
| `cmesh worker` | Join as a worker | `-c`, `-f`, `-t` (shared or per-worker token), `-s/--slots`, `--memory` (MiB offered), `--tag`, `-n/--name`, `--state-dir` (`~/.computemesh/worker`), `--cache-max-bytes` (50G), `--keep-workspaces`, `--env-allow NAME,...`, `--gpus N\|none`, `--gpu-ids 0,2` |
| `cmesh submit` | Submit one task per index | `--json`, `-r/--range a:b`, `--step`, `-n/--name`, `--cpus`, `--mem`, `--min-mem`, `--gpus`, `--vram` (MiB), `--require`, `--attempts` (3), `--timeout`, `--cwd`, `-e/--env K=V`, `--allow-secret-env NAME`, `--refuse-secret-env`, `-w/--wait`, `--request-id`, `--input PATH[:DEST]`, `--collect PATTERN`, `--max-output-bytes` (16G), `--after JOB`, `--inputs-from JOB` |
| `cmesh service run\|list\|stop` | Long-running, health-checked replicas (1.3, [docs/services.md](docs/services.md)) | `--json`, `-r/--replicas`, `--port`, `--health http:/path\|tcp\|exec:CMD`, `--start-period` (60), `--runtime llama.cpp --model FILE`, plus `--cpus`, `--mem`, `--gpus`, `--vram`, `--require`, `--input`, `-e` |
| `cmesh fetch <id>` | Download a job's outputs | `-o/--out DIR`, `--task INDEX`, `--flatten` (files directly in `DIR`), `--force` |
| `cmesh artifacts status` / `gc` | Inspect / clean the coordinator's artifact store | `gc --min-idle-secs` (300) |
| `cmesh status` | Workers and jobs, and why stuck jobs wait | `--hardware` (CPU model, GPU driver and compute capability), `--json` |
| `cmesh doctor` | Check this machine's setup and, with `-c -f [-t]`, its connection to a coordinator (1.3) | `--state-dir`, `--json`; exits 1 if a check failed |
| `cmesh job <id>` | One job's tasks | `--failed`, `-o/--output`, `--limit`, `--json` |
| `cmesh wait <id>` | Block until a job finishes and its outcome is committed | `--json` |
| `cmesh cancel <id>` | Cancel a job | `--json` |

For programs, `--json` prints one versioned document (`computemesh.cli/v1`)
instead of the tables: see [docs/json-output.md](docs/json-output.md).

Client commands take `-c/--coordinator` (`CMESH_COORDINATOR`, default
`127.0.0.1:7878`), `-f/--fingerprint` (`CMESH_FINGERPRINT`) and
`-t/--token` (`CMESH_ADMIN_TOKEN`). The worker takes the same `-c` and `-f`
and `-t` from `CMESH_WORKER_TOKEN`. `CMESH_STATE_DIR` sets the
coordinator's state directory and `CMESH_LOG=debug` turns on verbose logs.
`cmesh <command> --help` shows everything.

**The task command is one shell string.** The words after `--` are joined
with spaces and run by `sh -c` (`cmd /C` on Windows), the way `ssh host
cmd` works, so quotes your shell removed are not restored:
`cmesh submit -- sh -c 'sleep 1; echo {i}'` runs `sh -c sleep 1; echo {i}`.
Quote the whole command instead: `cmesh submit -- 'sleep 1; echo {i}'`.
`cmesh submit` warns when it sees an argument this would split.

## How it works

```text
            ┌────────────────── coordinator ──────────────────┐
 cmesh  ─TLS▶ │ scheduler (pure state machine) ── SQLite (WAL) │ ─TLS─ Assign ──▶ worker: laptop (4 slots)
 submit       │   per-job queues, leases,                       │ ─TLS─ Assign ──▶ worker: tower  (6 slots, gpu)
              │   reservations, retries                         │ ◀──── TaskDone ─ worker: mac-mini
              └─────────────────────────────────────────────────┘ ◀──── Heartbeat
```

The scheduler is a synchronous state machine with no I/O, so every rule is
unit- and property-tested in isolation; the coordinator wraps it with TLS
connections and a storage thread that group-commits state changes to
SQLite. Workers run each task with `sh -c` in its own process group
(`cmd /C` in its own Job Object on Windows), keep the last 8 KiB of
stdout/stderr, and kill the whole process tree on timeout, cancel or
disconnect.

Read more:

- [Architecture](docs/architecture.md): components, threading, complexity,
  persistence, alternatives considered.
- [Protocol](docs/protocol.md): framing, every message, versioning and the
  1.x compatibility promise.
- [Failure semantics](docs/failure-semantics.md): exactly what happens on
  every kind of failure.
- [Backup and restore](docs/backup.md): tested scripts for the
  coordinator's state, also while it runs.
- [Security model](docs/security-model.md): trust model, TLS pinning,
  tokens, rotation, non-goals.
- [Benchmarks](docs/benchmarks.md): measured numbers and how to reproduce
  them.
- [1.1 test report](docs/V1.1_TEST_REPORT.md): what the artifact pipeline
  was tested and measured on, and what is not verified yet (multi-machine,
  Windows, power loss). The [render-like example](examples/render-like/)
  is a runnable portable-workload demo.
- [Audit of the v0.1 review](docs/AUDIT.md): what 1.0 fixed and why.

## Failure semantics at a glance

| Event | What happens |
|---|---|
| Task exits non-zero | Retried (back of the queue, on another machine if one can take it) until `--attempts` failures, then `Failed` |
| Task exceeds `--timeout` | Process tree killed; counts as a failed attempt |
| Worker crashes / disconnects | Its tasks are requeued at the front; no attempt used; after 5 such losses a task fails |
| Worker freezes (no heartbeat for `--heartbeat-timeout`) | Evicted and treated like a disconnect |
| Network partition | Coordinator evicts after 15 s, worker kills its tasks after 20 s; a task can run twice for up to 8 s (not with `--heartbeat-timeout 30`) |
| Stale result (evicted worker, old attempt, before a restart) | Ignored: its lease no longer matches |
| `cmesh cancel` | Pending tasks dropped, running tasks killed; nothing is retried |
| Coordinator crash / restart | Acknowledged jobs survive; running tasks rerun; workers reconnect by themselves. A result accepted shortly before the crash may not be committed yet: its task reruns. `cmesh wait` returns only once the outcome is committed (`durable`) |
| Submit interrupted by a crash or network error | `cmesh submit` retries once with the same idempotency key: no duplicate job |
| Disk error on the coordinator | `submit` fails with "job not saved, nothing was run"; already-running work continues from memory |

Details and the reasoning: [docs/failure-semantics.md](docs/failure-semantics.md).

## Security

Anyone with the **admin token** can run any command on every worker, as the
user the worker runs as: treat it like an SSH key. The **worker token** only
lets a machine join (it then sees the commands and input files of the
tasks it is given, and can report false results or outputs for them). All
traffic is TLS 1.3 and clients refuse a coordinator whose certificate
doesn't match the pinned fingerprint. There is no sandboxing and no
multi-tenant isolation; run workers under an account whose rights you are
happy to hand to every admin. Give each machine its own worker token
(`cmesh token create`) so one can be revoked (`cmesh token revoke`) without
touching the others, and once they all have one turn off the shared token
(`--no-shared-worker-token`). Rotate the shared and admin tokens with `cmesh
coordinator --rotate-credentials`. The coordinator prints its tokens only
when it creates them; `cmesh coordinator --show-credentials` prints them
again. `--max-worker-slots N` caps the slots any one worker session can
claim (default 1024); set it to your largest machine's core count.
Full details, including the lack of post-quantum key exchange:
[docs/security-model.md](docs/security-model.md). To report a vulnerability,
see [SECURITY.md](SECURITY.md).

## Platforms

Linux, macOS and Windows are tested in CI (unit and end-to-end tests).
On Windows tasks run under `cmd /C`, each in its own Job Object, so on
timeout, cancel or disconnect every process the task started is killed,
not just the shell (since 1.0.1; 1.0.0 killed only the shell). The
Windows end-to-end suite (`tests/windows.rs`) covers process-tree cleanup;
the broader scheduling and failure tests in `tests/mesh.rs` run on Unix
only.

## How it compares

ComputeMesh is for one person or a small team with a handful of their own
machines and a pile of independent tasks. Mature tools cover more ground;
here is when to pick them instead.

| Tool | Choose it when | Compared with ComputeMesh |
|---|---|---|
| **GNU Parallel** (`--sshlogin`) | A one-off fan-out over machines you can SSH into | No SSH access to the workers needed (they connect out to the coordinator); the queue survives crashes of workers and the coordinator, retries failed tasks, and places tasks by CPU, memory and GPU |
| **Slurm** | You run an HPC cluster: MPI, fair-share between many users, accounting, partitions | One binary and no daemons to configure (no munge, slurmdbd or shared filesystem); runs on macOS and Windows as well as Linux; far fewer scheduling features |
| **HTCondor** | Cycle-scavenging across a large, multi-owner pool with complex matchmaking policies | Much smaller surface: one command, TLS with a pinned fingerprint, setup in minutes; no matchmaking language or multi-owner policies |
| **Ray** | Your workload is Python code: distributed functions, actors, a shared object store, ML libraries | Runs any command (Blender, ffmpeg, a C++ binary, a Python script) with no runtime on the workers; no actors or object store |
| **Nomad / Kubernetes** | You orchestrate long-running services and containers | Built for batch only: no cluster to install, no containers required, task inputs and outputs moved for you |
| **Celery, RQ and other task queues** | Background jobs inside your own application code | No broker (Redis, RabbitMQ) to run and no code changes: you submit shell commands |

## Non-goals

ComputeMesh distributes **independent tasks**. It does not pool RAM or VRAM
across machines into one big computer and does not make a single-threaded
program faster. It moves job inputs and outputs (1.1, see
[Portable workloads](#portable-workloads)) but is not a distributed
filesystem: there is no shared mutable storage between tasks, and
deduplication is per whole file, not per changed block.

## Development

```bash
cargo test                          # 213 unit + 57 end-to-end tests + 3 doctests
cargo clippy --all-targets -- -D warnings
cargo bench                         # see docs/benchmarks.md
CMESH_LOG=debug cmesh coordinator   # verbose scheduling logs
```

The end-to-end tests in `tests/mesh.rs` start real coordinators and workers
over TLS and cover a worker crashing mid-job, a frozen worker evicted by
heartbeat timeout, flaky-task retries, tag routing, killing a whole process
tree on timeout, memory reservations, wrong tokens, a wrong fingerprint,
cancelling running processes, a rogue worker sending oversized output,
idle sockets trying to lock clients out, and a coordinator restart that keeps
its identity, credentials and unfinished work. `tests/artifacts.rs` covers
1.1: inputs staged and outputs fetched (including a multi-chunk file),
zero-byte resubmits, artifact jobs never reaching 1.0-style workers, stale
and killed leases that cannot publish, coordinator restarts, corrupt
uploads, quotas, path traversal, worker-token authorization and `fetch`
refusing to write outside its directory. See
[CONTRIBUTING.md](CONTRIBUTING.md), [CHANGELOG.md](CHANGELOG.md) and
[ROADMAP.md](ROADMAP.md).

## License

Dual-licensed under MIT or Apache-2.0, at your option.
