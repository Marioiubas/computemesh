# ADR 0002: Artifact CLI, data connections and lease-fenced publication

* **Status:** Accepted, implemented in 1.1
* **Date:** 2026-12-05
* **Context:** ADR [0001](0001-content-addressed-artifacts.md) built the
  artifact store. This record covers how it is exposed: the command line,
  the wire protocol around it and the rules for publishing outputs. Details
  are in [TRANSFER_PROTOCOL.md](../TRANSFER_PROTOCOL.md) and
  [WORKSPACE_SEMANTICS.md](../WORKSPACE_SEMANTICS.md).

## Decision: command-line syntax

```text
cmesh submit [existing options]
             [--input PATH[:DEST]]...      file or directory; repeatable
             [--collect PATTERN]...        glob relative to the workspace; repeatable
             [--max-output-bytes SIZE]     per task, e.g. 2G
             -- COMMAND...
cmesh fetch JOB [--out DIR] [--task INDEX] [--force]
cmesh artifacts status
cmesh artifacts gc [--min-idle-secs N]     default 300
cmesh worker  [existing options] [--state-dir DIR] [--cache-max-bytes SIZE] [--keep-workspaces]
cmesh coordinator [existing options] [--artifacts-max-bytes SIZE] [--artifacts-max-blob-bytes SIZE]
```

* **`--input PATH[:DEST]`.** `DEST` is the path inside the workspace; the
  default is the last component of `PATH` (`./textures` → `textures/`,
  `./scene.blend` → `scene.blend`). The split is at the **last** colon,
  except that a Windows drive path (`C:\x`, `C:/x`) is never split after
  its drive letter. A local path containing a colon needs an explicit
  `:DEST`. `DEST` follows the store's path rules, so `..`, absolute paths,
  `:` and device names are rejected before anything is read. Directories
  are walked without following symlinks; a symlink given as `PATH` is an
  error (name its target). Two inputs landing on the same path, or
  case-insensitively colliding paths, are an error.
  *Alternatives:* `--input DEST=PATH` reads naturally but `=` is legal in
  file names more often than `:` is in portable relative paths, and
  `docker -v` users already know `SRC:DEST`; a separate `--input-dest`
  flag pairs badly with repetition.
* **`--collect PATTERN`** uses the store's glob syntax (`*`, `?`, `[a-z]`,
  `[!…]`, whole-component `**`) and is validated by the coordinator at
  submit, so `../*` or `/etc/*` fail before any task runs. Quote patterns
  so the local shell does not expand them.
* **`--cwd` and `--input` are mutually exclusive** (the CLI and the
  coordinator both refuse): a task with inputs runs in its workspace.
  `--collect` alone also gets a fresh workspace.
* **Sizes** (`--max-output-bytes`, `--cache-max-bytes`,
  `--artifacts-max-*`) accept plain bytes or binary suffixes: `512M`,
  `50G`, `1GiB`.
* **`cmesh fetch`** writes task *i*'s outputs to `DIR/<i>/<path>`, default
  `DIR` = `./cmesh-job-<id>`. It verifies every file's SHA-256, never writes
  outside `DIR` (manifest paths cannot contain `..`; existing symlinks under
  `DIR` are refused, not followed), and fails on an existing file unless
  `--force` (which replaces the entry atomically, never writing through
  it). Tasks without published outputs are counted and reported; the exit
  status is 2 if no task had outputs. On a running job it fetches what is
  published so far. `--flatten` (issue #3, after 1.4) writes to
  `DIR/<file name>` instead. Equal file names, also when they differ only
  in case, are listed and refused before anything is written; with
  `--force` the highest task index wins.
* **Upload reporting.** `submit --input` prints the hashing summary,
  progress on stderr, and `uploaded X, skipped Y already on the coordinator
  (deduplicated per whole file)`.
* **Feature gating.** Every new command and option first checks that the
  coordinator announced `artifacts`; against a 1.0.x coordinator they fail
  with "this coordinator does not support artifacts … must run ComputeMesh
  1.1 or newer" before reading or sending anything. Existing commands and
  options are unchanged.

## Decision: protocol shape (as specified, with these choices)

1. **Separate TLS data connections** starting with `HelloData`, same
   fingerprint, raw ≤ 1 MiB chunks, a semaphore of 64 concurrent data
   connections, 60 s idle/read deadlines, the existing 30 s write deadline.
2. **Worker session secret.** The design asked that a worker data
   connection name its lease (`purpose: Worker { worker_id, lease }`) and
   that the coordinator check the lease is running on that worker. Because
   all workers share one token and worker ids and leases are guessable
   (sequential), that check alone would let any worker act for another
   worker's lease. **Deviation:** the coordinator sends a random 128-bit
   `session` in each worker's `Welcome` (an optional field, absent towards
   clients and ignored by 1.0 workers), and `purpose: Worker` must carry
   it. The worker id then cannot be claimed by anyone but that connection.
3. **`PutBlob` for a blob the hub already has** is answered with `Stored`
   at once instead of an upload offset, so an idempotent retry transfers
   nothing.
4. **`Missing` from a worker pins** the queried digests as candidates of
   its lease (pin, then check), so outputs that deduplicate against
   existing blobs are protected exactly like uploaded ones. It is only
   allowed for tasks that collect outputs.
5. **`JobQuery.offset`** (optional) lets `cmesh fetch` page through jobs
   with more than 10,000 tasks.
6. **No database migration.** Outputs live in the `TaskResult` already
   stored as `last_json`; pins live in the store's own index.

## Decision: lease-fenced publication, and where it differs from the brief

The brief asked that recording outputs, pinning them `job:<id>` and
unpinning `candidate:<lease>` happen "in the same persisted state
transition". The coordinator's state (`state.db`) and the pins (the hub's
`index.db`) are two SQLite databases, so they cannot share a transaction.
What is implemented, and why it gives the same guarantee:

1. Before the scheduler sees a result, the coordinator pins the reported
   manifest and its blobs as `candidate:<lease>` (pin, then check) and
   verifies they are all present and within the job's output limit. A
   result whose outputs fail this becomes a failed, retryable attempt.
2. `Scheduler::complete` applies its usual fencing (right worker, current
   lease, task still running). Only an **accepted, successful** result
   keeps its outputs; for every other outcome the lease's candidates are
   released (unless a worker still holds that lease: a worker reporting a
   stale result for someone else's lease must not unpin their uploads).
3. The accepted result, outputs included, is written in the task's normal
   storage op. **After that batch commits**, the outputs are pinned
   `job:<id>` and the candidates released; only then is the job flagged
   `durable`, so a client waiting for `durable` can always fetch.
4. **Crash between 3's commit and its pins:** the outputs are still pinned
   by `candidate:<lease>` (pins are durable). On start the coordinator
   publishes the candidates of every lease that has a committed successful
   result with outputs, releases all other candidates (no earlier lease can
   ever be accepted again), and drops `job:<id>` pins of jobs that no
   longer exist. So the durable state converges to exactly what one
   transaction would have produced, and no window exists in which
   committed outputs are unpinned.

A stale lease therefore cannot publish: publication requires acceptance by
the fenced scheduler, and a lease's candidates are released as soon as the
lease ends without acceptance (result rejected, worker evicted or
disconnected, task cancelled) and again at every restart.

## Consequences

* The coordinator's disk and network carry every byte (see
  TRANSFER_PROTOCOL.md); no peer-to-peer transfer.
* Deduplication is per whole file (ADR 0001).
* Uploaded but never submitted inputs are unpinned. They are kept at least
  one hour (the hub's eviction idle threshold) and deleted by the blob GC
  that runs after job GC, or by `cmesh artifacts gc`. A submit that comes
  more than an hour after its upload, under quota pressure, can find
  inputs evicted and is refused with "upload the inputs first"; rerunning
  `cmesh submit` uploads only what is missing.
* A worker can still fabricate outputs for leases it legitimately holds
  (see security-model.md).
