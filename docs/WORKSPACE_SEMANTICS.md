# Workspace semantics

A task of a job submitted with `--input` or `--collect` (ComputeMesh 1.1+)
runs in its own **workspace**: a fresh, empty directory on the worker,
populated with the job's inputs, used as the command's working directory,
from which outputs are collected and which is deleted afterwards.

**A workspace is organisational separation, not a sandbox.** The command
runs as the worker's user with that user's full rights, exactly as in 1.0:
it can read and write anywhere that user can, including other tasks'
workspaces, the worker's artifact cache (blobs there are read-only files,
but the user owns them), and `$HOME`. Workspaces stop tasks from
*accidentally* sharing files; they do not stop a hostile command. See
[security-model.md](security-model.md#non-goals).

## Layout

```text
<worker state dir>/                     default ~/.computemesh/worker (--state-dir)
  artifacts/                            local cache (a BlobStore, LRU, --cache-max-bytes)
  workspaces/
    job-<J>/task-<S>/lease-<L>/         one per assignment
```

`J` is the job id, `S` the task's 0-based position in the job and `L` the
assignment's lease. A rerun of the same task (a retry, or after a lost
worker) has a new lease and so a **new, empty workspace**: nothing an
earlier attempt wrote is visible to the next one.

## Lifecycle of one task

1. **Create.** The workspace directory is created empty (a leftover with
   the same name, impossible in normal operation, is removed first).
2. **Fetch inputs** (only with `--input`). The worker pins the input
   manifest and its blobs to `lease:<L>` in its local cache, then
   downloads whatever the cache lacks from the coordinator, verifying every
   blob's SHA-256 before it is stored. Inputs already cached from an earlier
   task or job are not downloaded again; concurrent tasks on one worker
   that need the same blob download it once.
3. **Stage.** The manifest is materialised into the workspace by
   **copying** each file (an APFS copy-on-write clone on macOS), never by
   hard-linking: the task may modify or delete its inputs without
   affecting the cache or any other task. Files get mode 0755 if they were
   executable when submitted, else 0644. Staging refuses a non-empty
   directory and never follows a symlink. See
   [ARTIFACT_STORE.md](ARTIFACT_STORE.md#staging-and-collection-safety).
4. **Run.** The command runs with the workspace as its current directory
   (`--cwd` cannot be combined with `--input`; it is rejected at submit).
   Environment, process-tree handling, output tails and exit codes are as
   in 1.0.
5. **Collect** (only with `--collect`, only if the command succeeded).
   Files matching any pattern are hashed into the local cache and listed
   in an output manifest. Patterns are relative to the workspace: `*`, `?`,
   `[a-z]`, `[!…]` within one path component and `**` for any number of
   components (`renders/*.png`, `out/**/*.json`). Symlinks are never
   followed or collected (a matching symlink is an error); limits are
   `--max-output-bytes` (default 16 GiB per task), 16 GiB per file and
   100,000 files (the hub rejects reported outputs over the same limits).
   A file that grows past a limit while being read fails the collection.
   Outputs are collected into the worker's cache before upload, so
   `--cache-max-bytes` (default 50 GiB) must hold the outputs of the
   tasks running at once plus their inputs; the default output limit is
   chosen below the default cache size.
   *Proposal, not in 1.3.0:* an `--isolation microvm` task runs on a
   **copy** of the workspace. Only the files `--collect` names come back,
   and only if it exited 0; everything else it writes is discarded. Globs
   and directories are therefore refused at submit, and a named file that
   does not come back fails the task
   ([ADR 0005](decisions/0005-isolation-tiers.md)).
6. **Upload.** The worker asks the hub which blobs it lacks, uploads those
   and then the manifest, all as candidates of lease `L`, and reports the
   manifest digest in its result. Outputs identical to the task's own
   inputs or to what the lease already uploaded are not sent again;
   anything else is sent in full even if the hub already has it (a worker
   is not told what other jobs stored; the hub deduplicates after
   verifying). A failed upload is retried once on a new connection.
7. **Clean up.** Once the result has been handed to the connection
   writer, the workspace is deleted (`--keep-workspaces` keeps it for
   debugging), the lease's pins in the local cache are released, and the
   cache is trimmed to `--cache-max-bytes` (least recently used unpinned
   blobs first).

Steps 2–6 count toward the task's `--timeout`; running out of time in a
transfer gives `error: "timed out after Ns (fetching inputs)"` or
`"(uploading outputs)"`. Cancelling the task (or losing the coordinator)
aborts it at whatever step it is in: in-flight transfers are dropped, the
process tree is killed, and the workspace is deleted.

A job with `--collect` but no `--input` also gets a fresh, empty workspace
and runs in it.

## Failures and their errors

| Step | Error in the task result | Retried? |
|---|---|---|
| Inputs cannot be fetched or verified | `failed to start: fetching inputs: …` | yes, as a failed attempt |
| Staging fails | `failed to start: staging inputs: …` | yes |
| Command exits non-zero | as in 1.0; nothing is collected | yes |
| Collection limit, bad file name, matched symlink | `collecting outputs: …` | yes |
| Upload fails | `collecting outputs: …` | yes |
| Worker reports outputs the hub does not have | `outputs rejected: …` (set by the coordinator) | yes |

A task whose patterns match no file succeeds with an empty output manifest.

## Restarts

A worker starts by deleting everything under `workspaces/` (unless
`--keep-workspaces`) and releasing every `lease:*` pin in its cache: they
belong to leases of a previous run, which the coordinator no longer
honours. The cache itself survives restarts.

## Paths on different platforms

Input paths are validated when the manifest is built (see
[ARTIFACT_STORE.md](ARTIFACT_STORE.md#path-rules)): no `..`, no absolute
paths, no `:`/`\`, no Windows device names, no case-insensitive
collisions. A job built on Linux therefore stages identically on macOS and
Windows. The command line itself is not translated: `./blender` works on
Unix workers, not under `cmd`.
