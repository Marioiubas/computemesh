# ADR 0001: Content-addressed artifact store for portable workloads

* **Status:** Accepted, implemented: storage in `src/artifacts/`, wired
  into the protocol, worker and CLI in 1.1 (see
  [ADR 0002](0002-artifact-cli.md))
* **Date:** 2026-12-05
* **Context:** ComputeMesh 1.1 "portable workloads"; see
  [AUDIT_V1_REVIEW.md](../AUDIT_V1_REVIEW.md) ("What we adopt") and
  [ARTIFACT_STORE.md](../ARTIFACT_STORE.md).

## Context

ComputeMesh 1.0 runs shell commands and assumes every input is already on
every worker (shared filesystem, or files copied by hand). Version 1.1
should let a job carry its inputs to whichever machine runs a task and
bring declared outputs back. Requirements that shape the design:

1. **Large files over home networks.** Projects of several GB (Blender
   scenes, datasets) moved to 3-10 machines, repeatedly. Re-sending
   unchanged data must be avoided.
2. **Integrity.** A worker must run exactly the bytes the user submitted,
   and the coordinator must not accept corrupted or forged outputs as a
   different file.
3. **Crash safety** consistent with 1.0's durability model: a crash may lose
   in-flight work but must never leave corrupt state.
4. **Untrusted paths.** Manifests arrive over the network and outputs are
   produced by arbitrary programs: no path may escape its root, and a task
   must not be able to damage shared state through its workspace.
5. **Portability.** Linux, macOS and Windows nodes in one cluster.
6. **Few dependencies**, matching 1.0's "single binary" principle.

## Decision

1. **Content addressing with SHA-256.** Every file is a blob named by
   `sha256:<hex>`. A receiver verifies the digest of everything it ingests
   before publishing it, so integrity follows from the name, and
   "do you have X?" is a complete cache protocol.
2. **One blob store per node** in `<state_dir>/artifacts`: immutable
   read-only files fanned out as `blobs/sha256/ab/cdef…`, published by
   write-to-temp, fsync, verify, atomic rename. A private SQLite index (WAL)
   holds sizes, LRU order and pins; the directory remains the source of
   truth for existence and is reconciled on open.
3. **Manifests** (versioned, canonical JSON, themselves blobs) describe file
   trees; a job references inputs and reports outputs by manifest digest.
4. **Owner pins plus LRU GC** under a byte quota. Owners (`job:42`,
   `lease:1001`) pin what they need; GC deletes unpinned, unread,
   idle blobs, least recently used first. One in-process lock serialises
   publication, reader registration and GC.
5. **A resumable upload primitive** in the store (declared size and digest,
   sequential-or-verified-prefix writes, verify on finish), so the later
   transfer protocol can resume after dropped connections without trusting
   the sender.
6. **Strict portable paths** (`RelPath`): stricter than any single OS, so a
   manifest means the same tree everywhere, including case-collision and
   reserved-name checks.
7. **Copy, never hard-link, when staging**; copy-on-write clones on APFS;
   refuse non-empty or symlinked destinations; `O_EXCL` creation and
   post-creation containment checks. Never follow symlinks when reading
   inputs or collecting outputs.
8. **File-level deduplication only in 1.1.** Content-defined chunking is
   deferred; the manifest `version` field is the extension point.

## Consequences

Positive:

* Unchanged inputs are never re-sent to a worker that has them, across
  jobs and runs; identical files are stored once.
* Corruption in transit or on disk is detected (ingest verification,
  verifying readers, `verify` + quarantine).
* Crash recovery is a directory scan and a `tmp/` wipe; there is no journal
  to replay.
* The transfer protocol can be simple and stateless about trust: offer
  digests, send missing blobs, the receiver verifies.
* No new dependencies (`sha2`, `rusqlite`, `serde_json`, `tokio`, `libc`
  were already used). The only build change is optimising `sha2` in the
  dev profile so tests that hash hundreds of MiB stay fast.

Negative / accepted trade-offs:

* **A one-byte change re-sends the whole file.** Projects dominated by one
  large file (one `.blend`) gain little until chunking exists; the docs say
  so explicitly (about 4.5% saving in the worked example, versus about 85%
  for the same change spread over small files).
* Every node stores its own copy of the blobs it uses (bounded by its quota).
* Inputs are fully re-hashed on every submission (no stat cache yet).
* Staging copies data (except where copy-on-write cloning is available),
  so a 2 GB input costs 2 GB of disk and copy time per workspace on Linux
  and Windows.
* Path rules reject some legal-but-unportable names (`a:b`, `CON`,
  `A.txt` next to `a.txt`). Users get a clear error rather than a cluster
  that behaves differently per OS.
* Resumable uploads do not survive a restart of the receiving node
  (`tmp/` is wiped on open); the sender restarts that blob from zero.
* One process per store root; the GC safety argument relies on
  in-process locks.

## Alternatives considered

* **Require a shared filesystem.** No code, but needs infrastructure many
  target users (a few personal machines) do not have, offers no integrity,
  and ties task correctness to network-FS caching semantics.
* **Tarball per job.** Simple, but nothing is shared between jobs or runs:
  every task start re-sends everything.
* **rsync / delta transfer against a previous version.** Good for edited
  large files, but needs a known base per receiver and is a pairwise
  protocol, not a cache. Content-defined chunking gets the same benefit
  within the content-addressed model, so it is the chosen future direction.
* **Content-defined chunking now (FastCDC).** Best savings for large edited
  files, but adds chunk-list manifests, reassembly, chunk-level GC and
  transfer batching. Deferred to keep 1.1 small; the format is versioned
  so it can be added without migrating stored blobs.
* **Hard links into workspaces.** Free and instant, but a task that writes
  to an input would corrupt the shared blob for every later job. Rejected.
* **Store blobs in SQLite.** Atomic, but poor for multi-GB values, cannot
  stream-and-rename, and cannot be cloned copy-on-write.
* **Refcounts instead of owner pins.** Counts drift when a holder crashes
  between increment and decrement; owner pins are idempotent and
  releasable in bulk (`unpin("lease:1001")`).
* **BLAKE3.** Faster, but a new dependency, and SHA-256 is hardware
  accelerated and the common digest of OCI and Git LFS. The algorithm
  prefix in the digest format leaves room to add it later.
* **An existing store (OCI registry, git-annex, IPFS).** Each brings a
  daemon or large dependency tree and its own model of naming and GC; the
  needed subset is a few hundred lines.
