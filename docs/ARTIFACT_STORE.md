# Artifact store

The artifact store is the storage foundation of ComputeMesh 1.1 "portable
workloads": it lets a job carry its input files to whichever worker runs it,
and bring output files back, without a shared filesystem. It lives in
`src/artifacts/`; the integration guide is at the top of
`src/artifacts/mod.rs`. How it is used over the network is in
[TRANSFER_PROTOCOL.md](TRANSFER_PROTOCOL.md) and
[WORKSPACE_SEMANTICS.md](WORKSPACE_SEMANTICS.md). The decision
record is [decisions/0001-content-addressed-artifacts.md](decisions/0001-content-addressed-artifacts.md).

## Model

* A **blob** is the content of one file, named by its SHA-256 **digest**,
  written `sha256:<64 lowercase hex>`. Parsing is strict: any other prefix,
  uppercase hex, whitespace or length is rejected.
* A **manifest** describes a file tree: a sorted list of
  `{path, digest, size, executable}` entries, version `1`. Its canonical
  JSON (compact, keys sorted, entries sorted bytewise by path, `serde_json`'s
  minimal escaping) is itself stored as a blob; the **manifest digest** is
  the SHA-256 of those exact bytes. Parsing rejects any input that is not
  byte-identical to its canonical form, so one digest never names two
  encodings.
* Every node (coordinator, each worker, a submitting client) has its own
  **blob store**. Transfers move blobs between stores; a blob already present
  is never sent again.

## On-disk layout

```text
<state_dir>/artifacts/
  blobs/sha256/ab/cdef…   one immutable, read-only (0444) file per blob,
                          fanned out on the first hex byte (256 dirs)
  tmp/                    in-progress ingests and resumable uploads
  quarantine/             blobs that failed verification, stray files
  index.db                SQLite, WAL: blob size + LRU order, pins
```

The files under `blobs/` are the source of truth for which blobs exist.
`index.db` caches sizes and access order (rebuilt from the directory on
open) and is the only home of **pins**.

## Operations and guarantees

| Operation | Behaviour |
|---|---|
| `put_reader` / `put_stream` / `put_file` | Stream into `tmp/` with one 64 KiB buffer while hashing; enforce the size limit *while* streaming; fsync; verify against the expected digest if one was given; chmod 0444; `rename` into `blobs/`; fsync the directory; insert the index row. If the blob already exists the temp file is deleted (deduplication). |
| `begin_upload` / `write_at` / `upload_offset` / `finish_upload` / `abort_upload` | Resumable upload of a blob of declared size and digest, for a single sender (a worker downloading into its cache): `begin_upload` on a digest already being uploaded returns the same id, and `upload_offset` says where to resume. |
| `claim_upload` / `release_upload` / `abort_unclaimed_uploads_of` | Resumable uploads for **independent concurrent senders** (the hub): each `claim_upload(digest, size, holder)` gets its own temp file and offset, so two senders of the same digest never interfere; the first to finish publishes and the others deduplicate after full verification. A released (unclaimed) upload is resumed by the next `claim_upload` of the same holder, digest and size; `abort_unclaimed_uploads_of(holder)` drops a holder's leftovers (the hub calls it when a lease ends). |
| `open` / `open_from` | Reader that re-hashes as it reads and fails at EOF if the bytes no longer match (`open_from(offset)` serves resumed downloads and cannot verify; the receiver does). |
| `verify` | Re-hash from disk; on mismatch move the file to `quarantine/` and drop it from the index (pins are kept so a re-fetched copy is protected again). |
| `pin` / `pin_manifest` / `unpin` / `unpin_one` | Persistent `(owner, digest)` references, owners such as `job:42` or `lease:1001`. A digest may be pinned before it arrives. |
| `gc(policy)` | Delete unpinned blobs, least recently used first, until under the target. |
| `ManifestBuilder::add_path` | Walk a file or directory (never following symlinks) and stream each file into the store. |
| `stage(manifest, dir)` | Materialise a manifest into an empty directory by copying. |
| `collect(dir, patterns, limits)` | Walk a workspace, ingest files matching glob patterns, return their manifest. |

**Integrity.** A blob file under `blobs/` always hashes to its name, barring
later disk corruption: nothing is renamed into place before it is fully
written, fsynced and verified, and published files are read-only. Reads
re-verify, and `verify` quarantines.

**Size limits and quota.** `max_blob_bytes` caps a single blob (checked
while streaming, so a lying or endless sender is cut off at the limit).
`max_total_bytes` caps published blobs *plus the declared sizes of
in-progress resumable uploads* (reserved when an upload starts). When an ingest
would exceed the quota the store first evicts unpinned blobs (LRU, idle for
at least `eviction_min_idle`) and fails with `QuotaExceeded` only if that is
not enough. Temp files of one-shot `put_*` calls are bounded by
`max_blob_bytes` each but are not counted until published.

## Crash consistency

The publish sequence is: write temp → fsync temp → chmod → `rename` →
fsync directory → insert index row. On every open the store:

1. deletes everything in `tmp/` (interrupted ingests, and all resumable
   uploads: uploads resume across dropped *connections*, not across
   restarts of the node);
2. indexes blob files that have no row (crash after rename, before insert);
3. drops rows whose file is missing;
4. moves anything under `blobs/` that is not a digest-named regular file
   into `quarantine/`.

A crash can therefore lose an in-progress ingest but can never leave a
partial or unverified file under a digest name. Pins are written with
`synchronous=FULL` (when `durable`, the default), so an acknowledged pin
survives power loss.

## Concurrency rules

* **One process per store root.** The locks below are in-process.
* A single mutex serialises *publication*, *opening a reader* and *GC*;
  GC runs entirely under it. GC skips a blob if it is pinned, has an open
  reader (staging holds a reader per file while copying), has an upload in
  progress, or was accessed within the idle threshold. So a blob is only
  deleted when nobody can be reading it and nobody has declared a need
  for it.
* Pins are taken under the index lock, which GC also holds while it runs.
  A pin therefore either lands before GC examines the blob (and protects
  it) or after GC deleted it, in which case `pin` returns `false` and the
  caller re-fetches. The safe pattern is **pin, then check/fetch, then use**.
* Freshly stored blobs that the caller has not pinned yet are protected by
  the idle threshold; `ManifestBuilder::pin_as`, `put_reader_pinned`,
  `finish_upload(.., Some(owner))` and `collect(.., Some(owner))` pin in the
  same critical section that publishes, closing that window entirely.
* Each resumable upload has its own lock, so different uploads proceed in
  parallel; writes to one upload are serialised. One upload must have one
  sender at a time: the hub gives each connection its own upload
  (`claim_upload`), even for the same digest, and several uploads of one
  digest may be in progress (each reserving its size). GC never deletes a
  blob while any upload of its digest is in progress.
* The store is `Clone + Send + Sync`. Its API is synchronous (call it via
  `spawn_blocking` from async code) except `put_stream`, which reads an
  `AsyncRead` and does its file writes on tokio's blocking pool.

### The resumable-upload write rule

Let `cur` be the bytes received so far. `write_at(offset, data)`:

* `offset == cur`: appended;
* `offset > cur`: rejected (gap; the store never holds sparse uploads);
* `offset < cur`: the part of `data` below `cur` is read back from disk and
  must be byte-identical (otherwise the write is rejected and nothing is
  written); the remainder is appended. Retransmitting a chunk whose
  acknowledgement was lost is thus safe and idempotent;
* `offset + len > size`: rejected.

`finish_upload` requires exactly `size` bytes and the expected digest; on a
mismatch the upload and its temp file are discarded.

## Path rules

Every path in a manifest, and every glob pattern, is a validated `RelPath`:

* UTF-8, `/`-separated, not empty, at most 1024 bytes, 64 components and
  255 bytes per component;
* not absolute, no empty components (`a//b`, trailing `/`), no `.` or `..`;
* no `\`, no `:` (drive letters `C:`, NTFS streams `a:b`), no NUL or other
  control characters, none of `< > " | ? *` (for patterns, `* ? [ ] !` are
  allowed as glob syntax);
* no component ending in `.` or space (Windows strips them);
* no reserved Windows device names in any case, with or without extension:
  `CON`, `PRN`, `AUX`, `NUL`, `COM0`-`COM9`, `LPT0`-`LPT9`, `COM¹`…,
  `CONIN$`, `CONOUT$`.

A manifest additionally rejects duplicates, paths that collide
case-insensitively (`A.txt` / `a.txt`), a path used as both file and
directory (`a` and `a/b`), and directories spelled with different case
(`Dir/x` and `dir/y`). These rules make a manifest built on Linux stage
identically on macOS and Windows. Case folding is Unicode lowercase, an
approximation of what APFS and NTFS do; **Unicode normalisation (NFC vs
NFD) is not folded** (that needs the Unicode normalisation tables, a
dependency 1.1 does not take): `café` spelled with a precomposed `é` and
with `e` + combining accent are two valid, distinct entries, which Linux
and NTFS keep apart but APFS and HFS+ map to one file. Where the
approximation misses a collision, nothing is merged silently: staging
fails loudly (it never overwrites), and `cmesh fetch` refuses, even with
`--force`, to write a second entry into a file it already wrote in the
same fetch (it compares the files' on-disk identity), telling you to
fetch to a filesystem that keeps the names apart.

Symlinks are never followed: in `ManifestBuilder` input any symlink,
FIFO, socket or device is an error; in `collect` a *matching* one is an
error and non-matching ones are ignored; symlinked directories are never
descended into.

## Staging and collection safety

`stage` refuses a destination that is a symlink, not a directory, or not
empty, so nothing a previous task left in the directory (a symlink to
`~/.ssh`, a FIFO) can redirect a write. It creates each directory with
`mkdir` and each file with `O_CREAT|O_EXCL`, which never follows or reuses
an existing entry, and afterwards canonicalises every created path and
checks it is still inside the destination. Files are **copied, never
hard-linked**: a task writing to a hard link would silently corrupt the
store for every later job. On macOS, APFS `fclonefileat` gives a
copy-on-write clone (a separate inode; the parent directory is opened with
`O_NOFOLLOW`); elsewhere, or if cloning is unsupported, bytes are copied
through a 64 KiB buffer and re-verified against the digest while copying.
Modes are set explicitly to 0755 (executable) or 0644.

`collect` walks without following symlinks, matches `*`, `?`, `[a-z]`,
`[!…]` and whole-component `**`, enforces `max_files`, `max_total_bytes`
and `max_file_bytes` (from metadata first, then again while streaming, so a
file still growing cannot exceed them), and opens each file with
`O_NOFOLLOW`.

**Residual risk.** Collection assumes the task has finished. A process that
keeps running (possible on Windows, where only the shell is killed) could
swap a directory for a symlink between the walk's type check and its
`read_dir`; a full defence needs `openat`-style traversal and is future
work. Hard links *into* the workspace are collected as ordinary files: they
can only expose files the task's user could already read and copy.

## What deduplication buys, and what it does not

Deduplication is **per whole file**. A blob is skipped when the receiving
node already has exactly that content, so:

* inputs reused across jobs (textures, datasets, toolchains) are sent to
  each worker once, ever, until evicted;
* re-running a job with unchanged inputs sends nothing;
* identical files within a project are stored and sent once;
* outputs identical to earlier outputs are not stored twice.

It does **not** help when a large file changes a little. Changing any byte
of a file produces a new digest and the **whole file** is sent again. For
projects dominated by a single large file (the typical Blender project is
one big `.blend` plus some textures) the saving is far smaller than the
"changed bytes" suggest. Example: a 2 GB project, 5 workers, 10 runs,
5% of the bytes changed between runs:

| Model | Data sent | Saving vs. sending everything |
|---|---|---|
| No caching | 10 × 5 × 2 GB = 100 GB | 0% |
| Ideal chunk-level dedup (only changed bytes) | 10 GB + 9 × 5 × 0.1 GB = 14.5 GB | 85.5% |
| **File-level (this store)**, the 5% spread over small files | ≈ 14.5 GB | ≈ 85% |
| **File-level (this store)**, one 1.9 GB `.blend` that changes every run | 10 GB + 9 × 5 × 1.9 GB = 95.5 GB | **≈ 4.5%** |

Getting the chunked numbers for single-large-file projects needs
**content-defined chunking** (e.g. FastCDC: split files at content-chosen
boundaries so an edit only changes nearby chunks). It is designed for but
not implemented: the manifest is versioned, so a v2 entry can list chunk
digests instead of one file digest without changing blob storage, GC or
transfer. Even then, formats that compress or re-pack the whole file on
save defeat chunking too.

Other costs not saved: each submission re-hashes every input file locally
(there is no stat cache yet), and each worker stores its own copy of every
blob it has used (bounded by its quota and GC).

## Alternatives considered

See the [ADR](decisions/0001-content-addressed-artifacts.md) for the full
discussion. In short:

* **Shared network filesystem** (NFS/SMB): zero code, but requires one to
  exist, couples task correctness to its availability and caching
  semantics, and gives no integrity guarantee. Still usable alongside.
* **Hard-linking blobs into workspaces**: instant and free of disk, but a
  task writing to its input corrupts the store; rejected. Copy-on-write
  clones give the same benefit safely where the filesystem supports them.
* **rsync-style deltas against the previous version**: saves bandwidth for
  edited large files, but needs a known base on each receiver and is a
  per-pair protocol, not a cache; content-defined chunking subsumes it.
* **Chunking now**: the right end state for large files, but more format
  and protocol surface (chunk lists, reassembly, chunk-level GC) than 1.1
  needs; deferred behind the manifest version.
* **Blobs inside SQLite**: simpler atomicity but poor for multi-GB values,
  no streaming `rename` publication and no copy-on-write staging.
* **BLAKE3 instead of SHA-256**: faster, but SHA-256 is already a
  dependency, hardware-accelerated on current CPUs, and the digest format
  used by OCI registries and Git LFS. The `sha256:` prefix leaves room to
  add another algorithm later.
* **Reference counts instead of owner pins**: counts drift when a holder
  crashes between increment and decrement. Owner pins are idempotent
  (`pin` twice is one pin) and `unpin(owner)` releases everything a job or
  lease held, even after a crash.
