# Transfer protocol (data connections)

Source of truth: `src/protocol.rs` (messages, chunk framing),
`src/hub.rs` (server side and authorization) and `src/transfer.rs` (client
side). This page describes the data connections added in ComputeMesh 1.1
for portable workloads. The control protocol is in
[protocol.md](protocol.md); the storage model in
[ARTIFACT_STORE.md](ARTIFACT_STORE.md).

## Topology

```text
  cmesh submit --input ──upload──▶ ┌─────────────── coordinator ───────────────┐
                                    │ hub BlobStore  <state_dir>/artifacts      │
  cmesh fetch ◀────────download──── │  (blobs, manifests, pins job:/candidate:) │
                                    └───────────▲───────────────┬───────────────┘
                     upload outputs (candidates)│               │download inputs
                                    ┌───────────┴───────────────▼───────────────┐
                                    │ worker: local cache <state>/artifacts,    │
                                    │ workspaces/job-J/task-S/lease-L/          │
                                    └───────────────────────────────────────────┘
```

The coordinator hosts the only hub. Clients upload inputs to it, workers
download inputs from it and upload outputs to it, and `cmesh fetch`
downloads from it. **There is no worker-to-worker transfer in 1.1.**

The bandwidth trade-off: every input byte a worker needs crosses the
coordinator's network link once per worker that lacks it (workers cache
inputs, so once per worker, not once per task), and every output byte
crosses it twice (worker to hub, hub to `cmesh fetch`). With *N* workers
starting a job with *S* bytes of new inputs, the coordinator sends *N × S*
bytes. **The coordinator's disk and network are the bottleneck of a busy
mesh**: put it on the machine with the best link and enough disk for the
inputs and outputs of retained jobs (`--artifacts-max-bytes`, default
256 GiB). Peer-to-peer distribution (workers serving each other) would
remove the bottleneck at the cost of a much larger authorization surface;
it is not planned for 1.x.

### Two workers at a time

If all workers downloaded a large new input at once, they would share the
link and all of them would wait until the end. So the coordinator sends large
inputs to **two workers at a time**: the first ones start sooner, and the last
one usually hardly later. The protocol is the same, and workers of any version
take part.

**If two workers do not fill the link, more are let in.** The coordinator
starts with one worker, adds the second and measures. As long as more workers
make the total clearly faster, it adds more. It also tries more when the total
drops, because slower workers may have the turns by then. If more workers did
not help, it tries again after 20 s, and then after longer and longer pauses
of up to 5 minutes, because the link may only have had a bad moment.

**This costs time when the link has room for everybody.** Measuring takes a
moment, so the last worker is then usually 1 to 5 s later than if all had
started at once. With workers of very different speeds it can be more, because
a slow one may have to wait first; a task waits at most 60 s. If the link has a
bad moment just while more are tried, it can be some 20 s more. If your link has room for all workers, use `--input-workers 0`.

`cmesh coordinator --input-workers N` sets how many are served at a time when
the link is full. It is not an upper limit. 0 sends to all at once, as in 1.6.

* Only requests by workers for 8 MiB or more wait. Manifests, small files,
  uploads and `cmesh fetch` never do.
* The turn belongs to the worker, for all its connections, until they close.
  While the worker checks and stores a file, its turn does not count, so
  others are served. The others follow in the order in which they asked.
* **A task with `--timeout` never waits**, and neither does any other task on
  the same worker while it is there: both may need the same file. The same
  goes for a service with a health check until it is ready, because its start
  period includes the download.
* A task waits at most 60 s in total, then it is served anyway. The time it
  waits for another task on the same worker to download the same file does not
  count, and a new attempt starts from zero.
* At most 32 connections wait; further ones are served at once. So with more
  than about 34 workers at a time the gain gets smaller, and with 64 it is
  gone.
* A worker that receives less than 8 MB/s, and less than a quarter of what the
  others receive on average, loses its turn but goes on receiving. It does not wait again
  for 10 minutes, or until it reconnects.
* A waiting task counts as running. If it is cancelled, it stops waiting.

Measurements are in
[the design](design/worker-to-worker-transfer.md#a-smaller-change-first).

Deduplication is **per whole file**: a file whose bytes did not change is
never sent again, but a file with one changed byte is sent in full. See
[ARTIFACT_STORE.md](ARTIFACT_STORE.md#what-deduplication-buys-and-what-it-does-not)
for what that means for projects dominated by one large file.

## Why separate connections

Control frames are JSON and capped at 16 MiB (`MAX_FRAME`); a worker's
control connection also carries heartbeats that must not wait behind a
multi-gigabyte transfer. So **large bytes never travel in control
frames**. Each transfer opens its own TLS connection to the coordinator's
usual address, pinned to the same certificate fingerprint, and is closed
(or idles out) when done. Raw bytes travel as binary chunks, not base64.

## Negotiation

Data connections and every artifact field exist only between peers that
announced support (see [protocol.md](protocol.md#feature-negotiation-101)):

* The coordinator lists `"artifacts"` in `Welcome.features`. A client
  must see it before sending `HelloData`, `ArtifactStatus`, `ArtifactGc`,
  a non-zero `JobQuery.offset`, or a `JobSpec` with `inputs`, `collect` or
  `max_output_bytes`. `cmesh` refuses `--input`, `--collect`,
  `--max-output-bytes`, `fetch` and `artifacts` otherwise: a 1.0
  coordinator would silently drop the artifact fields and run the command
  without its inputs.
* A worker lists `"artifacts"` in the new `NodeInfo.features`. Jobs with
  `inputs` or `collect` are only placed on such workers.
* Workers only open data connections to a coordinator that announced the
  feature, and only for leases they hold.

## Connection setup

```text
peer                                              coordinator
 |------- TCP + TLS 1.3 (pinned fingerprint) ------->|
 |-- HelloData{version, token, purpose} ------------>|   pre-auth limits apply
 |<---------------- Welcome{id: 0} or Rejected ------|
 |-- request frame --------------------------------->|
 |<--------------------------- reply frame ----------|   (+ raw chunks)
 ...
```

`HelloData` is subject to the same pre-authentication limits as every
other hello (16 pending handshakes per IP, 256 in total, 5 s for TLS plus
hello, 64 KiB hello frame). `purpose` is one of:

| `purpose` | Token | Additional check |
|---|---|---|
| `{"kind":"admin"}` | admin token | none |
| `{"kind":"worker","worker_id":W,"session":S,"lease":L}` | worker token | `W` is a connected worker whose `Welcome.session` was `S`, and lease `L` is currently `Running` on `W` |

`session` is a 128-bit secret the coordinator sends in the `Welcome` of each
worker control connection (a new one per connection). Since every worker
shares the worker token, the session is what stops one worker from acting
for another worker's leases. A bad token or session gets
`Rejected{reason: "invalid token"}`; a lease that is not running gets
`Rejected{reason: "lease L is not running on this worker"}`.

After authentication, connection limits apply, so transfers cannot exhaust
the coordinator's file handles or disk bandwidth and no single principal
can starve the others:

| Limit | Value | When exceeded |
|---|---|---|
| Per lease | 4 | refused at once: `Rejected{reason: "coordinator busy: lease L already has 4 data connections"}` |
| Per worker (control session) | 16 | refused at once, `coordinator busy: …` |
| All worker connections | 64 slots | waits up to 30 s for a slot, then `coordinator busy: too many data connections` |
| Admin connections | a separate pool of 8 slots | as above |

Clients (`cmesh`, workers) retry a `coordinator busy` refusal up to 5 times
with exponential backoff starting at 200 ms (about 6 s in total); any other
refusal is final.

## Framing

Requests and replies are ordinary frames (`u32` big-endian length + JSON
`Msg`, see [protocol.md](protocol.md#framing)). Payload bytes are **chunks**:

```text
+--------------------+--------------------+
| length: u32 BE     | `length` raw bytes |     length ≤ 1 MiB (MAX_CHUNK)
+--------------------+--------------------+
```

A zero-length chunk ends a stream. A chunk larger than 1 MiB, or EOF in the
middle of a stream, is a protocol error that closes the connection.

## Operations

| Request | Reply | Then |
|---|---|---|
| `missing{digests}` (≤ 100,000) | `missing_reply{missing}`: the subset the hub lacks, sorted (for workers, see [Authorization](#authorization)) | |
| `put_blob{digest, size}` | `stored{digest, size}` if the hub already has it (nothing is sent; for workers only for blobs they may know about); else `upload_offset{offset}` | sender streams bytes `offset..size` as chunks, then a zero chunk; hub answers `stored` or `error` |
| `put_manifest{digest, size}` | as `put_blob` | the stored bytes must also be a canonical manifest, else `error: not a valid manifest: …` |
| `get_blob{digest, offset}` | `sending{size, offset}` or `error` | hub streams bytes `offset..size`, then a zero chunk |
| `get_manifest{digest, offset}` | as `get_blob` | |

`error{message}` answers any refused request. After an authorization
failure the hub closes the connection.

### Uploads and resume

`put_blob` maps onto the store's resumable uploads. **Every sender gets
its own upload**: the hub calls `claim_upload(digest, size, holder)`,
where the holder is `admin` or `lease:<L>`, and replies with its
`upload_offset`. A partial upload of the same digest and size by the same
holder that no connection is streaming (its connection dropped) is resumed;
otherwise a new one starts at 0. The sender streams from there. Each chunk
is written with `write_at` (sequential, or a byte-identical overlap; never
a gap), straight to the sender's own temp file: nothing is buffered in
memory beyond one chunk, so a slow disk slows the sender down (TCP
backpressure). At the zero chunk the hub calls `finish_upload`, which
verifies size and SHA-256 and publishes atomically.

* **Concurrent senders of the same blob** (four tasks writing the same new
  output, two users submitting the same input) never share an upload, so
  they cannot disturb each other. The first to finish publishes; the
  others are verified in full and then deduplicated; every sender gets
  `stored`, including one that learns mid-stream that the blob arrived.
  Each in-progress upload reserves its declared size against the quota.
* A dropped connection leaves the partial upload in place: re-sending
  `put_blob` (same holder) resumes at the offset already received.
  Abandoned uploads are dropped after 10 minutes without a write
  (`expire_uploads`), all of them on a coordinator restart, and a
  lease's at once when the lease ends.
* A worker lease may declare, over all its `put_*` requests, distinct
  `(digest, size)` pairs totalling at most its task's output limit plus
  an allowance for the manifest (100,000 entries × 1280 bytes, about
  122 MiB). Re-declaring the same pair (a retry or resume) costs nothing.
  This also caps what one lease can reserve in quota.
* A digest mismatch discards the upload: `error: upload rejected: content
  hashes to sha256:…, not the announced sha256:…`.
* Quota and size limits are checked at `begin_upload` (the declared size is
  reserved) and while streaming: `error: coordinator artifact store quota
  exceeded: …` or `… exceeds the coordinator's per-blob limit …`.
* If the coordinator's disk is full, the error starts with `coordinator disk
  full` (from 1.5.1). The hub deletes the partial upload, so the next try
  starts at offset 0. The error can arrive while the sender is still sending
  chunks: it should stop then. The hub reads and drops what is still on its
  way for up to 10 s. Workers keep the outputs and try again after 1 s,
  doubling up to 15 s, until they fit; older workers treat it like any other
  error.

### Downloads

`get_blob` opens the blob with `open_from(digest, offset)`; with offset 0
the hub's reader re-verifies the digest as it reads and **closes the
connection instead of ending the stream** if the file on disk no longer
matches. The receiver always verifies too:

* workers download into their local store with
  `begin_upload`/`write_at`/`finish_upload`, so a corrupt download is
  discarded and a dropped one resumes from the bytes already received
  (`get_blob{offset}`), up to 3 attempts per blob;
* `cmesh fetch` hashes every file while writing it to a temporary name
  (`.<name>.cmesh-part-<random>`) in the target directory, and renames it
  into place only after the digest matched; on a mismatch, an error or a
  kill the final name is never written, and the next fetch removes stale
  temporary files. Two manifest entries that the filesystem maps to the
  same file (names differing only in Unicode normalisation, on macOS) are
  refused, even with `--force`, rather than merged.

## Deadlines

| Deadline | Value | Effect |
|---|---|---|
| Request idle | 60 s (`DATA_IDLE`) | A connection with no request for 60 s is closed |
| Chunk read | 60 s | An upload that stalls for 60 s mid-stream is closed (the partial upload stays resumable) |
| Frame / chunk write | 30 s (`WRITE_TIMEOUT`) | A peer that stops reading is dropped |
| Client reply wait | 120 s | Client side, per reply or chunk |
| Slot wait | 30 s | Waiting for one of the 64 worker (or 8 admin) data-connection slots |
| Turn wait | 60 s in total per task | A worker's request for a large input is served without a [turn](#two-workers-at-a-time) |
| Busy retry | 5 retries, 200 ms doubling | Client side, after a `coordinator busy` refusal |

Transfers a worker makes count toward the task's `--timeout` (waiting for
space on the coordinator's disk does not), and
cancelling a task drops its connections mid-transfer.

## Authorization

Summarised here, defined in `hub::authorize` (a pure function with unit
tests), explained in [security-model.md](security-model.md#artifacts-and-data-connections):

| Principal | `missing` | `put_*` | `get_blob` | `get_manifest` |
|---|---|---|---|---|
| Admin | yes | yes (quota) | blobs pinned by some `job:<id>` | same |
| Worker, lease running, task collects outputs | yes, but only the task's input set and the lease's own candidates can be reported present (and are pinned `candidate:<lease>`); every other digest is reported missing and nothing else is pinned | yes, pinned `candidate:<lease>`, within the task's output budget; a blob the hub has but the worker may not know about must be sent in full | blobs listed in the task's input manifest | the task's input manifest only |
| Worker, lease running, no `collect` | no | no | as above | as above |
| Worker, lease not running | no | no | no | no |

So `missing` and `put` tell a worker nothing about blobs of other jobs: to
make the hub accept a digest it does not know, a worker has to upload
exactly those bytes, which the hub verifies before deduplicating.

The lease is re-checked **on every request**, so a connection opened while
the lease was valid can do nothing once the task's result is in, its worker
is evicted, or its job is cancelled. A download or upload already in
progress finishes; the next request is refused. An upload that finishes
after the lease ended is pinned and then, because the hub re-checks the
lease right after every candidate pin, unpinned again (the lease is
released only after it stopped running, so either that re-check or the
release removes the pin): nothing an ended lease uploads stays pinned.

## Where the outputs go

Uploading is not publishing. A worker uploads its outputs as candidates of
its lease and then reports `task_done{result: {outputs: <manifest>}}` on
its control connection. The coordinator publishes them (pins them
`job:<id>`) only if the scheduler accepts that result under the lease
fencing rules and the manifest and all its blobs are in the hub. See
[failure-semantics.md](failure-semantics.md#outputs) for every case.

## Example

An upload of one 2.5 MB texture the hub lacks, then its manifest:

```text
→ {"type":"hello_data","version":2,"token":"a_…","purpose":{"kind":"admin"}}
← {"type":"welcome","id":0,"features":["durable_completion",…,"artifacts"]}
→ {"type":"missing","digests":["sha256:3f…","sha256:9a…"]}
← {"type":"missing_reply","missing":["sha256:3f…","sha256:9a…"]}
→ {"type":"put_blob","digest":"sha256:3f…","size":2500000}
← {"type":"upload_offset","offset":0}
→ [1048576 bytes] [1048576 bytes] [402848 bytes] [0]
← {"type":"stored","digest":"sha256:3f…","size":2500000}
→ {"type":"put_manifest","digest":"sha256:9a…","size":131}
← {"type":"upload_offset","offset":0}
→ [131 bytes] [0]
← {"type":"stored","digest":"sha256:9a…","size":131}
```
