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

After authentication the connection waits for one of **64 data-connection
slots** (a semaphore, so transfers cannot exhaust the coordinator's file
handles or disk bandwidth); after 30 s without a slot it is refused with
`Rejected{reason: "coordinator busy: too many data connections"}`.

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
| `missing{digests}` (≤ 100,000) | `missing_reply{missing}`: the subset the hub lacks, sorted | |
| `put_blob{digest, size}` | `stored{digest, size}` if the hub already has it (nothing is sent); else `upload_offset{offset}` | sender streams bytes `offset..size` as chunks, then a zero chunk; hub answers `stored` or `error` |
| `put_manifest{digest, size}` | as `put_blob` | the stored bytes must also be a canonical manifest, else `error: not a valid manifest: …` |
| `get_blob{digest, offset}` | `sending{size, offset}` or `error` | hub streams bytes `offset..size`, then a zero chunk |
| `get_manifest{digest, offset}` | as `get_blob` | |

`error{message}` answers any refused request. After an authorization
failure the hub closes the connection.

### Uploads and resume

`put_blob` maps onto the store's resumable uploads: the hub calls
`begin_upload(digest, size)`, which returns the existing upload if one for
that digest is in progress, and replies with its current `upload_offset`.
The sender streams from there. Each chunk is written with `write_at`
(sequential, or a byte-identical overlap; never a gap), straight to the
temp file: nothing is buffered in memory beyond one chunk, so a slow disk
slows the sender down (TCP backpressure). At the zero chunk the hub calls
`finish_upload`, which verifies size and SHA-256 and publishes atomically.

* A dropped connection leaves the partial upload in place: re-sending
  `put_blob` resumes at the offset already received. Abandoned uploads are
  dropped after 10 minutes without a write (`expire_uploads`), and all of
  them on a coordinator restart.
* A digest mismatch discards the upload: `error: upload rejected: content
  hashes to sha256:…, not the announced sha256:…`.
* Quota and size limits are checked at `begin_upload` (the declared size is
  reserved) and while streaming: `error: coordinator artifact store quota
  exceeded: …` or `… exceeds the coordinator's per-blob limit …`.

### Downloads

`get_blob` opens the blob with `open_from(digest, offset)`; with offset 0
the hub's reader re-verifies the digest as it reads and **closes the
connection instead of ending the stream** if the file on disk no longer
matches. The receiver always verifies too:

* workers download into their local store with
  `begin_upload`/`write_at`/`finish_upload`, so a corrupt download is
  discarded and a dropped one resumes from the bytes already received
  (`get_blob{offset}`), up to 3 attempts per blob;
* `cmesh fetch` hashes every file while writing it and deletes it on a
  mismatch.

## Deadlines

| Deadline | Value | Effect |
|---|---|---|
| Request idle | 60 s (`DATA_IDLE`) | A connection with no request for 60 s is closed |
| Chunk read | 60 s | An upload that stalls for 60 s mid-stream is closed (the partial upload stays resumable) |
| Frame / chunk write | 30 s (`WRITE_TIMEOUT`) | A peer that stops reading is dropped |
| Client reply wait | 120 s | Client side, per reply or chunk |
| Slot wait | 30 s | Waiting for one of the 64 data-connection slots |

Transfers a worker makes count toward the task's `--timeout`, and
cancelling a task drops its connections mid-transfer.

## Authorization

Summarised here, defined in `hub::authorize` (a pure function with unit
tests), explained in [security-model.md](security-model.md#artifacts-and-data-connections):

| Principal | `missing` | `put_*` | `get_blob` | `get_manifest` |
|---|---|---|---|---|
| Admin | yes | yes (quota) | blobs pinned by some `job:<id>` | same |
| Worker, lease running, task collects outputs | yes, and pins the queried digests `candidate:<lease>` | yes, pinned `candidate:<lease>`, within the task's output limit + 64 MiB | blobs listed in the task's input manifest | the task's input manifest only |
| Worker, lease running, no `collect` | no | no | as above | as above |
| Worker, lease not running | no | no | no | no |

The lease is re-checked **on every request**, so a connection opened while
the lease was valid can do nothing once the task's result is in, its worker
is evicted, or its job is cancelled. (A download or upload already in
progress finishes; the next request is refused.)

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
