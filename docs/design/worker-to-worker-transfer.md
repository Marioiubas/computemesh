# Design: direct worker-to-worker transfer

* **Status:** Proposed. Not approved and not implemented. Only the
  [smaller change](#a-smaller-change-first) is: the coordinator sends large
  new files to two workers at a time.
* **Date:** 2026-12-31, against 1.6.3.
* **Would change:** the statements that worker-to-worker transfer is not
  planned for 1.x, in [TRANSFER_PROTOCOL.md](../TRANSFER_PROTOCOL.md) and
  [architecture.md](../architecture.md); and what
  [security-model.md](../security-model.md) says about immediate revocation
  and the number of messages to a worker.

## Summary

A worker may fetch a large input file from another worker that already has
it, instead of from the coordinator.

* The coordinator still authorizes every transfer and still holds a copy of
  every file. A failed direct transfer falls back to it.
* A worker serves files only if its operator starts it with
  `--peer-listen PORT`. If no worker does, files move exactly as today.
* The receiver checks the SHA-256 of every file, as today.

**Recommendation: do not build it yet.** It helps from about three wired
workers that need the same large, new files. With two it gains nothing for one
file and some time for many files. On shared Wi-Fi it is slower than today.
A worker beside the coordinator does not count, because it needs no network.
[A smaller change](#a-smaller-change-first), sending a new file to two workers
at a time, is built and measured. It needs more than two workers and opens no
port.

## Problem

The coordinator sends every new input once to each worker that lacks it.
Bytes measured with one 122 MiB input on 1.6.2. The hub and transfer code is
the same in 1.6.3:

| Workers | Received by the coordinator | Sent by the coordinator |
|---:|---:|---:|
| 1 | 122 MiB | 122 MiB |
| 2 | 122 MiB | 244 MiB |
| 4 | 122 MiB | 488 MiB |

Workers cache inputs, so this cost applies to new files only.

### When direct transfer helps

Time until every worker has 2 GB of new input, over links of 110 MB/s. This
is a **simulation**, not a measurement: it leaves out disks, CPU and
connection set-up. It uses the rules under [Choosing a source](#choosing-a-source). The
figures for 20 files also depend on the order in which files are handed out, so
read them as approximate. It also assumes that one worker can fill a link. A
2012 Mac mini took in only 79 MB/s from one transfer, so with such machines
direct transfer gains less than shown.

| Workers | Today | Direct, one 2 GB file | Direct, 20 files of 100 MB |
|---:|---:|---:|---:|
| 1 | 18 s | 18 s | 18 s |
| 2 | 36 s | 36 s | 27 s |
| 3 | 55 s | 36 s | 20 s |
| 4 | 73 s | 55 s | 32 s |
| 8 | 145 s | 73 s | 37 s |
| 16 | 291 s | 91 s | 39 s |

One large file gains less, because a worker passes on only complete, checked
files.

If the workers share one Wi-Fi channel and the coordinator is wired, direct
transfer is **slower**: with 4 workers, 91 s instead of 73 s for one file,
and 127 s for 20. The data crosses the air twice, up to the access point and
down again.

## Scope

In scope: input files of 8 MiB or more, including outputs of earlier jobs
used through `--inputs-from`.

Out of scope:

* **Outputs.** They still go to the coordinator before a task counts as done.
  Otherwise losing a worker could lose finished work.
* **Manifests and small files.** Setting up a connection would cost more than
  it saves. The 8 MiB limit is an estimate to check by measurement.
* **Partial files.** A worker never passes on bytes it has not checked.
* **Live data between running tasks**, such as splitting a model over
  machines. That needs streams, ordering and recovery. It could reuse the
  identity and permission parts of this design.
* **Workers that cannot reach each other.** They keep using the coordinator.
* **Tasks with `--timeout`.** They always use the coordinator, so that a slow
  source can never make a task time out that would finish today.

## How it works

```text
 receiver R                  coordinator C                   source S
    |-- next_source{files} ------>|                              |
    |                             | lease running? inputs of     |
    |                             | this task? who has one?      |
    |                             |-- peer_grant --------------->|
    |                             |                              | still has it?
    |                             |                              | open it
    |                             |<-- peer_ready ---------------|
    |<-- fetch_from{S, secret} ---|                              |
    |                                                            |
    |======== TLS 1.3, pinned to S's fingerprint ===============>|
    |-- hello_peer{grant, secret} ------------------------------>|
    |-- get_blob{digest, offset} ------------------------------->|
    |<-- sending, chunks ----------------------------------------|
    |-- peer_progress{bytes} ---->|  every 10 s while it runs    |
    |-- peer_done{result} ------->|                              |
    |                             |-- peer_cancel{grant} ------->| close
```

R checks the SHA-256 before `peer_done`. `next_source`, `peer_progress` and
`peer_done` use R's existing data connection to the coordinator. The progress
messages also keep that connection open: today it closes after 60 s without a
request. `peer_grant`, `peer_ready` and `peer_cancel` use S's existing
control connection.

### Identity

* S creates a new TLS key and self-signed certificate each time it starts, in
  memory only.
* S opens its port only after a coordinator that supports the feature has
  accepted it. It reports the port and the certificate's fingerprint in its
  hello, so it must reserve the port first and accept connections after the
  `Welcome`.
* R learns the fingerprint from the coordinator and pins it, exactly as it
  pins the coordinator's.
* S recognises R by the grant's 128-bit random secret, compared in constant
  time. R sends it only after checking S's certificate.
* **No worker token or session secret is ever sent to another worker.**

### Address

The coordinator uses the IP address it sees S connect from, with S's port. S
cannot name another address, so it cannot direct R to connect to some other
machine. A worker seen on a loopback address is never a source: it runs beside
the coordinator, so it would use the same link.

### Grants

A grant allows **one** worker lease to read **one** file from **one** source.
It ends when any of these happens:

* R reports the result;
* R's data connection to the coordinator closes, or sends no progress for 30 s,
  counted from the grant;
* R's lease ends, its worker disconnects or its token is revoked;
* S's token is revoked or S's control connection ends, which includes a
  coordinator restart.

When a grant ends, S closes its connection, even in the middle of a file. S
drops all grants when it loses the coordinator. Grants are never written to
disk.

Limits, so that no worker can flood another with grants:

* one active grant per data connection, and one per receiving worker and file;
* at most two grants per lease and file;
* after two failed sources, the task uses only the coordinator.

If two tasks on one worker need the same file, the second waits for the first
one's download, as today. If the second has a `--timeout`, the first stops
using its source and continues that file from the coordinator at the same
offset. R never asks for a source for a file it is already
downloading.

### Choosing a source

* The coordinator considers only workers that it **itself** sent the file to,
  received it from, or let fetch it through a completed grant. Workers cannot
  claim to have a file: a false claim would let one learn which files other
  jobs use.
* This list is kept in memory (at most 10,000 files, oldest dropped) and is
  only a hint. S says in `peer_ready` whether it still has the file.
* Each source serves one file at a time. The coordinator offers the requested
  file that the fewest workers have.
* If another worker W is fetching a file from the coordinator and R needs
  nothing else, R may be told to wait and ask again. **Only if** W can serve
  files, and at its measured speed will finish within 60 s. Otherwise R uses
  the coordinator at once, as today.
* A task waits at most 60 s in total.

This decides who sends a file, not where a task runs. Placement does not
change.

## Rules that must hold

1. R can get only files in the input manifest of a task it is running. This is
   the check `get_blob` makes today.
2. A file enters R's cache only after its SHA-256 matches. R takes the size
   from the task's manifest. If S announces another size, R drops S before
   reserving any space.
3. A direct transfer never fails a task. It can cost time.
4. The coordinator has every file before it offers a source for it.
5. A source's own work comes first. If its cache is too full for its own task,
   it refuses new grants, ends the current one, waits until the file is closed
   and tries once more. It accepts grants again after that.
   Serving a file does not count as using it, or the cache could not remove it
   for the next 60 s.

## Security

### What gets worse

* **Workers get an open port.** Today a worker accepts no connections of its
  own. This is the main cost of the design.
* **Workers learn about each other.** R learns S's address and that S has the
  file. S learns R's address and that R needs it now.
* **Revoking a token is slightly slower.** Today it closes the worker's data
  connections at once. Here S must first receive the cancel. If S cannot be
  reached, it notices the lost coordinator after 20 s by default. Until then a
  revoked worker could go on reading files it was already allowed to have, one
  for each data connection it had open.
* **The coordinator sends workers more messages.** Today they are bounded by a
  worker's slots. The grant limits above keep the new ones bounded too.

### Threats

| Threat | Answer |
|---|---|
| S sends wrong bytes | SHA-256 does not match; R discards them and uses the coordinator, which stops using S for the rest of its session |
| S is slow or stops | R gives up after 3 s without a connection or 10 s without data, and continues from the coordinator |
| S announces a false size | R compares it with the manifest and drops S |
| S trickles data to delay R | R also gives up if S delivers less than 8 MiB/s over 10 s |
| R reads very slowly to keep S busy | S ends a transfer slower than 8 MiB/s over 10 s |
| A slow worker holds up those waiting for it | The 60 s limits under [Choosing a source](#choosing-a-source) |
| R asks for another job's file | Refused by the coordinator before any grant; S serves only the file named in the grant |
| Someone on the network pretends to be S | Certificate does not match the pinned fingerprint |
| Someone on the network steals a grant | The secret travels only inside TLS |
| A stranger connects to S | 5 s to finish TLS and hello, 1 KiB hello, at most 4 pending per address and 32 in total; no file without a grant |
| R falsely reports that S sent wrong bytes | S is no longer used; files come from the coordinator as today |
| A hostile S gives its cache to someone else | Already possible today; the design gives S no file it did not have |

A file resumed from the coordinator can contain a bad first part from S. The
final check catches it, and R then fetches the whole file from the coordinator.

## Failures

| Event | Result |
|---|---|
| S no longer has the file | S says so; another source or the coordinator |
| S does not answer the grant within 2 s | Grant cancelled; the coordinator serves the file |
| S stops or loses power | R continues from the coordinator at the same offset |
| R stops | Its lease ends as today; the grant is cancelled |
| The coordinator stops | Tasks are lost and run again as today; all grants end |
| A firewall blocks S's port | R falls back after 3 s; that pair is not tried again in this session |
| The disk of R is full, or its cache limit is reached | As today: the task fails to start with the same message |
| S's token is replaced by a new connection | The old session's grants end |

Added time in the worst case:

* waiting: 60 s per task;
* two sources that fail: about 15 s each (2 s for the grant, 3 s to connect,
  10 s without data), so 30 s per task;
* a source just above the speed limit is not a failure. It takes about
  4 minutes for 2 GB, and this can happen for every file of a task. If the
  SHA-256 then does not match, the coordinator sends that file again.

Networks slower than 8 MiB/s therefore keep using the coordinator.

## Compatibility

* `PROTOCOL_VERSION` stays 2 and the database does not change.
* A new feature name, `peer_transfer`, is announced by the coordinator and by
  workers. The new messages go only to peers that announced it. This matters:
  an older peer cannot read an unknown message type.
* `NodeInfo` gets an optional field with the port and fingerprint. Older
  coordinators ignore it.

| Coordinator | Worker | Result |
|---|---|---|
| New | Old | Worker uses the coordinator only |
| Old | New, with `--peer-listen` | Worker warns, keeps the port closed, uses the coordinator |
| New | New, without `--peer-listen` | Can receive from other workers, never serves |

To switch the feature off, restart workers without `--peer-listen`.

## What an operator sees

* `cmesh worker --peer-listen PORT` prints the port and says that it must be
  reachable from the other workers. The help text says to use it on wired
  machines only.
* `cmesh status` marks workers that serve files.
* `cmesh artifacts status` adds the bytes moved directly and the number of
  fallbacks with their reasons. Receivers report these numbers.

## Code it touches

| Part | Change |
|---|---|
| `src/transport.rs` | An identity kept in memory; today's constructor writes one to disk |
| `src/protocol.rs` | Feature name, messages, `NodeInfo` field |
| `src/hub.rs` | `next_source`, `peer_progress` and `peer_done`, using the existing `authorize` |
| `src/coordinator.rs` | Grants, the list of holders, cancelling on lease end and revoke |
| `src/worker.rs` | Listener, serving, asking for a source in `fetch_inputs` |
| `src/transfer.rs` | Resuming one download from a second place |
| `src/artifacts/store.rs` | Opening a file without marking it as used |

Grant bookkeeping should be a state machine without sockets or clocks, like
the scheduler, so that all its orderings can be tested.

## Tests before release

* **Authorization:** another job's file, another worker's grant, a used,
  cancelled or guessed secret, a lease that ended.
* **Bad sources:** wrong bytes, wrong size, wrong first part then fallback, too
  slow, stops at every message boundary, answers late.
* **Long transfers:** more than 60 s, and a receiver that then runs a long task.
* **Waiting:** a slow worker, a worker that cannot serve.
* **`--timeout`:** such a task never gets a direct source, and a task on the
  same worker that is fetching the same file from one switches to the
  coordinator.
* **Lifecycle:** revoke and cancel during a transfer, coordinator restart, a
  full cache on S while it is serving, two tasks on one worker that need the
  same file.
* **Strangers:** idle connections, oversized hello, plain text, wrong
  certificate.
* **Versions:** every pair in the compatibility table, in
  `scripts/test-versions.py`.
* **Windows, macOS and Linux:** including a blocked port.
* **Speed:** at least three wired workers. Release only if it is at least 1.3
  times faster there for new files, and no slower for one worker.

## A smaller change first

**Implemented.** Up to 1.6.3 all workers fetch the same new file at once and
share the coordinator's link, so all of them wait until the end. Now the
coordinator serves **two workers at a time**. It opens no port, needs no new
trust, and works on Wi-Fi. Only the coordinator changes. The rules are in
[TRANSFER_PROTOCOL.md](../TRANSFER_PROTOCOL.md#two-workers-at-a-time).

An earlier version of this document proposed one worker at a time and
calculated that the last worker would be ready no later than today. A
prototype showed that this is wrong.

### Measured with the prototype

A coordinator on a MacBook sent one new 150 MB file over Wi-Fi to 4 workers.
The workers were the released 1.3.0, unmodified. Median of 5 runs:

| | 1st ready | 2nd | 3rd | 4th |
|---|---:|---:|---:|---:|
| Today | 8.0 s | 8.0 s | 8.0 s | 8.0 s |
| One at a time | 3.2 s | 5.7 s | 8.2 s | 10.6 s |
| Two at a time | 4.2 s | 4.2 s | 8.3 s | 8.3 s |

One worker at a time did not fill the link: 55 to 62 MB/s, against 72
to 76 MB/s for four at once.

With an emulated link of 40 MB/s, 4 workers and a 100 MB file (median of 3 to
6 runs):

| Time until the job was done | Today | One at a time | Two at a time |
|---|---:|---:|---:|
| 12 tasks of 3 s | 21.0 s | 18.0 s | 18.9 s |
| 4 tasks, one worker limited to 5 MB/s | 20.3 s | 25.5 s | 25.5 s |
| The same, once that worker is known to be slow | 20.3 s | 20.3 s | 20.3 s |

* The whole job gets faster only if it has more tasks than workers. Otherwise
  some results come earlier, but the job ends at the same time.
* A slow worker that has to wait its turn makes the job end later. The
  coordinator learns its speed only by sending to it. The prototype then
  remembers it for an hour.

### Measured with the finished feature

The same machines and workers as above, one new 150 MB file. The times are
from submitting the job until a task starts, so they include checking and
storing the file on the worker, which the table above does not.

| | 1st starts | 2nd | 3rd | 4th | Job done |
|---|---:|---:|---:|---:|---:|
| 4 tasks, all at once (`--input-workers 0`) | 10.1 s | 10.1 s | 10.1 s | 10.1 s | 10.2 s |
| 4 tasks, two at a time | 5.2 s | 6.1 s | 8.2 s | 8.7 s | 8.8 s |
| 12 tasks of 3 s, all at once | 10.8 s | 10.8 s | 10.8 s | 10.9 s | 24.1 s |
| 12 tasks of 3 s, two at a time | 5.4 s | 6.2 s | 8.3 s | 8.8 s | 19.9 s |

Medians of 5 runs, and of 3 runs for 12 tasks. In one of those 3 the network
was slower for both.

**On a link with room for all workers it costs time.** With everything on one
MacBook (500 MB, 4 workers, 4 runs), the job took 9.1 s with two at a time and
8.0 s with all at once.

### Simulated

400 random networks, once: 2 to 15 workers, links of 12 to 1,200 MB/s, workers
of 1 to 1,200 MB/s, 20 MB to 1 GB for each, and a link speed that varies by up
to 40 %.
Compared with all at once:

* **The workers together ask for more than 3 times the link** (178 networks):
  on average, files arrive after 0.74 of the time (median). The worst case is
  1.66 times.
* **The link has room for all** (138 networks): 1.14 times (median). The worst
  case is 2.8 times.
* On average, files arrive more than 5 % later in 149 of the 400.
* The last worker is more than 2.5 s later in 70, more than 5 s later in 18,
  and at most 20 s later.

So the change is right for a full link, which is what it is for, and a small
loss elsewhere. The tests in `src/turns.rs` hold typical cases of both kinds.

### Not measured

* Workers on separate or wired machines: all 4 ran on one Mac mini, through
  one SSH tunnel.
* More than 4 workers, and uploads at the same time.
* A link faster than gigabit between two machines.

## Alternatives not chosen

* **Give all workers a shared key.** One stolen key would open every worker.
* **Client certificates for workers.** They would work, but need the same
  approval from the coordinator for each file, so they add a key without
  removing the grant.
* **Signed tickets that S checks alone.** They save one message, but need
  matching clocks to expire and a separate way to revoke them.
* **BitTorrent-style pieces.** Faster for one large file, but files would need
  piece lists. Chunked manifests, already sketched in
  [ARTIFACT_STORE.md](../ARTIFACT_STORE.md), would have to come first.
* **Leave outputs on the worker that made them.** Saves an upload, but losing
  that worker would lose finished work.
* **A shared network folder.** Possible today without any change; see the ADR
  on [content-addressed artifacts](../decisions/0001-content-addressed-artifacts.md).

## Decisions for the owner

1. Is an optional open port on workers acceptable at all?
2. Is a revocation delay of up to 20 s, for files the worker was already
   allowed to read, acceptable?

Decided on 2026-12-31: the smaller change comes first, and new features no
longer wait for Alpha 001.
