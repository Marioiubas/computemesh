# Security model

ComputeMesh is remote command execution by design: whoever can submit a job
can run any shell command on every worker. The security model exists to
make sure only the people and machines you intend can do that, and that
nobody on the network can watch or tamper with the traffic.

## Trust model

* **Trusted machines.** Every worker, and the coordinator, is a machine you
  control. A worker sees every command, environment variable and argument it
  is sent, and can report any outcome it likes for the tasks it runs.
* **Trusted admins.** Everyone holding the admin token can run arbitrary
  commands on every worker, as the user each worker runs as. There is one
  admin role; there are no per-user permissions.
* **Untrusted network.** The network between machines (home LAN, office
  Wi-Fi, the internet) is assumed hostile: it can read, drop, replay and
  modify packets and can impersonate hosts. TLS protects against all of
  these except dropping, which shows up as a disconnect.

## Transport: TLS 1.3 with a pinned certificate

On first start the coordinator generates a self-signed certificate and
private key and stores them in its state directory. Its identity is the
SHA-256 fingerprint of the certificate, printed at every start:

```text
  fingerprint:  sha256:d3a661fa…8f7a
```

Workers and the CLI must be given this fingerprint (`-f` or
`CMESH_FINGERPRINT`); there is no default and no trust-on-first-use. A
connection is refused unless the server's certificate hashes to the pin, and
the TLS handshake proves the server holds the matching private key. Names,
dates and issuers in the certificate are deliberately ignored: the pin is
the whole trust decision, as with an SSH host key. Only TLS 1.3 is used.

Key exchange uses the rustls *ring* provider, which offers classical
algorithms (X25519, P-256, P-384) and **no post-quantum hybrid key
exchange**. Recorded traffic could in principle be decrypted by a future
quantum computer ("harvest now, decrypt later"). We accept this for a LAN
batch tool because the alternative provider (aws-lc-rs) needs cmake and a C
toolchain to build; it may become an option in 1.x.

## Credentials: worker token vs admin token

`cmesh coordinator` prints two 128-bit random tokens:

| | Worker token (`w_…`) | Admin token (`a_…`) |
|---|---|---|
| Used by | `cmesh worker` (`-t` / `CMESH_WORKER_TOKEN`) | `cmesh submit/status/job/wait/cancel` (`-t` / `CMESH_ADMIN_TOKEN`) |
| Permits | Joining the mesh, receiving tasks, reporting results for tasks assigned to that connection | Submitting jobs (= running any command on every worker), reading status and task output, cancelling jobs |
| Does not permit | Submitting, reading status or other workers' output, cancelling | Joining as a worker |
| If leaked | An attacker can join, **receive the commands, environment and input files of jobs it is assigned**, and fail or fake the results (and outputs) of those tasks. It cannot run commands on your machines or read other tasks' inputs. | An attacker can run any command on every worker. Treat it like an SSH private key. |

Tokens are compared in constant time. A wrong token, or a worker token used
as an admin token (or the reverse), is rejected with `invalid token`.

Practical advice:

* Pass tokens through the environment variables rather than `-t`:
  command-line arguments are visible to other local users in `ps`. Workers
  do not pass `CMESH_*` variables on to tasks (see below).
* Give the worker token to machines and the admin token only to people.
* The coordinator prints both tokens on every start, so don't run it where
  its stdout is logged somewhere less protected than the state directory.

## What tasks can see of the worker's environment

A task inherits the environment of the `cmesh worker` process that runs it,
**except every variable whose name starts with `CMESH_`** (ASCII case
ignored), which the worker removes since 1.0.1. That covers
`CMESH_WORKER_TOKEN`, `CMESH_ADMIN_TOKEN`, `CMESH_FINGERPRINT`,
`CMESH_COORDINATOR` and anything added later. The only `CMESH_*` variables
a task sees are the ones ComputeMesh sets on purpose: `CMESH_JOB`,
`CMESH_TASK_INDEX`, `CMESH_ATTEMPT`, `CMESH_CPUS` and, for a task with a
GPU reservation (1.2), `CMESH_GPUS`. The worker sets them *after* removing
the inherited ones, so their values always come from the worker; the scrub
itself is unchanged. GPU tasks also get `CUDA_VISIBLE_DEVICES` and
`CUDA_DEVICE_ORDER`, overriding any inherited or `--env` value.

GPU inventories come from workers and are trusted like their other
hardware claims (slots, memory, tags): a worker holding the worker token can
already claim anything it likes. The coordinator still bounds what it
accepts (64 devices, 128-byte names, unique indices). Tests inject fake
inventories through the library's `NodeInfo` instead of a detection
override, so there is no environment variable or hidden flag that could
make a production worker report hardware it lacks; the only way to declare
GPUs by hand is the documented `--gpus` / `--gpu-ids`, which only take
effect when nothing was detected (or restrict what was).

Before 1.0.1 this was not the case: a worker started from a shell that had
exported `CMESH_ADMIN_TOKEN` (as the quick start suggests for the CLI) handed
the admin token, and with it command execution on every machine, to every
task it ran, including third-party scripts. If you ran 1.0.0 workers that
way, rotate the credentials (`cmesh coordinator --rotate-credentials`).

A job cannot put the tokens back either: `--env` / `JobSpec.env` keys
starting with `CMESH_` are rejected at submit (`environment variable … is
reserved`), and a 1.0.1 worker drops such keys if an older coordinator sends
them. Other secrets in the worker's environment (cloud credentials, SSH
agent sockets, …) are still inherited: start workers with only the
environment their tasks should have.

## Artifacts and data connections

*(1.1.)* Job inputs and outputs travel over separate TLS data connections
to the coordinator (same pinned certificate), described in
[TRANSFER_PROTOCOL.md](TRANSFER_PROTOCOL.md). Authorization:

| | Admin token | Worker token |
|---|---|---|
| Open a data connection | yes | only naming a worker id **and** the session secret the coordinator sent that worker's control connection, plus a lease currently `Running` on that worker |
| Ask which blobs the hub has (`missing`) | yes, for any digest (deduplication) | only for a task that collects outputs; **only its own inputs and the lease's own candidates are ever reported present**, everything else is reported missing, and nothing else is pinned |
| Upload | any blob or manifest, within the store quota (`--artifacts-max-bytes`) and blob limit | only for a task that collects outputs; the declared sizes of distinct blobs may total its output limit plus an allowance for the manifest (about 122 MiB); a blob the hub already has but the worker may not know about must still be **sent in full** and is verified before being deduplicated; everything is pinned `candidate:<lease>` and is not downloadable by anyone |
| Download | any blob referenced by a job (its inputs or published outputs, i.e. pinned `job:<id>`); not stray uploads | only the task's input manifest and the blobs it lists |
| Publish outputs | n/a | only through an accepted `task_done` for its own lease, after the coordinator verified the manifest and blobs |

* The lease is re-checked on **every** request, so a data connection can
  do nothing once its task's result is in, its worker is evicted or
  disconnected, or the job is cancelled. An upload already streaming when
  the lease ends may finish, but the hub re-checks the lease right after
  pinning it and unpins it again, so it is collectable like any stray
  blob; partial uploads of an ended lease are aborted and their quota
  reservation released.
* `missing` and `put` are not an existence oracle for workers: a worker
  cannot learn whether the hub holds some other job's input or output
  (for example by hashing guessed file contents) without uploading those
  exact bytes, and cannot pin other blobs to keep them from GC.
* The session secret matters because all workers share one token and
  worker ids and leases are sequential: without it, any worker could name
  another worker's lease. A worker therefore cannot download another job's
  inputs, upload candidates for another lease, or (by reporting a stale
  result) release another worker's candidates.
* Unauthenticated peers get nothing: `HelloData` goes through the same
  pre-authentication limits as every hello (per-IP and global caps, 5 s,
  64 KiB). Authenticated data connections are capped: at most 4 per lease
  and 16 per worker, 64 for all workers together, and a separate pool of
  8 for admins, so neither one lease nor all workers together can lock
  `cmesh submit --input` and `cmesh fetch` out. Deadlines: 60 s idle and
  read, 30 s write.
* Every blob is verified against its SHA-256 by whoever stores it (hub,
  worker cache, `cmesh fetch`), so a corrupted or forged blob is never
  stored under another blob's name, and a worker runs exactly the bytes
  that were submitted.
* Paths can't escape: manifests reject `..`, absolute paths and other
  unportable names; `--collect` patterns are validated at submit; staging
  only creates entries in a fresh empty workspace without following
  symlinks; `cmesh fetch` refuses symlinks under its output directory,
  never overwrites without `--force`, writes each file under a temporary
  name renamed into place only after its digest is verified, and refuses
  (even with `--force`) to write two manifest entries into one file when
  the filesystem treats their names as equal (Unicode NFC/NFD on macOS).

What a worker **can** still do: **fabricate outputs for leases it holds.**
A worker that holds a lease can upload any bytes as that task's outputs and
report success; they will be published as the job's outputs, exactly as a
worker could always report a false exit code. Verify outputs if that
matters, or don't let machines you don't trust join. A worker also sees
every input of every task it is assigned (as it sees every command).

What an admin can do: upload anything up to the quota, and download every
job's inputs and outputs. There is still one admin role.

The worker's artifact cache (`~/.computemesh/worker/artifacts`) and
workspaces belong to the worker's user; tasks run as that user and can read
the cache and other tasks' workspaces. Workspaces are organisational, not a
sandbox (see [WORKSPACE_SEMANTICS.md](WORKSPACE_SEMANTICS.md)).

## Rotation and revocation

* **Tokens:** restart the coordinator with `cmesh coordinator
  --rotate-credentials`. Both tokens are replaced; every worker and client
  must be given the new ones. Revocation is all-or-nothing per role: there
  is no way to revoke one worker while keeping the others.
* **Certificate:** stop the coordinator, delete
  `coordinator-cert.pem` and `coordinator-key.pem` from the state
  directory, start it again. It generates a new identity and prints the new
  fingerprint; every worker and client needs it. Do this if the key file may
  have been copied.
* Restarting the coordinator disconnects everyone, so rotation also ends
  existing sessions.

## Files and permissions

The state directory (default `~/.computemesh`, `--state-dir` /
`CMESH_STATE_DIR`) contains:

| File | Mode (Unix) | Content |
|---|---|---|
| directory itself | 0700 | |
| `coordinator-key.pem` | 0600, set at creation | TLS private key (secret) |
| `credentials.json` | 0600, set at creation | Both tokens in plain text (secret) |
| `coordinator-cert.pem` | 0644 | Public certificate |
| `state.db` (+ `-wal`, `-shm`) | default umask | Jobs, commands, environment variables, task output tails |
| `artifacts/` | default umask; blobs 0444 | 1.1: every job's input and output files, in plain text (not encrypted at rest) |

The coordinator warns at start if the key file is readable by others.
Anyone who can read the state directory can impersonate the coordinator and
use the admin token, so back it up with the same care as an SSH key.
Commands and environment variables are stored in `state.db` in plain text:
don't put secrets in `--env` unless the coordinator's disk is as trusted as
the secret. On Windows no permissions are set; protect the directory with
NTFS ACLs yourself.

## Denial-of-service limits

Unauthenticated peers are cheap to deal with:

* at most 16 connections per source IP and 256 in total may be in the
  handshake phase at once; a new connection waits up to 2 s for a free slot
  and is then closed;
* 5 s to complete the TLS handshake **and** send the hello frame (at most
  64 KiB), after which the slot is freed.

So an attacker on one IP can delay other clients from that same IP by at
most about 5 s per round of idle connections, and cannot lock out other
hosts. Many source addresses (a botnet on your LAN) can still exhaust the
global pool; ComputeMesh is meant for trusted networks.

After authentication:

* frames are capped at 16 MiB;
* jobs are capped at 1,000,000 tasks; job reports at 10,000 tasks (500
  with output) **and** 8 MiB; status replies list at most 1,000 unfinished
  and 100 finished jobs;
* worker-supplied results are cut to 8 KiB per output stream, 1 KiB of
  error text and a 256-byte worker name, with a 64 MiB output budget per
  job, so a worker holding the worker token cannot fill coordinator memory
  or disk through results;
* every frame write has a 30 s deadline, so a peer that stops reading cannot
  block the coordinator;
* coordinator→worker messages are bounded by the worker's slots, worker→
  coordinator messages by its running tasks plus heartbeats.

Not limited, because authenticated parties are trusted: number of worker
connections and number of jobs an admin submits (finished jobs are expired
after 7 days or beyond 1,000 by default).

## Non-goals

ComputeMesh 1.x deliberately does **not** provide:

* **Sandboxing.** Tasks run as ordinary processes with the full rights of
  the user running `cmesh worker`: they can read that user's files, use the
  network, and install things. Run workers under a dedicated low-privilege
  account (or in a VM/container you set up) if that matters. Never run a
  worker as root/Administrator unless every admin should be root on that
  machine. The per-task workspaces of 1.1 do not change this: they are
  fresh directories, not a sandbox.
* **Multi-tenant isolation.** All admins share one namespace: anyone with
  the admin token can see, and cancel, every job and its output.
* **Resource enforcement.** `--mem` and `--cpus` are scheduling
  reservations, not cgroups or OS limits.
* **Per-worker identity.** Workers share one token; a worker cannot be
  revoked individually and is not authenticated by certificate.
* **Post-quantum key exchange** (see above).
* **Containment of a hostile task.** The worker kills a task's process
  tree on timeout, cancel and disconnect (a process group on Unix, a Job
  Object on Windows, see
  [failure-semantics.md](failure-semantics.md#process-trees)). This is
  cleanup, not a sandbox: on Unix a descendant can leave the group with
  `setsid`, on either platform a task can ask another service (a scheduled
  task, `systemd-run`, a launch agent) to start processes for it, and after
  a normal exit background processes are left running by design.
* **Protection from a malicious worker.** A worker can return false results
  for tasks it is assigned, including fabricated output files (1.1). If
  results matter, verify them, or don't let machines you don't trust join.

## Reporting vulnerabilities

See [SECURITY.md](../SECURITY.md).
