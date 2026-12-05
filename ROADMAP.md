# Roadmap

## What 1.0 promises

1.0 means the CLI, the wire protocol and the failure semantics are stable,
and every claim in the documentation is backed by a test or a benchmark
(see [docs/AUDIT.md](docs/AUDIT.md) for how that definition was chosen). It
does not mean "feature complete".

## Why these features don't gate 1.0

Everything below is **additive**. Each can ship in a 1.x release without
breaking existing workers, clients, scripts or state:

* new CLI flags and subcommands don't change existing ones;
* new protocol fields are optional with defaults, and new message types are
  only sent to peers that announce support (see
  [docs/protocol.md](docs/protocol.md#versioning-and-compatibility));
* new state goes into new SQLite migrations.

Holding 1.0 back for them would delay the guarantees that matter now
(encrypted transport, durable state, correct leases, measured performance)
in exchange for features that don't depend on a version bump. Several of them
also pull in heavy dependencies (a web stack, GPU libraries, Python
packaging) and deserve their own design rather than being rushed into 1.0.

## Planned for 1.x

Order is rough priority, not a schedule.

* **Windows process-tree cleanup (Job Objects).** Today a timeout, cancel
  or disconnect on Windows kills only the `cmd` shell; processes it started
  keep running. Assigning each task to a Job Object with
  `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` gives Windows the same guarantee Unix
  gets from process groups. This is the one item that fixes a documented
  limitation rather than adding a feature.
* **File staging.** Done in 1.1 (`--input`, `--collect`, `cmesh fetch`;
  see docs/TRANSFER_PROTOCOL.md). Follow-ups: content-defined chunking so an
  edited large file is not re-sent whole, a stat cache so re-submits do not
  re-hash every input, and peer-to-peer distribution to take the
  coordinator's link out of the data path.
* **GPU detection and VRAM reservations.** Detect NVIDIA (NVML) and Apple
  GPUs, add the `gpu` tag automatically and let tasks reserve VRAM the way
  `--mem` reserves memory.
* **LAN discovery.** mDNS/DNS-SD so `cmesh worker` can find a coordinator on
  the local network without an address. The fingerprint still has to be
  confirmed, so discovery never weakens pinning.
* **Web dashboard.** A read-only status page first (workers, jobs, failures
  with output), served by the coordinator behind the admin token.
* **Python SDK.** Submit jobs and read results from Python, speaking the
  documented protocol, for notebooks and sweep frameworks.
* **Task dependencies (DAGs).** "Run the aggregation task after these
  tasks", so pipelines like render → encode don't need an outer script.

Smaller items we know about:

* Warn when a job's requirements match no connected worker (the scheduler
  can already compute this; it isn't surfaced yet).
* Per-worker credentials, so one machine can be revoked without rotating
  everyone.
* An optional post-quantum TLS key exchange (aws-lc-rs provider) for users
  who can build it.

## Not planned

* Pooling memory or GPUs across machines into one big computer.
* Sandboxing or multi-tenant isolation: run workers under an account or in
  a container whose rights you are happy to give every admin.
* A replicated, highly available coordinator (see
  [docs/architecture.md](docs/architecture.md#alternatives-considered)).
