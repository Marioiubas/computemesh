# Roadmap

## What 1.x promises

1.0 means the CLI, the wire protocol and the failure semantics are stable,
and every claim in the documentation is backed by a test or a benchmark
(see [docs/AUDIT.md](docs/AUDIT.md) for how that definition was chosen). It
does not mean "feature complete".

Everything on this page is **additive**. Each item can ship in a 1.x release
without breaking existing workers, clients, scripts or state:

* new CLI flags and subcommands don't change existing ones;
* new protocol fields are optional with defaults, and a client only uses a
  new feature after the coordinator announced it (see
  [docs/protocol.md](docs/protocol.md#versioning-and-compatibility));
* new state goes into new SQLite migrations.

## Shipped

| Release | What |
|---|---|
| 1.0 | TLS 1.3 with a pinned certificate, durable SQLite state, execution leases, cancellation, retention, measured scheduler |
| 1.0.1 (in 1.1) | Credentials scrubbed from task environments, durable-completion reporting, idempotent submits, blocked-job reasons, Windows Job Objects, real MSRV |
| 1.1 | Portable workloads: content-addressed artifact store, `--input` / `--collect` / `cmesh fetch`, per-task workspaces, lease-fenced outputs |
| 1.2 | Pipelines and hardware: job dependencies (`--after`, `--inputs-from`), GPU detection and reservations (`--gpus`, `--vram`), per-worker tokens (`cmesh token`) |

## Planned for 1.x

Order is rough priority, not a schedule.

* **Smarter transfers.** Content-defined chunking so an edited large file
  (a `.blend`, a dataset) is not re-sent whole; a stat cache so re-submits
  don't re-hash unchanged inputs; peer-to-peer distribution to take the
  coordinator's link out of the data path.
* **Task-level dependencies.** 1.2 dependencies are per job, and every task
  of an `--inputs-from` job stages every output of the dependency. Mapping
  task *i* to dependency task *i* would cut staging for map-style pipelines.
* **LAN discovery.** mDNS/DNS-SD so `cmesh worker` can find a coordinator on
  the local network without an address. The fingerprint still has to be
  confirmed, so discovery never weakens pinning.
* **Web dashboard.** A read-only status page first (workers, GPUs, jobs,
  dependencies, failures with output), served by the coordinator behind the
  admin token.
* **Python SDK.** Submit jobs and read results from Python, speaking the
  documented protocol, for notebooks and sweep frameworks.
* **More GPU vendors.** Automatic detection of AMD (`rocm-smi`) and Intel
  GPUs; today they can be declared by hand with `cmesh worker --gpus N`.
* An optional post-quantum TLS key exchange (aws-lc-rs provider) for users
  who can build it.

## Not planned

* Pooling memory or GPUs across machines into one big computer.
* Sandboxing or multi-tenant isolation: run workers under an account or in
  a container whose rights you are happy to give every admin. GPU and
  memory reservations are scheduler bookkeeping, not enforced limits.
* A replicated, highly available coordinator (see
  [docs/architecture.md](docs/architecture.md#alternatives-considered)).
