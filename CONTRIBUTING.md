# Contributing to ComputeMesh

Thanks for helping. ComputeMesh aims to stay small: one binary, few
dependencies, and every claim in the docs backed by a test or a benchmark.

## Build

Requires Rust 1.89 or newer (1.88 before 1.3) (`rust-version` in `Cargo.toml`, checked by the
`msrv` CI job against the committed `Cargo.lock`). The TLS stack
uses the *ring* provider and SQLite is bundled, so no C toolchain beyond
what `cargo` needs, and no cmake.

```bash
cargo build              # debug
cargo build --release    # target/release/cmesh
```

## Test

```bash
cargo test               # unit, property, end-to-end and doc tests
cargo test --lib         # unit and property tests only (what Windows CI runs)
cargo test --test mesh   # end-to-end tests only (Unix)
```

The end-to-end tests in `tests/mesh.rs` start real coordinators and workers
over TLS on localhost and run real processes; they take a few seconds.
`CMESH_LOG=debug` turns on logs when you run the binary.

`tests/soak.rs` kills and freezes the coordinator and the workers at random
while many jobs run. After a change to the coordinator, the worker or
storage, also run the long version. It takes five to eight minutes:

```bash
CMESH_SOAK_JOBS=1000 CMESH_SOAK_SEED=1 cargo test --test soak -- --nocapture
```

`scripts/test-versions.py` tests your build together with released versions:
every mix of old and new coordinator, worker and client, and a state
directory that goes to the new version and back. CI runs it on Linux. It
downloads the releases once into `target/releases` and takes about two
minutes:

```bash
cargo build --bin cmesh
python3 scripts/test-versions.py
```

After a release, add it to `RELEASES` in that script. CI fails if the last
release of an earlier 1.x is missing there.

`scripts/test-sandbox-versions.py` tests your build with several commits of
[Sandbox](https://github.com/Marioiubas/sandbox), given a full clone of it.
CI runs it on Linux and macOS when the broker backend or its tests change.
It takes about a minute, and a few more the first time to build them:

```bash
python3 scripts/test-sandbox-versions.py ../sandbox --build target/sandbox
```

## Lint and format

CI runs exactly these on Linux and macOS; please run them before opening a
pull request:

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

Windows CI runs `cargo build` and `cargo test --lib`.

## Benchmarks

```bash
cargo bench                       # both benches
cargo bench --bench scheduler     # pure scheduler
cargo bench --bench e2e           # coordinator + workers over TLS (Unix)
```

If a change can affect performance, include before/after numbers and your
environment (see [docs/benchmarks.md](docs/benchmarks.md)). Don't edit the
published numbers without re-running the benchmarks.

## Where things live

| Path | What |
|---|---|
| `src/scheduler.rs` | Pure scheduling state machine: most logic changes start here, with unit tests and the `check_invariants` property test |
| `src/coordinator.rs`, `src/worker.rs` | Networking around it |
| `src/protocol.rs` | Wire format; read [docs/protocol.md](docs/protocol.md) before changing it |
| `src/storage.rs`, `src/persist.rs` | SQLite schema and the scheduler-to-storage glue |
| `src/transport.rs` | TLS and fingerprint pinning |
| `docs/` | Architecture, protocol, failure semantics, security model, benchmarks |

## Rules for changes

* **Protocol**: within 1.x, only additive, backward-compatible changes (new
  optional fields with serde defaults). Never send a new message type to a
  peer that hasn't announced support for it. See
  [docs/protocol.md](docs/protocol.md#versioning-and-compatibility).
* **Database**: append a new entry to `MIGRATIONS` in `src/storage.rs`;
  never edit a released one.
* **Behaviour**: if you change what happens on a failure, update
  [docs/failure-semantics.md](docs/failure-semantics.md) and add a test.
* **Dependencies**: think twice. Prefer the standard library.
* **Docs**: keep claims honest; if something isn't implemented on a
  platform, say so.

## Commits and pull requests

Small, focused commits with a message that explains *why*. Add an entry to
[CHANGELOG.md](CHANGELOG.md) under the unreleased version for user-visible
changes.

## Security issues

Please don't open public issues for vulnerabilities; see
[SECURITY.md](SECURITY.md).

## License

By contributing you agree that your contributions are dual-licensed under
MIT or Apache-2.0, like the rest of the project.
