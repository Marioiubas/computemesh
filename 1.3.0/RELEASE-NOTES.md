**ComputeMesh 1.3.0: services, sandboxed jobs and versioned JSON (2026-12-22)**

### Before you upgrade
- **Back up the coordinator's state directory.** The database moves to schema 4, and 1.2 refuses to open it afterwards.
- **Upgrade every `cmesh` client too**, not only the coordinator and workers. An older client drops isolation options written in the wrong place and runs the job natively.
- **Building from source needs Rust 1.89 or newer.** The pre-built binaries below are unaffected.
- **IntelligenceOS:** upgrade ComputeMesh first or at the same time as the IntelligenceOS change that reads `computemesh.cli/v1`. It changes the exit codes of `intelos mesh`.

### Added
- **Services.** `cmesh service run|list|stop` keeps replicas of a long-running process alive, with ports, health checks and restarts. `--runtime llama.cpp --model FILE.gguf` serves a model. See `docs/services.md`.
- **Sandboxed jobs.** `cmesh submit --isolation broker --broker-policy sha256:…` runs a job's tasks through Sandbox's broker, on Linux and macOS workers. Such a job waits for a suitable worker and never runs natively.
- **Versioned JSON.** `--json` prints one `computemesh.cli/v1` document. See `docs/json-output.md`.
- **`cmesh doctor`** checks a machine's setup and its connection to a coordinator.
- **More hardware details** in `cmesh status --hardware`, and automatic tags for installed model runtimes.

### Changed and fixed
- **`cmesh wait` and `submit --wait` exit 2 for a cancelled job**, as in 1.2.3.
- **SQLite 3.54.1** fixes RUSTSEC-2026-0459 / CVE-2026-119375, as in 1.2.3.
- **Task workspaces are created `0700`**, whatever the worker's umask.
- **Windows workers report their memory**, so jobs that reserve memory can run on them.

### Known limitations
- **The sandbox does not confine reads to the workspace.** A broker task can read whatever the worker's user can read, except paths your `broker.toml` denies. That can include a coordinator's admin token on the same machine, and other jobs' inputs.
  - Run broker workers as their own user, never as the coordinator's, and set the deny list described in `docs/platforms.md`.
  - Even with that list, a task can read the files of tasks running at the same moment, unless the workers are separated as described there.
- `cmesh` refuses isolation options written after the command, but passes its other options on to the command without a warning. Put `cmesh` options before the command.
- No output shows whether a job was isolated.
- `--cpus`, `--mem` and `--gpus` are reservations, not enforced limits.

The full list is in `CHANGELOG.md`.

### Verifying the download
- **Checksums:** check each archive against `SHA256SUMS`.
- **Rebuilding from source:** the builds are reproducible. Check out the tag and run `sh scripts/build-release.sh <target> out`; see `docs/reproducible-builds.md`. The macOS and Linux archives were rebuilt byte-identical outside CI.
