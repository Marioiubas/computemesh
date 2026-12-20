# ComputeMesh master roadmap

Status as of 2026-12-20, branch `rc/1.3` (version `1.3.0-rc.1`).

Every capability below is labelled with one of four states, and they are not
interchangeable:

| State | Meaning |
|---|---|
| **implemented** | The code is on a branch. Nothing more is claimed. |
| **tested** | Covered by ComputeMesh's own automated tests, which passed on the platforms named. |
| **independently accepted** | Passed the Noetform Assurance acceptance suite, with a verdict recorded by its owner. ComputeMesh's implementing agent never records or changes these verdicts. |
| **research** | Design only. No code is planned for the current release. |

No capability is **independently accepted** yet. Alpha 001 remains
**NOT ACCEPTED** until its owner re-runs the suite and records a verdict.

## Releases

| Release | Scope | State |
|---|---|---|
| 1.2.1 | Security release | Published (tag `v1.2.1`, crates.io) |
| 1.2.2 | Maintenance: `cmesh wait` / `submit --wait` exit 2 for a user-cancelled job | Implemented and tested on branch `release-1.2.2` (`9e51a1b`). Not pushed, tagged or published. |
| 1.3.0 | Unified substrate: services, execution backends (Sandbox broker), `computemesh.cli/v1` JSON, `doctor`, hardware discovery v2 | Release candidate `rc/1.3`, implemented and tested locally. Not pushed. |
| 1.4–2.0 | See [Later](#later) | Not started. Blocked by the Phase 1 gate. |

## Phase 1: Alpha 001 release closure

Two Alpha 001 cases blocked on ComputeMesh.

### `cancelled-workload-released-1.2.1` (was FAIL)

- **Defect.** The released 1.2.1 `cmesh wait` exits 0 for a job a user cancelled.
  - It was reproduced against the real 1.2.1 binary: `wait` printed `2 cancelled` and exited 0.
- **Fix.** 1.2.2 changes `exit_code` so any failed or cancelled task, or a cancel reason, gives 2.
- **Tests.**
  - The unit test `wait_exits_nonzero_unless_every_task_succeeded`.
  - The real-binary test `tests/cli_exit.rs`. It follows the suite's steps:
    1. Start 2 `sleep` processes.
    2. `cancel` exits 0.
    3. `wait` prints `2 cancelled` and exits 2.
    4. Afterwards 0 processes are left.
- **1.3.** The RC already gives the same exit status through `job_state`. 1.2.2 was merged into it, and both tests pass there.
- **Still needed before acceptance.** These are owner decisions:
  1. Approve, tag and publish 1.2.2.
  2. Decide whether the suite's `CMESH_MAIN` pin moves from 1.2.1 to 1.2.2. The pin and the case name belong to Noetform Assurance, and this branch does not change them.

### `isolation-unavailable-computemesh` (was MISSING)

- **Implemented.** The broker execution backend (`--isolation broker`) is merged into `rc/1.3`.
- **Tested locally on macOS (aarch64).** The real Sandbox broker came from the pinned commit `1893840`, with backend `macos-seatbelt`, run through `scripts/broker-acceptance.sh`. The required mode passed 2 of 2 tests:
  - Outputs are collected from the sandboxed workspace.
  - Writes outside the workspace are denied.
  - Only the job's environment reaches the sandbox.
  - A job authorised against another policy is never placed.
  - The timeout ends the sandboxed task.
  - A worker whose `--broker` is missing refuses to start.
- **Fail-closed paths, covered by unit and mesh tests.**
  - A client refuses broker jobs and services when the coordinator does not advertise the feature.
  - The scheduler places a broker job only on a worker whose broker serves the job's policy digest.
  - A worker with no broker fails the task instead of running it natively.
  - Database schema 4 makes 1.0–1.2 refuse a 1.3 database. Without it they would replay broker jobs as native ones.
- **Still needed before acceptance.** The suite hardcodes this case as MISSING, in IntelligenceOS `platform/acceptance/run_acceptance.sh`. Wiring a real check there is a change to the acceptance contract. It is for the suite's owner to propose and approve, not for this branch.

### Required broker tests

- `tests/broker.rs` skips, and prints `SKIPPED`, when `CMESH_TEST_BROKER` is unset.
- Setting `CMESH_REQUIRE_BROKER=1` turns that skip into a failure.
- `scripts/broker-acceptance.sh` sets the required mode. It then:
  - checks that `broker`, `brokerd` and `broker-sandbox-shim` exist;
  - records the ComputeMesh commit and the output of `broker capabilities`;
  - fails on any `SKIPPED` line, or when no test ran.
- Without a real broker, the run fails. Verified both ways on 2026-12-20.
- **Not done:** CI does not run the broker tests yet. That needs a Sandbox build in CI (see [Open decisions](#open-decisions)).

### Branch reconciliation

| Branch | Content | Disposition |
|---|---|---|
| `main` | 1.2.1 | Base for 1.2.2. |
| `release-1.2.2` | 1.2.2 fix | Merged into `rc/1.3`. Awaiting release approval. |
| `pivot/services` (PR #8) | Services, JSON v1, `doctor`, hardware v2, Windows fixes | Merged into `rc/1.3`. |
| `sandbox-backend` (PR #9) | Broker backend and review fixes | Merged into `rc/1.3`. |
| `claude/intelos-integration` | An early, unversioned JSON output | Superseded by `computemesh.cli/v1`. Recommend closing it without merging. |

Conflict resolutions in the 1.3 merge, beyond keeping both sides' fields:

- **Broker services are refused.** A service with `--isolation broker` is refused at submit, because replica restarts, ports and health checks are not defined for `broker exec`. This keeps those jobs from running in a weaker tier.
- **The client refuses services on an old coordinator.** `submit_with_id` now refuses services when the coordinator lacks the `services` feature. An older coordinator would run each replica once, as a task.
- **The JSON output shows each worker's broker.** In `cmesh status --json`, each worker gains `broker: {contract, policy_digest} | null`. This is a compatible addition within `computemesh.cli/v1`.

## Compatibility matrix (1.3.0-rc.1)

| Combination | Behaviour |
|---|---|
| 1.3 client, 1.0–1.2 coordinator | Plain jobs work. The client refuses services, broker jobs, GPU jobs (before 1.2) and dependencies (before 1.2), and never sends them. |
| 1.3 coordinator, 1.0–1.2 worker | Plain jobs run. Service replicas and broker jobs are never placed on it, because it advertises neither feature. They wait with a reason. |
| 1.3 worker without `--broker` | Runs native jobs only. Broker jobs are not placed on it. |
| 1.3 worker with a missing or broken `--broker` | Refuses to start. |
| 1.0–1.2 database opened by 1.3 | Migrated to schema 4. |
| 1.3 database opened by 1.0–1.2 | Refused (`min_version` 1.3.0). Back up the state directory before upgrading. |
| `--json` consumers | `computemesh.cli/v1` only grows compatibly. Fields are added; none are removed or renamed. |
| Exit codes | `wait` / `submit --wait`: 0 only if every task succeeded. Failed or cancelled work gives 2. Command errors give 1. From 1.2.2. |

The wire protocol is negotiated by `features`. See
[protocol.md](protocol.md).

## Platform matrix

| Platform | Native jobs, services | Broker isolation |
|---|---|---|
| macOS aarch64 | Tested locally (and in CI on PRs #8 and #9) | Tested locally against Sandbox `1893840` (`macos-seatbelt`). Memory and process-count limits are **unsupported** by that backend, and its own `broker capabilities` reports so. |
| Linux x86_64 | Tested in CI on PRs #8 and #9. The merged RC has not been through CI. | Not tested. Depends on Sandbox's Linux backend. |
| Windows x86_64 | Tested in CI on PRs #8 and #9. The merged RC has not been through CI. | Not available. Broker tasks fail with "not available on this OS" and never run natively. |

## Known limitations (1.3.0-rc.1)

- **Services cannot run under broker isolation.** They are refused at submit.
- **The broker does not isolate GPUs.** Broker jobs cannot reserve GPUs.
- **Untimed broker jobs are capped at 24 hours** (`UNTIMED_WINDOW_SECS`).
- **The broker refuses some job requests.** The rules: at most 4096 bytes per argument, at most 124 environment variables, names `[A-Za-z0-9_]`, and no NUL. It also refuses secret-like variable names, such as `TOKEN` or `PASSWORD`. ComputeMesh refuses such jobs at submit.
- **No downgrade to 1.2 once a coordinator has opened its database with 1.3.**
- **RUSTSEC-2026-0459.** This SQLite advisory affects the bundled SQLite. The fix needs rusqlite 0.41, which raises the MSRV from 1.88 to 1.89. Not yet decided.
- **The merged RC has not run in CI.** CI runs the tests on Linux and macOS, plus separate Linux and Windows jobs. The RC was verified on macOS only, locally.

## Open decisions

These are for the owner. Nothing here is decided by this branch.

1. Release 1.2.2: push `release-1.2.2`, tag `v1.2.2` and publish it.
2. Push `rc/1.3` and open a PR, so CI covers Linux and Windows. This would supersede PRs #8 and #9.
3. Close `claude/intelos-integration`.
4. Decide whether to move Alpha 001's `CMESH_MAIN` pin to 1.2.2, and how to wire `isolation-unavailable-computemesh`. This goes through Noetform Assurance (`proposed/*` only).
5. Decide whether to build Sandbox in CI, so the broker tests run in required mode on every PR.
6. Decide on the RUSTSEC-2026-0459 fix and the MSRV 1.89 bump it needs.

## Later

These stay **research** until the Phase 1 gate is closed, which needs every required Alpha 001 case to pass.

- **1.4:** Linux broker backend validation; broker-isolated services.
- **1.5+:** Scheduling policy, quotas, multi-coordinator.
- **2.0:** Speculative. Not started, by instruction.

A separate `NOETFORM_FABRIC_ARCHITECTURE.md` is not written yet. Its scope
depends on decisions 2 and 4.
