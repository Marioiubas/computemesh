# ComputeMesh master roadmap

Status as of 2027-01-01, after the release of `v1.7.0`.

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
| 1.2.2 | Maintenance: `cmesh wait` / `submit --wait` exit 2 for a user-cancelled job | **Held by the owner** (affected SQLite). Kept unpublished as the historical candidate: `release-1.2.2` at `278c45e`, PR #12. |
| 1.2.3 | 1.2.2 plus SQLite 3.54.1 (RUSTSEC-2026-0459). MSRV 1.89. Schema unchanged. | **Released 2026-12-20.** Built from `62fbc19`; the GitHub release, `main` and crates.io all match the reviewed candidate. PR #13 merged. |
| 1.3.0 | Unified substrate: services, execution backends (Sandbox broker), `computemesh.cli/v1` JSON, `doctor`, hardware discovery v2, SQLite 3.54.1, MSRV 1.89 | **Released 2026-12-22** (tag `v1.3.0` at `95f7339`, GitHub, crates.io), with the owner's authorization: rc.11 (`6b25d7c`) plus the version number and documentation only; `src/` and `tests/` are unchanged. rc.11 passed CI twice, both macOS targets rebuilt byte-identical, and its independent broker re-acceptance gave ACCEPT (macOS arm64) with three Low findings, of which the two about documentation (D-2, and the wording part of O-3) are corrected here. Earlier results it builds on: rc.9 (`e4a7c96`) passed independent verification and got conditional release approval from an independent supervisor (2026-12-21), and the Windows health-check verification passed on rc.9 and rc.10. The conditions are listed under [Open decisions](#open-decisions). rc.1–rc.11 stay frozen unchanged as `candidate/1.3.0-rc.N`. PR #11 merged. |
| 1.4.0 | A job's isolation in the output (O-3), warnings for misplaced options (O-2) and secret-looking `--env` names, `cmesh worker --env-allow` (issue #10), serde 1.0.230. Protocol version and database schema unchanged. | **Released 2026-12-22** (tag `v1.4.0` at `ef0f68f`, GitHub, crates.io), with the owner's authorization. CI passed, including the broker tests on Linux and macOS. All five release archives are byte-identical to the reviewed build, both macOS targets were rebuilt byte-identical outside CI, and the crates.io package matches the tag. An upgrade from 1.3.0 and a rollback to it kept all jobs and output (macOS arm64). It had no independent verification round. PRs #35, #37, #38 and #39 merged. |
| 1.4.1 | Bug fix in the coordinator: tasks stopped by a cancel that storage could not save run again after a restart (PR #43, reported in PR #42). Protocol version and database schema unchanged. | **Released 2026-12-23** (tag `v1.4.1` at `6a57577`, GitHub, crates.io), with the owner's authorization. CI passed, including the broker tests on Linux and macOS. All five release archives are byte-identical to the reviewed build, both macOS targets were rebuilt byte-identical outside CI, and the crates.io package matches the tag. Upgrading from 1.4.0 repaired jobs left half-stopped by a failed cancel, and a rollback to 1.4.0 kept the results (macOS arm64). It had no independent verification round. PRs #43 and #44 merged. |
| 1.5.0 | Bug fixes in the coordinator (state that could not be saved, two coordinators on one state directory, publishing outputs), retries on another machine, `cmesh fetch --flatten` (issue #3), `.deb` packages and a Homebrew tap (issue #5). Protocol version and database schema unchanged. | **Released 2026-12-25** (tag `v1.5.0` at `ab0993a`, GitHub, crates.io, Homebrew tap), with the owner's authorization. CI passed, including the broker tests on Linux and macOS. All five release archives and both `.deb` packages are byte-identical to the reviewed build, both macOS targets were rebuilt byte-identical outside CI, and the crates.io package matches the tag. An upgrade from 1.4.1 and a rollback to it kept all jobs and output (macOS arm64). It had no independent verification round. PRs #46 to #51 merged. |
| 1.5.1 | Bug fix in the coordinator and the worker: with a full disk on the coordinator, finished tasks wait for space instead of using up their attempts (PR #54). Tested scripts for backup and restore, a dispatch latency benchmark, more storage fault tests. Protocol version and database schema unchanged. | **Released 2026-12-25** (tag `v1.5.1` at `c38fc0f`, GitHub, crates.io, Homebrew tap), with the owner's authorization. CI passed, including the broker tests on Linux and macOS. All five release archives and both `.deb` packages are byte-identical to the reviewed build, both macOS targets were rebuilt byte-identical outside CI, and the crates.io package matches the tag. An upgrade from 1.5.0 and a rollback to it kept all jobs and output (macOS arm64). It had no independent verification round. PRs #53 to #57 merged. |
| 1.6.0 | `cmesh status`, `job` and `wait` say why a queued job waits (PR #59), and `cmesh job` shows the CPU time and the peak memory of each task (PR #60). Measurements only: no limits, and placement is unchanged. Protocol version and database schema unchanged. | **Released 2026-12-26** (tag `v1.6.0` at `abd10d5`, GitHub, crates.io, Homebrew tap), with the owner's authorization. CI passed, including the broker tests on Linux and macOS. All five release archives and both `.deb` packages are byte-identical to the reviewed build, both macOS targets were rebuilt byte-identical outside CI, and the crates.io package matches the tag. Upgrades from 1.5.1 and from 1.3.0 and rollbacks to them kept all jobs and output (macOS arm64). It had no independent verification round. PRs #59 to #61 merged. |
| 1.6.1 | Bug fixes in the coordinator (a start while the database is locked, PR #63; why a service waits and the count of `token revoke`, PR #64) and in the worker (task directories that stayed behind, PR #64). A test with many jobs while programs are killed, and tests against the released versions. Protocol version and database schema unchanged. | **Released 2026-12-27** (tag `v1.6.1` at `eba7a84`, GitHub, crates.io, Homebrew tap), with the owner's authorization. CI passed, including the broker tests on Linux and macOS. All five release archives and both `.deb` packages are byte-identical to the reviewed build, both macOS targets were rebuilt byte-identical outside CI, and the crates.io package matches the tag. The released binary passed `scripts/test-versions.py` against 1.1.0 to 1.6.0 (macOS arm64); upgrades from 1.3.0, 1.4.1, 1.5.1 and 1.6.0 and rollbacks to them kept all jobs and output. It had no independent verification round. PRs #63 to #65 merged. |
| 1.6.2 | Bug fix in the worker: a task that is stopped by its timeout, a cancel or a failed health check keeps what it printed (PR #67). Protocol version and database schema unchanged. | **Released 2026-12-28** (tag `v1.6.2` at `51c3853`, GitHub, crates.io, Homebrew tap), with the owner's authorization. The changelog inside the tag says 2026-12-27, the day it was tagged. CI passed, including the broker tests on Linux and macOS. All five release archives and both `.deb` packages are byte-identical to the reviewed build, both macOS targets were rebuilt byte-identical outside CI, and the crates.io package matches the tag. The released binary passed `scripts/test-versions.py` against 1.1.0 to 1.6.1 (macOS arm64); upgrades from 1.3.0, 1.4.1, 1.5.1 and 1.6.1 and rollbacks to them kept all jobs and output. It had no independent verification round. PRs #67 and #68 merged. |
| 1.6.3 | Bug fix for Linux in the coordinator, the workers and the clients: a connection that the other side closes no longer ends the program (PR #71). A tested list of the Sandbox versions that work (PR #70). Protocol version and database schema unchanged. | **Released 2026-12-31** (tag `v1.6.3` at `51e6206`, GitHub, crates.io, Homebrew tap), with the owner's authorization. The changelog inside the tag says 2026-12-29, the day it was prepared. CI passed, including the broker tests on Linux and macOS. All five release archives and both `.deb` packages are byte-identical to the reviewed build, both macOS targets were rebuilt byte-identical outside CI, and the crates.io package matches the tag. The released binary passed `scripts/test-versions.py` against 1.1.0 to 1.6.2 (macOS arm64); upgrades from 1.3.0, 1.4.1, 1.5.1 and 1.6.2 and rollbacks to them kept all jobs and output. The fix itself was tested on Linux in CI only. It had no independent verification round. PRs #70, #71 and #72 merged. |
| 1.7.0 | The coordinator sends large new input files to two workers at a time (`--input-workers`, PR #76). Protocol version and database schema unchanged. | **Released 2027-01-01** (tag `v1.7.0` at `88b176e`, GitHub, crates.io, Homebrew tap), with the owner's authorization. CI passed, including the broker tests on Linux and macOS. All five release archives and both `.deb` packages are byte-identical to the reviewed build, both macOS targets were rebuilt byte-identical outside CI, and the crates.io package matches the tag. The released binary passed `scripts/test-versions.py` against 1.1.0 to 1.6.3 (macOS arm64); upgrades from 1.3.0, 1.4.1, 1.5.1 and 1.6.3 and rollbacks to them kept all jobs and output. The released binaries also sent large files from a Mac to five workers on one Linux machine: a service with a health check did not wait for a turn, and the coordinator tried more workers again after about 20 s. It had no independent verification round. PRs #76 and #77 merged. |
| Later | See [Later](#later) | Not started. No longer blocked by Alpha 001. |

## Phase 1: Alpha 001 release closure

Two Alpha 001 cases blocked on ComputeMesh.

### `cancelled-workload-released-1.2.1` (was FAIL)

- **Defect.** The released 1.2.1 `cmesh wait` exits 0 for a job a user cancelled.
  - It was reproduced against the real 1.2.1 binary: `wait` printed `2 cancelled` and exited 0.
- **Fix.** 1.2.2 changed `exit_code` so any failed or cancelled task, or a cancel reason, gives 2. 1.2.3 carries the same fix and is the 1.2 release proposed for review.
- **Tests.**
  - The unit test `wait_exits_nonzero_unless_every_task_succeeded`.
  - The real-binary test `tests/cli_exit.rs`. It follows the suite's steps:
    1. Start 2 `sleep` processes.
    2. `cancel` exits 0.
    3. `wait` prints `2 cancelled` and exits 2.
    4. Afterwards 0 processes are left.
- **1.3.** The RC already gives the same exit status through `job_state`. 1.2.2 was merged into it, and both tests pass there.
- **Still needed before acceptance.** These are owner decisions:
  1. Independently accept and authorize a replacement release: 1.2.3 or 1.3.
  2. Only after that acceptance, decide whether the suite's `CMESH_MAIN` pin moves from 1.2.1. The pin and the case name belong to Noetform Assurance, and this branch does not change them.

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
  - captures cargo's real exit status (no pipeline), and fails on a nonzero
    exit, any `SKIPPED`/`FAILED`/`panicked` line, no passing summary, or a
    required test that did not report `ok`.
- **Review finding, fixed.** The first version piped `cargo test` through
  `tee` under POSIX sh, so a failing cargo after a successful-looking
  summary reported PASS. `scripts/test-broker-acceptance.sh` now injects
  that fault and ten others (missing or non-executable binaries, a skipped
  test, zero tests, a missing required test, failing `capabilities`). The
  old runner wrongly passes three of them.
- **Mandatory CI.** The `broker` jobs build Sandbox at the pinned revision
  (`1893840fd026b0ca6aa4eeb0f8e6831f9f090c85`, set in `ci.yml`) on
  ubuntu-24.04 (bubblewrap) and macos-15 (Seatbelt), then run the runner's
  regression tests and the broker tests in required mode.
- **Scenarios covered against the real broker:**
  - positive execution and output collection;
  - writes outside the workspace denied;
  - environment scoping;
  - isolation unavailable (only a native worker: the job waits);
  - isolation lost after registration (tasks fail, never run natively);
  - policy mismatch (never placed);
  - timeout, and cancel with a detached grandchild, leaving no process;
  - outputs written before a cancel are never published;
  - a missing broker stops the worker from starting.
- **Covered elsewhere:** a zombie lease uploading outputs after eviction
  is refused coordinator-side whatever the backend
  (`tests/artifacts.rs`: `a_stale_lease_cannot_publish_outputs`). A broker
  result for the wrong attempt is rejected (`src/isolation/tests.rs`).

### Branch reconciliation

| Branch | Content | Disposition |
|---|---|---|
| `main` | 1.2.1 | Base for 1.2.2. |
| `release-1.2.2` | 1.2.2 fix | Merged into `rc/1.3`. Held; historical candidate, never to be published. |
| `release-1.2.3` (PR #13) | 1.2.2 plus SQLite 3.54.1 | Separate 1.2 maintenance candidate. Its dependency change is already in `rc/1.3`. |
| `pivot/services` (PR #8) | Services, JSON v1, `doctor`, hardware v2, Windows fixes | Merged into `rc/1.3`. |
| `sandbox-backend` (PR #9) | Broker backend and review fixes | Merged into `rc/1.3`. |
| `claude/intelos-integration` | An early, unversioned JSON output and the same exit fix | Superseded. Archived as tag `archive/claude-intelos-integration` (`095411a`) and the branch deleted, unmerged. It had no PR. |

Conflict resolutions in the 1.3 merge, beyond keeping both sides' fields:

- **Broker services are refused.** A service with `--isolation broker` is refused at submit, because replica restarts, ports and health checks are not defined for `broker exec`. This keeps those jobs from running in a weaker tier.
- **The client refuses services on an old coordinator.** `submit_with_id` now refuses services when the coordinator lacks the `services` feature. An older coordinator would run each replica once, as a task.
- **The JSON output shows each worker's broker.** In `cmesh status --json`, each worker gains `broker: {contract, policy_digest} | null`. This is a compatible addition within `computemesh.cli/v1`.

## Compatibility matrix (1.7.0)

"1.3" in this table also covers 1.4 to 1.7, unless a row names them.

| Combination | Behaviour |
|---|---|
| 1.7 with 1.3 to 1.6.3 clients, coordinators or workers | Everything the older one has works both ways. Sending to two workers at a time needs only a 1.7 coordinator. |
| 1.6.3 with 1.6.0 to 1.6.2 clients, coordinators or workers | Everything works both ways. On Linux, a program older than 1.6.3 can still end when its connection closes. |
| 1.6.2 with 1.6.0 or 1.6.1 clients, coordinators or workers | Everything works both ways. A stopped task keeps its output if its worker has 1.6.2. |
| 1.6.1 with 1.6.0 clients, coordinators or workers | Everything works both ways. Each fix needs 1.6.1 only on the machine it is for: the coordinator, or the worker for the task directories. |
| 1.6 with 1.3 to 1.5.1 clients, coordinators or workers | Everything the older one has works both ways. The reasons why a job waits need 1.6 on the coordinator and the client. What a task used needs 1.6 on the worker, the coordinator and the client; otherwise it is not shown. |
| 1.5.1 with 1.5.0 or older coordinators or workers | Everything the older one has works both ways. Waiting for space on a full coordinator disk needs 1.5.1 on both; otherwise the attempt fails, as before. |
| 1.5 with 1.3 or 1.4 clients, coordinators or workers | Everything the older one has works both ways. The storage fixes and the placement of retries need only a 1.5 coordinator, and `fetch --flatten` only a 1.5 client. |
| 1.4 with 1.3 clients, coordinators or workers | Everything 1.3 has works both ways. A job's isolation is shown only if the client and the coordinator are both 1.4; a 1.4 client shows `unknown` for a 1.3 coordinator. `--env-allow` needs only a 1.4 worker, and the `--env` name check only a 1.4 client. |
| 1.3 to 1.6 database opened by 1.5 to 1.7, and back | Same schema (4), so both work. |
| 1.3 client, 1.0–1.2 coordinator | Plain jobs work. The client refuses services, broker jobs, GPU jobs (before 1.2) and dependencies (before 1.2), and never sends them. |
| 1.3 coordinator, 1.0–1.2 worker | Plain jobs run. Service replicas and broker jobs are never placed on it, because it advertises neither feature. They wait with a reason. |
| 1.3 worker without `--broker` | Runs native jobs only. Broker jobs are not placed on it. |
| 1.3 worker with a missing or broken `--broker` | Refuses to start. |
| 1.0–1.2 database opened by 1.3 | Migrated to schema 4. Tested with a real database written by the 1.2.1 binary (`tests/upgrade.rs`): jobs, stored output and pending work survive the SQLite 3.50 → 3.54 upgrade. |
| 1.3 database opened by 1.0–1.2 | Refused (its schema version is newer). Back up the state directory before upgrading. |
| `--json` consumers | `computemesh.cli/v1` only grows compatibly. Fields are added; none are removed or renamed. |
| Commands with their own `--isolation` or `--broker-*` option | From 1.3.0-rc.11 they need `--` before them (`cmesh submit -- docker run --isolation …`); without it `cmesh` refuses them (exit 2). Every other command line works as in 1.2. |
| Older clients, 1.3 coordinator | Plain jobs work. Clients up to 1.3.0-rc.10 still drop misplaced isolation options and run the job natively, which the coordinator cannot detect. Upgrade the clients too. |
| Exit codes | `wait` / `submit --wait`: 0 only if every task succeeded. Failed or cancelled work gives 2. Command errors give 1. From 1.2.2. |
| Building from source | Rust 1.89 or newer (1.2.x: 1.88). Pre-built binaries are unaffected. |
| IntelligenceOS | Its default branch still parses the old unversioned `--json` (`job["id"]`) and cannot read `computemesh.cli/v1`. Its `cmesh-json-v1` adapter (IntelligenceOS PR #16, CM13-03) reads `computemesh.cli/v1` only. It was independently accepted against rc.9 (findings IOS-CM-01 to 07, A-1 to A-4 and N-1 fixed). It must land together with ComputeMesh 1.3.0, never before. It also changes `intelos mesh` exit codes to its verdict (0 pass, 1 fail, 3 inconclusive); see its migration notes. |

The wire protocol is negotiated by `features`. See
[protocol.md](protocol.md).

`scripts/test-versions.py` checks this table in CI, on Linux, with the last
release of every 1.x since 1.1: every mix of old and new coordinator, worker
and client, and one state directory that goes from the old version to the new
one and back while jobs run. It does not cover jobs that run under a broker
(only that they are refused or wait), Windows, and 1.0, which has no
binaries. A 1.0.0 built from its tag passed the same tests on macOS on
2026-12-26.

Which Sandbox versions work under `--broker` is in
[platforms.md](platforms.md#which-sandbox-versions-work), tested by
`scripts/test-sandbox-versions.py`. The pinned revision is unchanged
(`1893840`).

## Platform matrix

See [platforms.md](platforms.md) for what each OS supports, what is
refused, and which limits are enforced versus only reserved. In short:

- Native execution: Linux, macOS, Windows.
- Broker isolation: Linux (bubblewrap) and macOS (Seatbelt), with
  mandatory CI against real Sandbox. Windows refuses `--broker`.
- `--cpus`, `--mem` and `--gpus` are reservations, never enforced limits.
  Under the broker only the wall clock is enforced by ComputeMesh's
  request. macOS cannot enforce memory or process counts, and nothing
  claims it does.

## Known limitations (1.7.0)

- **On a link with room for all workers, the last ones start a large new input a few seconds later than in 1.6**, or some 20 s later if the link has a bad moment just then. `--input-workers 0` avoids it. See [TRANSFER_PROTOCOL.md](TRANSFER_PROTOCOL.md#two-workers-at-a-time).
- **A stopped task loses what its program had not written yet**, for example Python without `-u`. See [failure-semantics.md](failure-semantics.md#a-task-exceeds---timeout).
- **What a task used is a lower bound on Linux and macOS**, and is not measured for broker tasks. See [platforms.md](platforms.md#what-a-task-used).
- **A task that waits for space on the coordinator's disk holds its slot**, for as long as it takes. Free some space, or cancel the job.
- **A cancel that could not be saved does not survive a coordinator restart.** `cmesh cancel` reports it; cancel the job again. See [failure-semantics.md](failure-semantics.md).
- **Retries of a job that fails on every free machine can take long** while another machine that could take them stays busy: one goes back every 10 minutes.
- **Services cannot run under broker isolation.** They are refused at submit.
- **Broker tasks running at the same time on one worker can read each other's workspaces** (D-2). See [platforms.md](platforms.md#what-the-broker-sandbox-does-not-do).
- **Misplaced cmesh options other than the isolation ones only get a warning** (O-2); they are still passed to the command. Short options are not checked.
- **The check for secret-looking `--env` names is in the `cmesh` client only**, and warns unless `--refuse-secret-env` is set. See [security-model.md](security-model.md#keys-and-credentials).
- **The broker does not isolate GPUs.** Broker jobs cannot reserve GPUs.
- **Untimed broker jobs are capped at 24 hours** (`UNTIMED_WINDOW_SECS`).
- **The broker refuses some job requests.** The rules: at most 4096 bytes per argument, at most 124 environment variables, names `[A-Za-z0-9_]`, and no NUL. It also refuses secret-like variable names, such as `TOKEN` or `PASSWORD`. ComputeMesh refuses such jobs at submit.
- **No downgrade to 1.2 once a coordinator has opened its database with 1.3.**
- **RUSTSEC-2026-0459.** Fixed in 1.3 and in 1.2.3 (bundled SQLite 3.54.1, MSRV 1.89). The 1.2.2 candidate is affected and held.

## Open decisions

These are for the owner. Nothing here is decided by this branch.

1. **Done: 1.3.0 was authorized and released on 2026-12-22.** It was to be authorized once every requirement held:
   - a clean dependency audit;
   - database compatibility, persistence and recovery tests;
   - cancellation regression tests;
   - mandatory real Sandbox tests;
   - Linux, macOS and Windows CI;
   - independent verification of the binaries and of acceptance.
2. **1.3.0-rc.3 review findings (2026-12-20).** These come from the independent review of rc.2:
   - **CM13-01**, health-check process trees: fixed in rc.3.
   - **CM13-02**, branch reconciliation: `main` is merged in.
   - **CM13-03**, the IntelligenceOS adapter: pushed separately for its own review.
   - **Chronos differential campaign:** planned in Chronos ADR-0053, draft PR `Marioiubas/chronos#1`.
     - Its first findings, D-1 (`restarts` undercounted) and D-2 (replica `attempts` documented wrongly), are fixed in rc.4.
     - The rc.4 review asked Chronos to run its comparison against rc.4 with a model pinned to that exact commit, including the CM13-04 crash-consistency defect. That campaign is under way.
   - **rc.4 independent review: HOLD.** It found CM13-04 (a replica could start before its start record committed; a coordinator crash then hid a restart). Fixed in rc.5, see `docs/design/cm13-04-service-start-durability.md`.
   - **CM13-05**, found by the Chronos rc.5 model (`Marioiubas/chronos#4`): rc.5 counted a restart when a worker was lost before a replica's start was sent to it, outside the `restarts` bound. Fixed in rc.6 (PR #20).
   - **rc.6 independent verification: HOLD** on F-1 (CM13-06): a service replica attempt that failed before its process started was counted as a restart (1 start, `restarts` 6, with no crash). CM13-04 and CM13-05 verified fixed. Fixed in rc.7 (PR #24).
   - **rc.7 independent verification: HOLD** on F-2 (Low, docs): `restarts` counts a restart when it becomes due, so it is one ahead of starts while a replica waits to start again, and stays so if the service is stopped then (3 starts, `restarts` 3). Behaviour unchanged since rc.4; CM13-04/05/06 verified. The owner chose to fix the docs; done in rc.8 with F-3 (PR #26).
   - **rc.8 independent verification: HOLD** on F-4 (Low, docs): two docs said the service total is at most one ahead, but the allowance is per replica (2 replicas stopped in backoff: 6 starts, `restarts` 6). Code verified byte-identical to rc.7. Fixed in rc.9 with the F-5 CHANGELOG nit (PR #27).
   - **rc.9 independent verification: ACCEPT** (macOS arm64). Every `restarts` description is accurate; the package is identical to CI and rebuilds byte-identical. Linux: both targets rebuilt byte-identical and passed the scenario checks in Docker (evidence branch, `1.3.0-rc.9/linux/`).
   - **Supervisory ruling (2026-12-21): conditional release approval of rc.9** (`e4a7c96`), and IntelligenceOS #16 accepted at source-review level. Conditions before the owner authorizes merge, tag and publish:
     1. targeted Windows health-check process-tree verification;
     2. independent broker acceptance evidence;
     3. a final 1.3.0 revision, with fresh CI, reproducible builds and verified artifact manifests;
     4. IntelligenceOS #16 coordinated with the 1.3 release;
     5. the adapter's exit-code changes and JSON migration documented.
   - **Results on rc.9 (2026-12-21):** Windows health-check process trees PASS on the real `cmesh.exe` (GitHub `windows-latest`, 3 rounds); IntelligenceOS #16 migration notes and release coordination done (`1f9a6f4`); **broker acceptance HOLD** on F-1 (Medium): broker grants without `--broker-policy` were dropped and the job ran natively. The owner chose to fix it in rc.10, with O-1 and the broker documentation (F-2 to F-5).
   - **Results on rc.10 (2026-12-22):** Windows PASS, no findings (O-1 fixed; 3 rounds), and evidence that the intermittent `health_check_processes_do_not_outlive_their_check` failure is the test's timing, not cleanup (0 survivors in 352 checks). **Broker re-acceptance HOLD**: F-1 fixed, but F-6 (Medium): isolation options after the command were dropped and the job ran natively, as in rc.9; and D-1 (Medium, docs): denying a worker's whole state directory breaks its broker tasks. The owner chose to fix both in rc.11 (PR #33).
   - **Results on rc.11 (2026-12-22): broker re-acceptance ACCEPT** (macOS arm64, pinned Sandbox). F-6 and D-1 are fixed, and the only behaviour change since rc.10 is the client's option check. Three Low findings, none blocking: D-2 (docs: running tasks' workspaces stay readable), O-2 (other misplaced options are not reported) and O-3 (no output shows a job's isolation; an imprecise sentence in `integration-spec.md`). The documentation is corrected in 1.3.0; O-2 and the missing output are left for a later release.
   - New Sandbox authority, obligation and restrictive-composition contracts are a separately reviewed milestone. The pinned Sandbox integration stays as it is.
3. **Alpha 001: postponed entirely by the owner.** Its pins, acceptance
   contracts, isolation-case requirements and verdicts stay untouched until
   the owner explicitly authorizes changes. Since 2026-12-31 new features do
   not wait for it: the owner lifted the Phase 1 gate. Entries below that
   mention the gate describe the time before.
4. **Done: IntelligenceOS `cmesh-json-v1`** was to land together with
   ComputeMesh 1.3, not before. It was merged on 2026-12-22, after the release.
   - It is pushed for separate independent review (CM13-03).
   - It refuses JSON from before 1.3, so landing it early would break
     `intelos eval --mesh` on 1.2.x.
5. **Outstanding verification:** independent Linux and Windows source
   rebuilds, for 1.2.3 and for each 1.3 candidate.

6. **Done: 1.4.0 release authorization.** The owner chose this number and
   authorized the release on 2026-12-22: the changes add options, so they
   are not a patch release. The
   work planned for 1.4 moved to 1.5 and stays behind the Phase 1 gate.

7. **Done: 1.4.1 release authorization.** The owner authorized the release
   on 2026-12-23. A patch release: one bug fix, no new options.

8. **Done: 1.5.0 release authorization.** The owner chose this number and
   authorized the release on 2026-12-25: the changes add an option, so they
   are not a patch release. The work planned for 1.5 moved to 1.6 and stays
   behind the Phase 1 gate. One change concerns where a failed task runs
   again. It is released as a bug fix; scheduling policy as such stays gated.

9. **Done: 1.5.1 release authorization.** The owner authorized the release
   on 2026-12-25. A patch release: one main bug fix, no new options.

10. **Done: 1.6.0 release authorization.** The owner authorized the release
    on 2026-12-26. The changes add output, so they are not a patch release. The
    work planned for 1.6 keeps its order under [Later](#later) but has no
    release number any more, and stays behind the Phase 1 gate.

11. **Done: 1.6.1 release authorization.** The owner authorized the release
    on 2026-12-27. A patch release: four bug fixes, no new options.

12. **Done: 1.6.2 release authorization.** The owner authorized the release
    on 2026-12-28. A patch release: one bug fix, no new options.

13. **Done: 1.6.3 release authorization.** The owner authorized the release
    on 2026-12-31. A patch release: one bug fix, no new options.

14. **Done: features without Alpha 001.** The owner decided on 2026-12-31 that
    Alpha 001 no longer blocks new features, and that sending inputs to two
    workers at a time is built first. Merging and releasing it still need the
    owner's authorization, as always.

15. **Done: 1.7.0 release authorization.** The owner authorized the release
    on 2027-01-01. It adds an option and changes how large new input files are
    sent, so it is not a patch release.

PRs #8 and #9 are closed as superseded by #11, with their branches kept.

## Later

These are **research**. They no longer wait for Alpha 001; each one starts when
the owner decides so.

- **First:** Linux broker backend validation; broker-isolated services.
- **Then:** Scheduling policy, quotas, multi-coordinator.
- **Open:** [Direct worker-to-worker transfer](design/worker-to-worker-transfer.md),
  with questions for the owner.
- **2.0:** Speculative. Not started, by instruction.

A separate `NOETFORM_FABRIC_ARCHITECTURE.md` is not written yet. Its scope
depends on decisions 2 and 4.
