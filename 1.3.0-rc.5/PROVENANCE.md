# ComputeMesh 1.3.0-rc.5 release candidate: provenance

Gathered by the implementing agent on 2026-12-20. This is not a review, an acceptance verdict or a release authorization.

**rc.5 is a new revision.** No earlier candidate's review or acceptance carries over to it. The owner authorized rc.5 after the independent review of rc.4 (verdict HOLD, CM13-04).

## Revision

- **Commit:** `7dfe920a9c07eb8a6747f9e0a356aeb78317a27b`
- **Frozen ref:** branch `candidate/1.3.0-rc.5`.
- **Contents since rc.4 (`0ed3df1`):**
  - **CM13-04** (`7e1d1b7`, PR #18): a service replica starts only after its start record has committed. See `docs/design/cm13-04-service-start-durability.md`.
    - A replica cancelled, lost or dispatched again while its record commits is not started.
    - A failed commit starts nothing and is retried after 1 s.
    - Batch dispatch is unchanged.
    - New tests: a scheduler unit test, 5 mesh tests with SQLite's write lock held, and `tests/crash_consistency.rs` (the real binary SIGKILLed before the commit, after it, and again). All except the batch test fail on rc.4's code.
    - Reproduction script: `scripts/repro-cm13-04.sh`.
  - **`restarts` semantics, by owner decision** (`7dfe920`). `restarts` counts committed starts after the first. Per replica it is at least starts − 1, and at most one more per coordinator crash or lost worker between a start committing and the worker spawning the process. rc.4's docs implied exact equality.
  - Version and roadmap (`e7f6d2e`).

## CI on this commit

- **CI** (all 8 jobs passed): https://github.com/Marioiubas/computemesh/actions/runs/50629152032
  - **Broker jobs:** the real Sandbox, built at the pinned `1893840fd026b0ca6aa4eeb0f8e6831f9f090c85`, in required mode:
    - `linux-native` on ubuntu-24.04, 2 of 2 tests, `PASS`;
    - `macos-seatbelt` on macos-15, 2 of 2 tests, `PASS`.
  - **CM13-04 tests on CI:** `service_replica_starts_only_after_its_start_record_commits` and `service_restarts_stay_consistent_across_coordinator_crashes` passed on ubuntu-latest and macos-latest. Windows does not run them, because both test files are Unix-only.
  - **CM13-01 on CI:** `health_check_processes_do_not_outlive_their_check` passed on Linux, macOS and Windows.
  - **Tested revision:** PR CI tests GitHub's temporary merge commit for the PR (`e1a9980`).
- **Reproducible build** (all 5 targets byte-identical across two checkouts): https://github.com/Marioiubas/computemesh/actions/runs/50629151995
- **Candidate artifact:** `release-candidate-7dfe920a9c07eb8a6747f9e0a356aeb78317a27b`, artifact id 17368185802, 21986907 bytes. It expires on **2027-03-20**.

## Checks run outside CI (implementing agent, macOS 26.5.2 arm64, Rust 1.96.0)

| Check | Result |
|---|---|
| `SHA256SUMS` against the downloaded archives | 5 of 5 OK |
| Every binary against its build record (hash, commit) | 5 of 5 OK |
| aarch64-apple-darwin rebuilt from a fresh clone | Binary and archive byte-identical |
| x86_64-apple-darwin rebuilt (cross-compiled) | Binary and archive byte-identical |
| CM13-04, reviewer scenario (`scripts/repro-cm13-04.sh`) on CI's macOS arm64 binary | CONSISTENT, 3 of 3 runs: 1 start, `restarts` 0, no start while the write was blocked |
| The same scenario on the rc.4 binary, for comparison | REPRODUCED, 3 of 3: 2 starts, `restarts` 0 |
| CM13-01 and D-1 (`1.3.0-rc.4/check-rc4-services.sh`) | PASS: health-check trees gone in all 3 cases; `restarts` 1 after a lost worker, 2 after a coordinator restart |
| Cancellation (`repro-cancel-exit.sh`) | PASS |
| 1.2.3 release database opened by rc.5 (`check-db-rollback.sh`) | PASS (schema 3 → 4) |
| rc.5 database opened by 1.2.3 | Refused: "schema version 4 is newer than this build supports (3)" |

**Not yet rebuilt outside CI:** the Linux and Windows targets.

## Chronos (separate sessions; reported, not verified here)

- The Chronos rc.4 model, pinned to `0ed3df1`, predicted CM13-04.
- Real rc.4 runs (harness PR #19, 26 runs, macOS arm64) reproduced it 3 of 3. Everything else agreed with the model. Chronos draft PR `Marioiubas/chronos#2`, ADR-0054 §6a.
- No Chronos model is pinned to rc.5 yet. One would check the bound above.

## Still required before release

- Independent CM13-04 regression verification of this revision.
- An exact-candidate Chronos run against rc.5.
- IntelligenceOS adapter remediation (IOS-CM-01 to 06), by its maintainer.
- Independent Linux and Windows source rebuilds.
- Independent broker acceptance execution.
- Investigation of the macOS workspace `EINVAL` failure seen once on rc.3.
- Owner release authorization.
