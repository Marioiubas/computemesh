# ComputeMesh 1.3.0-rc.6 release candidate: provenance

Gathered by the implementing agent on 2026-12-20. This is not a review, an acceptance verdict or a release authorization.

**rc.6 is a new revision.** No earlier candidate's review or acceptance carries over to it. The owner authorized rc.6 after the Chronos rc.5 model predicted CM13-05 and real rc.5 runs reproduced it, and approved including the test-only fix in PR #23.

## Revision

- **Commit:** `f5f01e22b87cca1e3b07bdcba2b449b331be98ba`
- **Frozen ref:** branch `candidate/1.3.0-rc.6`.
- **Contents since rc.5 (`7dfe920`):**
  - **CM13-05** (`4642802`, PR #20): a worker lost before a service replica's `Assign` was sent to it no longer counts a restart. A replica's reservation is marked `unsent` until its `Assign` goes out (`Scheduler::mark_sent`), and `remove_worker` counts a loss only for a sent one. rc.5 counted it, so `restarts` could exceed the documented bound when a worker was lost while a start record was committing.
    - The mesh test `service_worker_lost_while_its_start_record_commits` now expects `restarts` 0 (rc.5's version expected 1). The scheduler unit test covers both the unsent and the sent case.
    - Docs: `failure-semantics.md`, the CM13-04 design note, the CHANGELOG and `Task::losses`.
  - Version and roadmap (`fb74e2c`).
  - **Test only** (`42901c7`): the commit-failure mesh test holds storage for 13 s. A start commit fails only after two 5 s busy timeouts, so the old 8 s never reached the failure path. Found by the rc.5 harness (#21).
  - **Test only** (`f5f01e2`, PR #23): `workspaces_are_private_and_broker_files_never_outlive_them` now shares one `tree` lock across its two workspaces, as a worker does. With a lock each, the first workspace's cleanup of empty parent directories raced the second one creating them. This was the macOS `EINVAL` failure seen on rc.3 and rc.6 CI. Production shares one lock per worker, so its code is unchanged.

## CI on this commit

- **CI** (all 8 jobs passed): https://github.com/Marioiubas/computemesh/actions/runs/50650036682
  - The broker jobs use the real Sandbox, built at the pinned `1893840fd026b0ca6aa4eeb0f8e6831f9f090c85`, on ubuntu-24.04 and macos-15.
  - `test (macos-latest)` passed, including the fixed workspace test.
- **Reproducible build** (all 5 targets byte-identical across two checkouts): https://github.com/Marioiubas/computemesh/actions/runs/50650036708
- **Candidate artifact:** `release-candidate-f5f01e22b87cca1e3b07bdcba2b449b331be98ba`, artifact id 17376575157, 21992714 bytes. It expires on **2027-03-20**.
- **Earlier rc.6 commit `42901c7`:** CI's first attempt failed only `test (macos-latest)`, on the workspace `EINVAL` flake. The rerun passed. That flake is what `f5f01e2` fixes.

## Checks run outside CI (implementing agent, macOS arm64, Rust 1.96.0)

| Check | Result |
|---|---|
| `SHA256SUMS` against the downloaded archives | 5 of 5 OK |
| Every binary against its build record (hash, commit) | 5 of 5 OK |
| aarch64-apple-darwin rebuilt from a fresh clone | Binary and archive byte-identical |
| x86_64-apple-darwin rebuilt (cross-compiled) | Binary and archive byte-identical |
| CM13-04 scenario (`scripts/repro-cm13-04.sh`) on CI's macOS arm64 binary | CONSISTENT, 3 of 3 runs |
| CM13-01 and D-1 (`1.3.0-rc.4/check-rc4-services.sh`) | PASS |
| Cancellation (`repro-cancel-exit.sh`) | PASS |
| 1.2.3 release database opened by rc.6 (`check-db-rollback.sh`) | PASS |
| rc.6 database opened by 1.2.3 | Refused: "schema version 4 is newer than this build supports (3)" |

**Not yet rebuilt outside CI:** the Linux and Windows targets. `rebuild-and-compare.sh` for rc.6 is kept with the local candidate copy (`~/intelligenceos/candidates/1.3.0-rc.6-f5f01e2/`).

## Chronos and the differential harness (separate sessions; reported, not verified here)

- **Chronos rc.5 model** (`Marioiubas/chronos#4`, ADR-0055) predicted CM13-05, and real rc.5 runs (harness PR #21, 44 macOS runs) reproduced it 3 of 3.
- **Chronos rc.6 pin** (ADR-0056, commit `a346710` on chronos#4) was made against `42901c7`, which differs from the frozen commit only in tests. Its predictions differ from rc.5 only for a worker killed while the start record commits: rc.6 gives `restarts` 0 and the bound holds.
- **rc.6 harness** (PR #22): smoke runs against a local build of `42901c7` show that scenario fixed 3 of 3. No real campaign on this candidate yet.

## Still required before release

- Real differential campaign on this candidate, and a Chronos comparison against it.
- Independent CM13-04 and CM13-05 regression verification of this revision.
- IntelligenceOS adapter remediation (IOS-CM-01 to 06), by its maintainer.
- Independent Linux and Windows source rebuilds.
- Independent broker acceptance execution.
- Owner release authorization.
