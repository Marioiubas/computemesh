# ComputeMesh 1.3.0-rc.7 release candidate: provenance

Gathered by the implementing agent on 2026-12-20. This is not a review, an acceptance verdict or a release authorization.

**rc.7 is a new revision.** No earlier candidate's review or acceptance carries over to it. The owner authorized rc.7 after the independent verification of rc.6 (verdict HOLD on F-1, CM13-06), and chose a code fix over documenting the overcount.

## Revision

- **Commit:** `aceac04239ef3ecf24b111331f604a01ceb236d6`
- **Frozen ref:** branch `candidate/1.3.0-rc.7`.
- **Contents since rc.6 (`f5f01e2`):**
  - **CM13-06** (`c779396`, PR #24): a service replica attempt whose process never started is retried with backoff but is not a restart. Examples: no free port, a workspace or inputs that cannot be prepared, a failed spawn, a broker `refused` result.
    - **Worker:** reports the new optional `TaskResult.started`: `false` only when nothing ran, `true` once the process exists.
    - **Coordinator:** skips `attempts` for a service result with `started: false`.
    - **Compatibility:** a missing field (older workers) counts as before, and older coordinators ignore it. The protocol version is unchanged.
    - **Unchanged:** batch tasks. A broker `error` result still counts.
    - **Tests:** the mesh test `service_attempts_that_never_start_are_not_restarts` (fails on rc.6's code); scheduler, worker, broker and wire-compatibility unit tests.
    - **Docs:** `failure-semantics.md`, `protocol.md`, `json-output.md`, CHANGELOG.
  - Version and roadmap (`aceac04`).

## CI on this commit

- **CI** (all 8 jobs passed): https://github.com/Marioiubas/computemesh/actions/runs/50662587493
  - The broker jobs use the real Sandbox, built at the pinned `1893840fd026b0ca6aa4eeb0f8e6831f9f090c85`, on ubuntu-24.04 and macos-15.
- **Reproducible build** (all 5 targets byte-identical across two checkouts): https://github.com/Marioiubas/computemesh/actions/runs/50662587594
- **Candidate artifact:** `release-candidate-aceac04239ef3ecf24b111331f604a01ceb236d6`, artifact id 17381046263, 21994658 bytes. It expires on **2027-03-20**.
- **PR #24 at `c779396`:** CI and the reproducible build passed.

## Checks run outside CI (implementing agent, macOS arm64, Rust 1.96.0)

| Check | Result |
|---|---|
| `SHA256SUMS` against the downloaded archives | 5 of 5 OK |
| Every binary against its build record (hash, commit) | 5 of 5 OK |
| aarch64-apple-darwin rebuilt from a fresh clone | Binary and archive byte-identical |
| x86_64-apple-darwin rebuilt (cross-compiled) | Binary and archive byte-identical |
| CM13-04 scenario (`scripts/repro-cm13-04.sh`) on CI's macOS arm64 binary | CONSISTENT, 3 of 3 runs |
| F-1 / CM13-06: the rc.6 verifier's own `case-e6-failed-start-counted.sh` (unwritable workspace, service with `--input`) on CI's macOS arm64 binary | WITHIN CONTRACT, 3 of 3: 1 start, `restarts` 0. rc.6 gave `restarts` 6 |
| CM13-01 and D-1 (`1.3.0-rc.4/check-rc4-services.sh`) | PASS |
| Cancellation (`repro-cancel-exit.sh`) | PASS |
| 1.2.3 release database opened by rc.7 (`check-db-rollback.sh`) | PASS |
| rc.7 database opened by 1.2.3 | Refused: "schema version 4 is newer than this build supports (3)" |

**Not yet rebuilt outside CI:** the Linux and Windows targets. `rebuild-and-compare.sh` for rc.7 is kept with the local candidate copy (`~/intelligenceos/candidates/1.3.0-rc.7-aceac04/`).

## Earlier evidence (reported by separate sessions; not verified here)

- **Independent verification of rc.6** (`~/intelligenceos/reviews/1.3.0-rc.6/VERIFICATION.md`):
  - HOLD on F-1, fixed here.
  - CM13-04 and CM13-05 were verified fixed, and the crash, loss and commit cases passed 3 of 3.
- **Real rc.6 runs** (harness PR #22) and the Chronos rc.6 comparison (chronos#4, ADR-0056) agreed, apart from the known harness timing discrepancies. No Chronos model is pinned to rc.7 yet. A replica attempt that never starts is not one of the modelled scenarios.

## Still required before release

- Independent verification of this revision (CM13-04, CM13-05, CM13-06).
- Real differential campaign on this candidate, and a Chronos comparison against it.
- IntelligenceOS adapter remediation (IOS-CM-01 to 06), by its maintainer.
- Independent Linux and Windows source rebuilds.
- Independent broker acceptance execution.
- Owner release authorization.
