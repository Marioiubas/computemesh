# ComputeMesh 1.3.0-rc.9 release candidate: provenance

Gathered by the implementing agent on 2026-12-21. This is not a review, an acceptance verdict or a release authorization.

**rc.9 is a new revision.** No earlier candidate's review or acceptance carries over to it. The independent verification of rc.8 gave HOLD on F-4, a Low, documentation-only finding. The owner's standing choice is to fix the docs.

## Revision

- **Commit:** `e4a7c96a4b9391d2a5e4ded294b9ef702e910cd9`
- **Frozen ref:** branch `candidate/1.3.0-rc.9`.
- **Contents since rc.8 (`6e7f32d`), in PR #27:** documentation only. `20b8ae6` has the docs and `e4a7c96` the version bump. `src/` is unchanged.
  - **F-4:** `services.md` (the RESTARTS column) and `json-output.md` (`restarts`) now say a service's total is the sum over its replicas, at most one ahead per replica waiting to start again. `failure-semantics.md` adds that the per-replica allowances add up.
  - **F-5:** the older CHANGELOG line ("every committed start after the first") is reworded, and the rc.8 CHANGELOG entry is now per replica.
  - The version, `Cargo.lock` and the roadmap are updated.

## CI on this commit

- **CI** (passed): https://github.com/Marioiubas/computemesh/actions/runs/50760381934
- **Reproducible build** (passed): https://github.com/Marioiubas/computemesh/actions/runs/50760381935
- **Candidate artifact:** `release-candidate-e4a7c96a4b9391d2a5e4ded294b9ef702e910cd9`, artifact id 17420788490, 21992033 bytes. It expires on **2027-03-21**.

## Checks run outside CI (implementing agent, macOS arm64, Rust 1.96.0)

| Check | Result |
|---|---|
| `SHA256SUMS` against the downloaded archives | 5 of 5 OK |
| Every binary against its build record (hash, commit) | 5 of 5 OK; `cmesh 1.3.0-rc.9` |
| aarch64-apple-darwin rebuilt from a fresh clone | Binary and archive byte-identical |
| x86_64-apple-darwin rebuilt (cross-compiled) | Binary and archive byte-identical |
| CM13-04 scenario (`scripts/repro-cm13-04.sh`) | CONSISTENT, 3 of 3 runs |
| CM13-06, `case-e6-failed-start-counted.sh` | 3 of 3: 0 starts and `restarts` 0 while failing, then 1 start and `restarts` 0 |
| F-2, `case-e10` and `case-e11` (the rc.8 verifier's scripts) | 3 of 3 each: 3 starts with `restarts` 3, and 1 start with `restarts` 1. The scripts' rc.8-bound verdict is WITHIN. |
| F-4, `case-e12-two-replicas-stop-during-backoff.sh` | 3 of 3: 6 starts, `restarts` 6, 2 ahead with 2 replicas. That is one per replica, as the docs now say. |
| CM13-01 and D-1 (`1.3.0-rc.4/check-rc4-services.sh`) | PASS |
| Cancellation (`repro-cancel-exit.sh`) | PASS |
| 1.2.3 release database opened by rc.9 (`check-db-rollback.sh 1.2.3 rc.9`) | PASS |
| rc.9 database opened by 1.2.3 | Refused: "schema version 4 is newer than this build supports (3)" |

**Not rebuilt outside CI:** the Linux and Windows targets. `rebuild-and-compare.sh` for rc.9 is kept with the local candidate copy (`~/intelligenceos/candidates/1.3.0-rc.9-e4a7c96/`).

## Earlier evidence (reported by separate sessions; not verified here)

**Independent verification of rc.8** (`~/intelligenceos/reviews/1.3.0-rc.8/VERIFICATION.md`):
- HOLD on F-4, addressed here, plus the F-5 nit.
- rc.8's code was proven byte-identical to rc.7's: the binaries differ only by the version string and line numbers.
- The per-replica bound in `failure-semantics.md` was verified accurate.

rc.7's verification, the 42-run macOS campaign (#25) and the Chronos comparison (chronos#4) apply to the same code.

## Still required before release

- Independent verification of this revision (the wording change).
- IntelligenceOS adapter remediation (IOS-CM-01 to 06), by its maintainer.
- Linux runs, and independent Linux and Windows source rebuilds.
- Independent broker acceptance execution.
- Owner release authorization.
