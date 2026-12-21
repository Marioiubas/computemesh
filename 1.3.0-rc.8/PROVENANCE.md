# ComputeMesh 1.3.0-rc.8 release candidate: provenance

Gathered by the implementing agent on 2026-12-21. This is not a review, an acceptance verdict or a release authorization.

**rc.8 is a new revision.** No earlier candidate's review or acceptance carries over to it. The independent verification of rc.7 gave HOLD on F-2, a Low, documentation-level finding. The owner chose to fix the docs.

## Revision

- **Commit:** `6e7f32df57b7ab668a0ea9398842d1d6dd3e4a80`
- **Frozen ref:** branch `candidate/1.3.0-rc.8`.
- **Contents since rc.7 (`aceac04`), PR #26 (`7a0d158` docs, `6e7f32d` version):** documentation and doc comments only.
  - **F-2:** `restarts` counts a restart when it becomes due (an exit, a lost worker, a coordinator restart that finds the replica running), not when the replica starts again.
    - So while a replica waits for its next start, `restarts` is one more than its starts minus one. If the service is stopped in that gap, that stays.
    - The documented bound is now `starts − 1 ≤ restarts ≤ starts + k`. *k* counts coordinator crashes between the commit and the process starting, and workers lost after the Assign was sent but before the process started.
    - This is in `failure-semantics.md`, `services.md` and `json-output.md`, with the doc comments on `JobView.restarts` and in `cli_json.rs`.
    - Behaviour is unchanged since rc.4.
  - **F-3:**
    - The docs now list the not-started result messages that don't begin with `failed to start:`.
    - The summary definitions say that attempts which never started are excluded.
    - The integration spec's worker-loss discrepancy is marked resolved.
  - **Version and roadmap:** 1.3.0-rc.8, with CHANGELOG, roadmap and the CM13-04 design note updated.
  - There are no code changes beyond doc comments and the version string.

## CI on this commit

- **CI** (passed): https://github.com/Marioiubas/computemesh/actions/runs/50727266528
- **Reproducible build** (passed): https://github.com/Marioiubas/computemesh/actions/runs/50727266540
- **Candidate artifact:** `release-candidate-6e7f32df57b7ab668a0ea9398842d1d6dd3e4a80`, artifact id 17406553724, 21992854 bytes. It expires on **2027-03-21**.

## Checks run outside CI (implementing agent, macOS arm64, Rust 1.96.0)

| Check | Result |
|---|---|
| `SHA256SUMS` against the downloaded archives | 5 of 5 OK |
| Every binary against its build record (hash, commit) | 5 of 5 OK; `cmesh 1.3.0-rc.8` |
| aarch64-apple-darwin rebuilt from a fresh clone | Binary and archive byte-identical |
| x86_64-apple-darwin rebuilt (cross-compiled) | Binary and archive byte-identical |
| CM13-04 scenario (`scripts/repro-cm13-04.sh`) | CONSISTENT, 3 of 3 runs |
| CM13-06: the verifiers' `case-e6-failed-start-counted.sh` | 3 of 3 runs: 0 starts and `restarts` 0 while failing, then 1 start and `restarts` 0 |
| F-2: the rc.7 verifier's `case-e10-stop-during-backoff.sh` | 3 of 3 runs: 3 starts, `restarts` 3. This is the same as rc.7 and within the new documented bound (≤ starts + k, k = 0). The script still applies the old bound, so it prints VIOLATION. |
| F-2: the rc.7 verifier's `case-e11-worker-lost-no-replacement.sh` | 3 of 3 runs: 1 start, `restarts` 1. Same as rc.7 and within the new bound. The script still prints VIOLATION (old bound). |
| CM13-01 and D-1 (`1.3.0-rc.4/check-rc4-services.sh`) | PASS |
| Cancellation (`repro-cancel-exit.sh`) | PASS |
| 1.2.3 release database opened by rc.8 (`check-db-rollback.sh 1.2.3 rc.8`) | PASS |
| rc.8 database opened by 1.2.3 | Refused: "schema version 4 is newer than this build supports (3)" |

**Not rebuilt outside CI:** the Linux and Windows targets. `rebuild-and-compare.sh` for rc.8 is kept with the local candidate copy (`~/intelligenceos/candidates/1.3.0-rc.8-6e7f32d/`).

## Earlier evidence (reported by separate sessions; not verified here)

- **Independent verification of rc.7** (`~/intelligenceos/reviews/1.3.0-rc.7/VERIFICATION.md`):
  - HOLD on F-2 (addressed here), with the F-3 nit.
  - CM13-04, CM13-05 and CM13-06 were verified.
  - Mixed rc.6/rc.7 versions behave as documented.
- **The real rc.7 campaign** (42 macOS runs, harness PR #25) and the Chronos rc.7 comparison (chronos#4, ADR-0057) agreed. rc.8's binaries differ from rc.7's only in the version string, and that was not re-run.

## Still required before release

- Independent verification of this revision (the documentation change, and a check that the code matches rc.7).
- IntelligenceOS adapter remediation (IOS-CM-01 to 06), by its maintainer.
- Linux runs, and independent Linux and Windows source rebuilds.
- Independent broker acceptance execution.
- Owner release authorization.
