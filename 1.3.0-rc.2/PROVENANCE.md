# ComputeMesh 1.3.0-rc.2 release candidate: provenance

Gathered by the implementing agent on 2026-12-20. This is not a review, an acceptance verdict or a release authorization.

**rc.2 is a new revision.** The independent review of rc.1 (`0979592`) does not carry over to it.

## Revision

- **Commit:** `36f688da2507bb41e2ee2f7dc1fce6e390237f91`
- **Frozen ref:** branch `candidate/1.3.0-rc.2`.
- **Contents:** rc.1, plus the 1.2.3 release (tag `v1.2.3` at `62fbc19`) merged in, plus `scripts/check-db-rollback.sh`, plus version and doc updates. No other source or test changes.

## CI on this commit

- **CI** (all 8 jobs passed): https://github.com/Marioiubas/computemesh/actions/runs/50595105480
  - **Broker jobs:** the real Sandbox, built at the pinned `1893840fd026b0ca6aa4eeb0f8e6831f9f090c85`, in required mode:
    - `linux-native` on ubuntu-24.04, 2 of 2 tests, `PASS`;
    - `macos-seatbelt` on macos-15, 2 of 2 tests, `PASS`.
  - **Tested revision:** PR CI tests GitHub's temporary merge commit for the PR (`84fd4cc`).
- **Reproducible build** (all 5 targets byte-identical across two checkouts): https://github.com/Marioiubas/computemesh/actions/runs/50595105483
- **Candidate artifact:** `release-candidate-36f688da2507bb41e2ee2f7dc1fce6e390237f91`, artifact id 17353258703, 21900909 bytes. It expires on **2027-03-20**.

## Checks run outside CI (implementing agent, macOS 26.5.2 arm64, Rust 1.96.0)

| Check | Result |
|---|---|
| `SHA256SUMS` against the downloaded archives | 5 of 5 OK |
| Every binary against its build record (hash, commit) | 5 of 5 OK |
| aarch64-apple-darwin rebuilt from a fresh clone | Binary and archive byte-identical |
| x86_64-apple-darwin rebuilt (cross-compiled) | Binary and archive byte-identical |
| Cancellation on CI's macOS arm64 binary (`repro-cancel-exit.sh`) | PASS: `wait` exits 2, no processes left |
| Cancellation on 1.2.1 (historical defect) | FAIL, as expected |
| 1.2.3 release database opened by rc.2 (`check-db-rollback.sh`) | PASS |
| rc.2 database opened by 1.2.3 | Refused: "schema version 4 is newer than this build supports (3)" |

**Not yet rebuilt outside CI:** the Linux and Windows targets.

## Still required before release

- Independent binary and acceptance verification of this revision.
- The remaining integration review.
- Independent Linux and Windows source rebuilds.
- Owner release authorization.
