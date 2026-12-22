# ComputeMesh 1.3.0 final revision: provenance

Gathered by the implementing agent on 2026-12-22. This is not a review, an acceptance verdict or a release authorization. The release steps and the state of each condition are in [RELEASE.md](RELEASE.md).

## Revision

- **Commit:** `95f7339c7f9099fa372057793c5578b85b93ba39`
- **Frozen ref:** branch `candidate/1.3.0`. Tagged `v1.3.0` later the same day.
- **Contents since rc.11 (`6b25d7c`), in PR #34:** the version number and documentation only. `git diff 6b25d7c 95f7339 -- src tests scripts .github` is empty.
  - Docs: the reads a broker task can still make with the documented deny list (D-2), the exact rule for refused isolation options (O-3), the changelog heading and the roadmap.

## CI on this commit

- **On PR #34** (14 of 14 checks passed): CI https://github.com/Marioiubas/computemesh/actions/runs/51050857109, reproducible build https://github.com/Marioiubas/computemesh/actions/runs/51050857176
- **On PR #11**, the same commit again (both passed): CI https://github.com/Marioiubas/computemesh/actions/runs/51052992333, reproducible build https://github.com/Marioiubas/computemesh/actions/runs/51052992599
- **Candidate artifact:** `release-candidate-95f7339c7f9099fa372057793c5578b85b93ba39`, artifact id 17544141528, 22025677 bytes, from the #34 build. It expires on **2027-03-22**.

## Rebuilds outside CI

| Target | Where | Archive and binary |
|---|---|---|
| aarch64-apple-darwin | macOS arm64, fresh clone | Byte-identical to CI |
| x86_64-apple-darwin | macOS arm64, cross-compiled | Byte-identical to CI |
| aarch64-unknown-linux-gnu | Docker, `ubuntu:22.04`, gcc `11.4.0-1ubuntu1~22.04.4` | Byte-identical to CI |
| x86_64-unknown-linux-gnu | The same, under emulation | Byte-identical to CI |
| x86_64-pc-windows-msvc | Not rebuilt outside CI | CI built it twice, byte-identical |

`SHA256SUMS` matches the 5 downloaded archives, and every binary matches its build record.

## Scenario runs on CI's binaries

| Check | macOS arm64 | Linux arm64 | Linux x86_64 (emulated) |
|---|---|---|---|
| Isolation options after the command (`check-f6.sh`) | PASS | PASS | PASS |
| rc.10 fixes and mixed rc.9 versions (`check-rc10.sh`) | PASS | PASS (see below) | PASS |
| CM13-04 | CONSISTENT, 3 of 3 | CONSISTENT, 3 of 3 | CONSISTENT, 1 of 1 |
| e6, e10, e11, e12 | 3 of 3 each, within the documented bound | the same | 1 of 1 each |
| a to d, e1 to e5, e9 | within contract | within contract | within contract |
| Services, cancellation, 1.2.3 database | PASS | PASS | PASS |
| rc.11 database, rc.11 worker, rc.11 coordinator | PASS | not run | not run |
| 1.3.0 database opened by 1.2.3 | not repeated | refused | refused |

On macOS, all 33 checks gave the same result lines as on rc.11. The e10 and e11 scripts still print the pre-rc.8 verdict (VIOLATION); their `VERDICT8` line applies the documented bound and says WITHIN.

**One failed run, explained.** In the first Linux arm64 pass, `check-rc10.sh` failed at one mixed-version step because its rc.9 coordinator did not start (`linux/summary-arm64-first-run.txt`). The script uses the fixed port 47612, which on Linux is inside the range for outgoing connections (32768 to 60999).
- With an outgoing connection held on that port, the script fails the same way: "Address already in use".
- Run alone it passed 5 of 5. The whole set was then repeated under the same load with the outgoing range moved to 50000 to 60999, and everything passed.
- The first run's coordinator log was not kept, so its own error line was not seen.

## IntelligenceOS adapter

IntelligenceOS #16 at `1f9a6f4`, run on macOS arm64 against CI's 1.3.0 binary with a private coordinator and worker: `evaluation_on_a_real_computemesh` passed. Its full test suite passed too (73, 19 and 17 tests).

## Not covered

- Windows outside CI: the last run of the Windows verification was on rc.10 (PASS). The test passed in this commit's CI.
- An independent review of this exact revision. The broker re-acceptance was on rc.11, whose code is the same; the documentation changes since then have not been independently reviewed.
