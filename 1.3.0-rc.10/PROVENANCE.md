# ComputeMesh 1.3.0-rc.10 release candidate: provenance

Gathered by the implementing agent on 2026-12-22. This is not a review, an acceptance verdict or a release authorization.

**rc.10 is a new revision.** No earlier candidate's review or acceptance carries over to it. The independent broker acceptance of rc.9 gave HOLD on F-1 (Medium), and the owner chose to fix it in rc.10.

## Revision

- **Commit:** `018cb4058e3af4fc0484c27a0a477e787154441c`
- **Frozen ref:** branch `candidate/1.3.0-rc.10`.
- **Contents since rc.9 (`e4a7c96`), in PR #31:**
  - `1892785`, code:
    - **F-1:** `cmesh submit` refuses `--broker-network`, `--broker-credential` and `--broker-mcp` without `--broker-policy`. rc.9 dropped them and ran the job natively.
    - **O-1:** `cmesh service list` counts ready replicas, not endpoints, through a new compatible `JobView.ready` field.
    - A blocked broker job's reason names `cmesh status`; `cmesh workers` doesn't exist.
  - `3b7baf1`, docs: what the broker sandbox does not confine (F-2 to F-5), `ready`, and the reproducible-build and IntelligenceOS notes.
  - `05b74d4`: the version.
  - `018cb40`, test only: `services_restart_report_endpoints_and_stop` waits for the replica's shell to write its port file. The first CI run failed on this race. It predates rc.10: with the shell delayed, the old test also fails on rc.9's sources.

## CI on this commit

- **CI** (passed): https://github.com/Marioiubas/computemesh/actions/runs/50965529529
- **Reproducible build** (passed): https://github.com/Marioiubas/computemesh/actions/runs/50965529690
- **Candidate artifact:** `release-candidate-018cb4058e3af4fc0484c27a0a477e787154441c`, artifact id 17508677711, 22000202 bytes. It expires on **2027-03-22**.

## Checks run outside CI (implementing agent, macOS arm64, Rust 1.96.0)

All scenarios ran on CI's aarch64-apple-darwin binary, up to 8 at a time, while an unrelated rc.9 campaign ran on the same machine.

| Check | Result |
|---|---|
| `SHA256SUMS` against the downloaded archives | 5 of 5 OK |
| Every binary against its build record | 5 of 5 OK; both macOS binaries print `cmesh 1.3.0-rc.10` |
| aarch64-apple-darwin rebuilt from a fresh clone | Binary and archive byte-identical |
| x86_64-apple-darwin rebuilt (cross-compiled) | Binary and archive byte-identical |
| rc.10 changes (`check-rc10.sh`, in this directory) | PASS: 3 flags × 3 isolation settings exit 2 and create no job, while the rc.9 CLI runs the same job natively; `ready` 2 with 0 endpoints; the hint names `cmesh status` |
| Mixed rc.9/rc.10 client, worker and coordinator (same script) | PASS |
| CM13-04 scenario | CONSISTENT, 3 of 3 |
| Failed start (e6) | 3 of 3: `restarts` 0 while failing, then 1 start and `restarts` 0 |
| Stop during backoff, worker lost (e10, e11) | 3 of 3 each, same counts as rc.9, within the documented bound |
| Two replicas (e12) | 3 of 3: 6 starts, `restarts` 6, one ahead per replica |
| Cases a to d, e1 to e5, e9 | 1 run each, within contract |
| Failed start with an rc.9 worker (e7) or coordinator (e8) | 1 run each: 1 start, `restarts` 0 |
| CM13-01 and D-1 (`check-rc4-services.sh`) | PASS |
| Cancellation | PASS |
| 1.2.3 and rc.9 databases opened by rc.10 | PASS |
| rc.10 database opened by 1.2.3 | Refused: "schema version 4 is newer than this build supports (3)" |

The first run of `check-rc10.sh` reported FAIL twice because the script called `cmesh jobs`, which doesn't exist. It now uses `cmesh status`; the binary was the same.

**Not rebuilt outside CI:** the Linux and Windows targets. rc.9's Linux targets were (`1.3.0-rc.9/linux/LINUX.md`).

## Still required before release

- A focused independent re-verification: the broker acceptance, and that nothing else changed since rc.9.
- The final 1.3.0 revision, with its own CI, reproducible build and manifest.
- Owner release authorization.
