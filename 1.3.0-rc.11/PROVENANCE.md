# ComputeMesh 1.3.0-rc.11 release candidate: provenance

Gathered by the implementing agent on 2026-12-22. This is not a review, an acceptance verdict or a release authorization.

**rc.11 is a new revision.** No earlier candidate's review or acceptance carries over to it. The independent broker re-acceptance of rc.10 gave HOLD on F-6 and D-1 (both Medium), and the owner chose to fix them in rc.11.

## Revision

- **Commit:** `6b25d7cb1ff410cf5cd0b2252a0c72e60a4e602e`
- **Frozen ref:** branch `candidate/1.3.0-rc.11`.
- **Contents since rc.10 (`018cb40`), in PR #33:**
  - `46c5e73`, code and docs:
    - **F-6:** `cmesh submit` and `cmesh service run` refuse `--isolation`, `--broker-policy`, `--broker-network`, `--broker-credential` and `--broker-mcp` written after the command (exit 2). rc.10 passed them to the command and ran the job natively. A command with such an option of its own needs `--` before it.
    - **D-1:** the docs say to deny the coordinator's state directory and every worker's `artifacts` directory, never a worker's whole state directory.
  - `2b183a1`, test only: the Windows health-check test waits for writes to stop before it looks for survivors.
  - `9b12f5c`: the version.
  - `6b25d7c`, test only: `services_restart_report_endpoints_and_stop` waits for the worker to free a stopped service's slots. A second CI run of rc.10 failed on this race.
- In `src/`, only `src/bin/cmesh.rs` changed: the client's option check, its unit test and its help text.

## CI on this commit

- **On PR #33** (14 of 14 checks passed):
  - CI: https://github.com/Marioiubas/computemesh/actions/runs/51035486996
  - Reproducible build: https://github.com/Marioiubas/computemesh/actions/runs/51035486948
- **On PR #11**, the same commit again: CI passed, https://github.com/Marioiubas/computemesh/actions/runs/51047368512. Its reproducible build, https://github.com/Marioiubas/computemesh/actions/runs/51047368438, was still running when this was written.
- **Candidate artifact:** `release-candidate-6b25d7cb1ff410cf5cd0b2252a0c72e60a4e602e`, artifact id 17537524902, 22034109 bytes, from the #33 build. It expires on **2027-03-22**.

## Checks run outside CI (implementing agent, macOS arm64, Rust 1.96.0)

All scenarios ran on CI's aarch64-apple-darwin binary, up to 8 at a time.

| Check | Result |
|---|---|
| `SHA256SUMS` against the downloaded archives | 5 of 5 OK |
| Every binary against its build record | 5 of 5 OK; both macOS binaries print `cmesh 1.3.0-rc.11` |
| aarch64-apple-darwin rebuilt from a fresh clone | Binary and archive byte-identical |
| x86_64-apple-darwin rebuilt (cross-compiled) | Binary and archive byte-identical |
| F-6 (`check-f6.sh`, in this directory) | PASS: options after the command exit 2 and nothing runs, for `submit`, `submit --json` and `service run`, while the rc.10 CLI runs the same job natively; `--` still passes them to the command |
| rc.10 changes (`../1.3.0-rc.10/check-rc10.sh`), with rc.9 as the older version | PASS |
| CM13-04 scenario | CONSISTENT, 3 of 3 |
| Failed start (e6) | 3 of 3: `restarts` 0 while failing, then 1 start and `restarts` 0 |
| Stop during backoff, worker lost (e10, e11) | 3 of 3 each, within the documented bound |
| Two replicas (e12) | 3 of 3: 6 starts, `restarts` 6, one ahead per replica |
| Cases a to d, e1 to e5, e9 | 1 run each, within contract |
| Failed start with an rc.10 worker (e7) or coordinator (e8) | 1 run each: 1 start, `restarts` 0 |
| CM13-01 and D-1 of rc.4 (`check-rc4-services.sh`) | PASS |
| Cancellation | PASS |
| 1.2.3 and rc.10 databases opened by rc.11 | PASS |

Every scenario that was also run on rc.10 gave the same result lines.

**Not rebuilt outside CI:** the Linux and Windows targets. rc.9's Linux targets were (`1.3.0-rc.9/linux/LINUX.md`). To rebuild one, use `rebuild-and-compare.sh`, in this directory.

## Still required before release

- A focused independent broker re-acceptance (F-6, D-1), and confirmation that nothing else changed since rc.10.
- The final 1.3.0 revision, with its own CI, reproducible build and manifest.
- Owner release authorization.
