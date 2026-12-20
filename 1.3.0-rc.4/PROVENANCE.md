# ComputeMesh 1.3.0-rc.4 release candidate: provenance

Gathered by the implementing agent on 2026-12-20. This is not a review, an acceptance verdict or a release authorization.

**rc.4 is a new revision.** No earlier candidate's review or acceptance carries over to it. rc.3 (`101532e`) was never accepted: its CI failed (see below).

## Revision

- **Commit:** `0ed3df1a42be0f71a21c2c16446e9127dac5c575`
- **Frozen ref:** branch `candidate/1.3.0-rc.4`.
- **Contents since rc.2 (`36f688d`):**
  - **CM13-01** (`ca99c94`): an exec health check's whole process tree is ended, on Unix with a process group and on Windows with a Job Object. This is process-tree cleanup, not isolation.
  - **CM13-02** (`fa68937`): `main` (the 1.2.3 release, with its dated changelog) merged in.
  - **Chronos D-1 and D-2** (`97c4198`): a service's `restarts` counts lost workers and coordinator restarts too, and a service replica's start is persisted as `running`. The docs for a replica's `attempts` are corrected.
  - **Test fixes only** (`317c510`, `0ed3df1`): the Windows CM13-01 test keeps its health checks under the 1,024-byte limit, and looks for survivors only after the check has exited.
  - Version and doc updates.

## CI on this commit

- **CI** (all 8 jobs passed): https://github.com/Marioiubas/computemesh/actions/runs/50620955567
  - **Broker jobs:** the real Sandbox, built at the pinned `1893840fd026b0ca6aa4eeb0f8e6831f9f090c85`, in required mode:
    - `linux-native` on ubuntu-24.04, 2 of 2 tests, `PASS`;
    - `macos-seatbelt` on macos-15, 2 of 2 tests, `PASS`.
  - **windows-build:** `health_check_processes_do_not_outlive_their_check` passed. This is the first CI run where the Windows half of CM13-01 was exercised end to end.
  - **Tested revision:** PR CI tests GitHub's temporary merge commit for the PR (`5e53dfe`).
- **Reproducible build** (all 5 targets byte-identical across two checkouts): https://github.com/Marioiubas/computemesh/actions/runs/50620955546
- **Candidate artifact:** `release-candidate-0ed3df1a42be0f71a21c2c16446e9127dac5c575`, artifact id 17364013003, 21913144 bytes. It expires on **2027-03-20**.

## rc.3 CI (for the record)

rc.3 (`101532e`, frozen as `candidate/1.3.0-rc.3`) failed CI:

- **windows-build:** the new CM13-01 test built health-check commands over the 1,024-byte limit. Only the test was wrong; it was fixed in rc.4.
- **test (macos-latest):** `workspaces_are_private_and_broker_files_never_outlive_them` failed once with `EINVAL` in `make_workspace`. That code is unchanged since rc.2, and the test passed on rc.2's and rc.4's macOS CI and locally. It is treated as a one-off CI failure. It has not been explained.

## Checks run outside CI (implementing agent, macOS 26.5.2 arm64, Rust 1.96.0)

| Check | Result |
|---|---|
| `SHA256SUMS` against the downloaded archives | 5 of 5 OK |
| Every binary against its build record (hash, commit) | 5 of 5 OK |
| aarch64-apple-darwin rebuilt from a fresh clone | Binary and archive byte-identical |
| x86_64-apple-darwin rebuilt (cross-compiled) | Binary and archive byte-identical |
| Cancellation on CI's macOS arm64 binary (`repro-cancel-exit.sh`) | PASS: `wait` exits 2, no processes left |
| 1.2.3 release database opened by rc.4 (`check-db-rollback.sh`) | PASS (schema 3 → 4) |
| rc.4 database opened by 1.2.3 | Refused: "schema version 4 is newer than this build supports" |
| CM13-01 and D-1 on CI's macOS arm64 binary (`check-rc4-services.sh`, in this folder) | PASS, details below |

`check-rc4-services.sh` runs real coordinator and worker processes:

- **CM13-01:** an exec health check that exits 0 and leaves a child: every child is gone (3 checks), including after `service stop` (5 checks). A long-running check when its worker is stopped with SIGTERM: gone.
- **D-1:** `restarts` is 1 after the replica's worker is lost and the replica runs again on another worker. It is 2 after a coordinator restart (SIGTERM, then a new coordinator on the same state). The replica's own start log shows 3 starts.
- **Caveat found while writing the script:** a coordinator restart counts a restart only if a replica was running when the coordinator stopped. If it stops while the replica waits for a worker, nothing is restarted and nothing is counted. This is correct, but a first version of the script raced on it.
- **Limitation seen:** a worker killed with SIGKILL on Unix leaves its replica running. This is documented in `docs/services.md` and `docs/failure-semantics.md`.

**Not yet rebuilt outside CI:** the Linux and Windows targets.

## Still required before release

- Independent binary and acceptance verification of this revision, including the CM13-01 regression evidence.
- A Chronos differential run against this revision (waits on owner decisions: E1 pin, E2 harness, E4 services).
- Review of the IntelligenceOS `computemesh.cli/v1` adapter (`Marioiubas/intelligenceos#16`).
- Independent Linux and Windows source rebuilds.
- Owner release authorization.
