# 1.3.0: release-authorization package

**Released on 2026-12-22.** The owner authorized steps 1 to 4 and 6 below, and did step 5 (crates.io) themselves.

| Step | Result |
|---|---|
| 1. Tag | `v1.3.0` on `95f7339`; Release workflow https://github.com/Marioiubas/computemesh/actions/runs/51063228428, all jobs passed |
| 2. Byte check | The draft's `SHA256SUMS`, all 5 archives and all 5 build records were identical to the files here |
| 3. Publish | 13:07 UTC, https://github.com/Marioiubas/computemesh/releases/tag/v1.3.0, with the notes in [RELEASE-NOTES.md](RELEASE-NOTES.md) |
| 4. `main` | Fast-forwarded to `95f7339`; PR #11 merged |
| 5. crates.io | Published by the owner, 16:30 UTC, https://crates.io/crates/computemesh/1.3.0; checked afterwards, see below |
| 6. IntelligenceOS #16 | Merged after the release, 13:08 UTC; the merged tree equals the tested commit `1f9a6f4` |

## The crates.io package, checked after publishing

- **Package:** sha256 `d34e6403ae9313b51ad2d94c7746e31a6373f304644817050b697331b106d04e`. The download matches the registry's checksum, and the version is not yanked.
- **Source:** the package records commit `95f7339`. All 112 files compared are identical to the tag, `Cargo.lock` and the original `Cargo.toml` included. Not compared: the `Cargo.toml` that cargo rewrites, and its `.cargo_vcs_info.json`. Left out, as `Cargo.toml` asks: `.github`, `install.sh` and `proptest-regressions`.
- **Install:** `cargo install computemesh --version 1.3.0` works with and without `--locked` (macOS arm64, Rust 1.100.1). With each binary, a private coordinator and worker ran a 20-replica job, every replica exactly once. Not tested from crates.io: Linux, Windows and Rust 1.89.
- **Yanked dependency:** cargo warns that the locked `serde`, `serde_core` and `serde_derive` 1.0.229 are yanked. The install still succeeds. `serde` was yanked on 2026-12-08. The only reason found is a comment in https://github.com/serde-rs/serde/issues/3141, which points to a version-resolution problem (serde issue 3088). OSV lists no vulnerability for `serde` 1.0.229. To do in the next release: move to 1.0.230.

The rest of this page is the package as it stood before the release. This release depends on no Alpha 001 acceptance, pin or verdict, and changes none of them.

## What is released

- **Commit:** `95f7339c7f9099fa372057793c5578b85b93ba39`, frozen as branch `candidate/1.3.0`.
- **Base:** fast-forward from `main` (`4e9d696`). No merge commit is needed.
- **Bytes:** the 5 archives in [`SHA256SUMS`](SHA256SUMS), with provenance in [PROVENANCE.md](PROVENANCE.md).
- **What users must know when upgrading from 1.2:**
  - The database moves to schema 4, and 1.2 refuses to open it afterwards. Back up the state directory first.
  - `submit` and `service run` refuse isolation options written after the command. A command with such an option of its own needs `--` before it.
  - Upgrade every `cmesh` client, not only the coordinator.
  - Building from source needs Rust 1.89.

## The supervisory conditions (2026-12-21)

| Condition | State |
|---|---|
| 1. Windows health-check process-tree verification | PASS on rc.9 and rc.10, on the real `cmesh.exe`. No worker or coordinator code changed after rc.10 |
| 2. Independent broker acceptance | ACCEPT on rc.11 (macOS arm64, pinned Sandbox), after HOLD on rc.9 and rc.10. This revision has rc.11's code |
| 3. Final revision, CI, reproducible builds, manifest | CI passed twice; macOS and Linux rebuilt byte-identical outside CI; the manifest is verified |
| 4. Coordination with IntelligenceOS #16 | Tested against this build; mergeable; draft until the owner authorizes it |
| 5. Exit-code and JSON migration notes | In IntelligenceOS #16, `docs/MIGRATION-computemesh-1.3.md` |

## Known and accepted by shipping

- A broker task can read the files of tasks running at the same moment, unless they are separated as `docs/platforms.md` describes (D-2, Low).
- Other cmesh options written after the command are passed to it without a warning (O-2, Low).
- No output shows whether a job was isolated (O-3, Low).
- Windows was not rebuilt outside CI, and this exact revision was not independently reviewed. See "Not covered" in PROVENANCE.md.

## Release steps, once authorized

1. **Tag the frozen commit:**

   ```sh
   git tag -a v1.3.0 95f7339c7f9099fa372057793c5578b85b93ba39 -m "ComputeMesh 1.3.0"
   git push origin v1.3.0
   ```

   The Release workflow runs the tests, builds the 5 targets, smoke-tests them and creates a **draft** release. It never publishes.
2. **Byte check.** Compare the draft's `SHA256SUMS` with [this one](SHA256SUMS). If any line differs, stop. The most likely cause is a newer runner image with another gcc package; `docs/reproducible-builds.md` says what to do.
3. **Publish the draft** on GitHub.
4. **Move `main`** to the release. This also marks PR #11 merged:

   ```sh
   git push origin 95f7339c7f9099fa372057793c5578b85b93ba39:refs/heads/main
   ```

5. **crates.io.** The owner runs `cargo publish --locked` from a clean checkout of the tag, with their own token. `cargo package --locked` already builds; crates.io has 1.2.3 as the newest version. A published version cannot be replaced, only yanked.
6. **IntelligenceOS #16:** take it out of draft and merge it, after steps 1 to 3. Scripts that gate on the exit code of `intelos mesh` must be updated.

The changelog heading says 2026-12-22. If the tag is made later, the released bytes keep that date; the GitHub release shows the real one.
