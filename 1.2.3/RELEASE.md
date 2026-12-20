# 1.2.3: release-authorization package

1.2.3 is a standalone maintenance and security release for the 1.2 line. It depends on no Alpha 001 acceptance, pin or verdict, and releasing it changes none of them.

**Nothing below has been done.** Each numbered step needs the owner's explicit authorization.

## What is released

- **Commit:** `62fbc19bd5db8c7737b7d6b1b25b390618aaa62f`, frozen as branch `candidate/1.2.3`.
- **Base:** fast-forward from `main` (`4108eea`, 1.2.1). Merging needs no merge commit.
- **Bytes:** the 5 archives in [`SHA256SUMS`](SHA256SUMS), with provenance in [PROVENANCE.md](PROVENANCE.md).
- **Changes from 1.2.1:**
  - `wait` exits 2 for a cancelled job;
  - bundled SQLite 3.54.1 fixes RUSTSEC-2026-0459;
  - building from source needs Rust 1.89, approved by the owner;
  - no protocol, flag or database schema change (schema stays 3).

## Release requirements: where each stands

| Requirement | Status |
|---|---|
| Clean dependency audit | `audit` CI job passed on 62fbc19 |
| Database compatibility, persistence, recovery | `tests/upgrade.rs` on CI; rollback to 1.2.1 and upgrade to 1.3 via `scripts/check-db-rollback.sh` |
| Cancellation regression | `tests/cli_exit.rs` and unit tests on CI; `scripts/repro-cancel-exit.sh` on the candidate binaries |
| Real Sandbox integration | Not applicable: 1.2.x has no broker backend |
| Linux, macOS, Windows CI | CI passed: tests on Linux and macOS, Windows build, MSRV 1.89 |
| Reproducible binaries | Each target byte-identical across two CI builds; macOS arm64 and x86_64 also identical when rebuilt outside CI |
| Independent verification | Owner-reported independent review, 2026-12-20. Its record is the reviewer's |
| **Outstanding** | Linux and Windows source rebuilds outside CI (the reviewer ran the Linux binaries but did not rebuild them) |

## Decided: the changelog heading (owner, 2026-12-20: option A)

The frozen revision's `CHANGELOG.md`, which ships inside every archive, reads `## [1.2.3] - unreleased`. 1.2.1 shipped with a dated heading.

- **A. Release the reviewed bytes as they are.** ← **Chosen.**
  - The date goes in the GitHub release notes.
  - `main` gets a dated heading in a later docs-only commit.
  - The independent verification stays valid.
- **B. Date the heading first.**
  - This is a new revision.
  - CI, reproducible builds and independent binary verification must all be redone; the earlier review cannot be reused.

## Release steps, once authorized

1. **Tag the frozen commit:**

   ```sh
   git tag -a v1.2.3 62fbc19bd5db8c7737b7d6b1b25b390618aaa62f -m "ComputeMesh 1.2.3"
   git push origin v1.2.3
   ```

   The Release workflow then:
   - runs the tests;
   - builds the 5 targets with the same runners and `scripts/build-release.sh`;
   - smoke-tests the binaries;
   - creates a **draft** release. It never publishes.
2. **Byte check.** Compare the draft's `SHA256SUMS` with [this one](SHA256SUMS). They must be identical. If any line differs, stop: do not publish, and find out what changed (most likely a runner image).
3. **Publish the draft.** This is the owner's action in GitHub. It makes the release public.
4. **Move `main` to the release.** Fast-forward, which also marks PR #13 merged:

   ```sh
   git push origin 62fbc19bd5db8c7737b7d6b1b25b390618aaa62f:refs/heads/main
   ```

5. **crates.io.** 1.2.0 and 1.2.1 are on crates.io. The owner runs `cargo publish --locked` from a clean checkout of the tag, with their own token. The crate declares `rust-version = "1.89"`.
6. **Afterwards:**
   - with option A, date the 1.2.3 heading on `main`;
   - reconcile `rc/1.3` with the released 1.2.3. The changed 1.3 revision needs fresh CI and verification.

## Unaffected

- **1.2.2** (`278c45e`, `release-1.2.2`, PR #12) stays unpublished and historical.
- **Alpha 001** pins, contracts, the isolation case and verdicts are untouched. The owner has postponed them.
