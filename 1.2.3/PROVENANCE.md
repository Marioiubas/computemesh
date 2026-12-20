# ComputeMesh 1.2.3 release candidate: provenance

Frozen on 2026-12-20 at the owner's instruction. This record is machine-gathered by the implementing agent. It is not a review, an acceptance verdict or a release authorization.

## Revision

- **Commit:** `62fbc19bd5db8c7737b7d6b1b25b390618aaa62f`
- **Frozen ref:** branch `candidate/1.2.3`. It never moves; the release branch `release-1.2.3` may.

## CI on this exact commit

- **CI** (all jobs passed): https://github.com/Marioiubas/computemesh/actions/runs/50584384438
- **Reproducible build** (all 5 targets passed): https://github.com/Marioiubas/computemesh/actions/runs/50584384412
  - Each target was built twice, from two checkouts at different paths, and produced byte-identical archives.
- **Candidate artifact:** `release-candidate-62fbc19bd5db8c7737b7d6b1b25b390618aaa62f`, artifact id 17349277011, 20740288 bytes.
  - It expires on **2027-03-20**.
  - The files in this directory are its manifest and build records.

## Files here

- **`SHA256SUMS`:** hashes of the 5 candidate archives. A tag build or a rebuild must reproduce these exactly.
- **`*.buildinfo`:** one per target. Each records:
  - commit, toolchain (Rust 1.96.0), rustflags, `SOURCE_DATE_EPOCH`;
  - `Cargo.lock` hash, binary hash;
  - runner image, libc, SDK and linker.

## Rebuilds outside CI (implementing agent, macOS 26.5.2 arm64, Command Line Tools, Rust 1.96.0)

Each was built with `scripts/build-release.sh <target> <out>` from a fresh clone, and the binary and archive were compared with CI.

| Target | Binary | Archive |
|---|---|---|
| aarch64-apple-darwin | identical, `b608ffaf10d386474066752b1964ce55308ae5f5e6f6c6552460aa5aca68036c` | identical |
| x86_64-apple-darwin (cross-compiled) | identical, `fb561f85d1c44a354c23c81216a914e449048730cb7a447a829dbd7827f1fb8e` | identical |

**Not yet rebuilt outside CI:** aarch64-unknown-linux-gnu, x86_64-unknown-linux-gnu, x86_64-pc-windows-msvc.

## Independent review

The owner reported on 2026-12-20 that an independent read-only review of this revision was completed. The reviewer's own record is authoritative and is not reproduced here.

## Releasing exactly these bytes

1. Tag the commit above (never a later one) as `v1.2.3`. This needs owner authorization.
2. The tag's Release workflow uses the same runners and script, and creates a **draft** release.
3. Compare the draft's `SHA256SUMS` with the one in this directory. Publish only if they are identical. If anything differs, stop and investigate: a runner image may have changed.
