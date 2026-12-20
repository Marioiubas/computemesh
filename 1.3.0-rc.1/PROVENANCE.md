# ComputeMesh 1.3.0-rc.1 release candidate: provenance

Frozen on 2026-12-20 at the owner's instruction. This record is machine-gathered by the implementing agent. It is not a review, an acceptance verdict or a release authorization.

## Revision

- **Commit:** `097959244f685c8a2bdaf99a929dd6dd8f0e842f`
- **Frozen ref:** branch `candidate/1.3.0-rc.1`. It never moves; the release branch `rc/1.3` may.

## CI on this exact commit

- **CI** (all jobs passed): https://github.com/Marioiubas/computemesh/actions/runs/50584387834
- **Reproducible build** (all 5 targets passed): https://github.com/Marioiubas/computemesh/actions/runs/50584387889
  - Each target was built twice, from two checkouts at different paths, and produced byte-identical archives.
- **Candidate artifact:** `release-candidate-097959244f685c8a2bdaf99a929dd6dd8f0e842f`, artifact id 17349526231, 21894992 bytes.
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
| aarch64-apple-darwin | identical, `cb705eb573fc68c3b44f379decdc1cbfd3fa20c646feaeca38de262125da98c0` | identical |
| x86_64-apple-darwin (cross-compiled) | identical, `0e2da648abc5fdde3786e686243ef62e52c110b88456bfd9cc13de10257de0d7` | identical |

**Not yet rebuilt outside CI:** aarch64-unknown-linux-gnu, x86_64-unknown-linux-gnu, x86_64-pc-windows-msvc.

## Independent review

The owner reported on 2026-12-20 that an independent read-only review of this revision was completed. The reviewer's own record is authoritative and is not reproduced here.

## Releasing exactly these bytes

1. Tag the commit above (never a later one) as `v1.3.0-rc.1`. This needs owner authorization.
2. The tag's Release workflow uses the same runners and script, and creates a **draft** release.
3. Compare the draft's `SHA256SUMS` with the one in this directory. Publish only if they are identical. If anything differs, stop and investigate: a runner image may have changed.
