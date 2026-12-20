# 1.2.3: draft release byte check (2026-12-20)

Machine-gathered by the implementing agent. This is not a release authorization or a verdict.

## Inputs

- **Tag:** `v1.2.3`, an annotated tag (object `4f39b86`) on `62fbc19bd5db8c7737b7d6b1b25b390618aaa62f`. Pushed on owner authorization.
- **Release workflow:** https://github.com/Marioiubas/computemesh/actions/runs/50592703571. All 7 jobs passed:
  - the tests;
  - 5 builds, each with a smoke test (except cross-compiled macOS x86_64);
  - creation of the draft release.
- **Draft release `v1.2.3`:** a draft, not a prerelease, with 16 assets.

## Results

| Check | Result |
|---|---|
| Draft `SHA256SUMS` against frozen [`SHA256SUMS`](SHA256SUMS) | Identical, 5 of 5 lines |
| Each draft archive hashed directly against the frozen manifest | 5 of 5 OK |
| Per-file `.sha256` assets | 5 of 5 OK |
| Draft `.buildinfo` commit and `binary_sha256` against frozen records | 5 of 5 identical (commit `62fbc19`) |
| macOS arm64 archive against the reviewed local copy | Byte-identical |

The tag rebuilt exactly the bytes that were independently reviewed.

## Still required

- **Publishing the draft:** the owner's action.
- **Fast-forwarding `main`** to `62fbc19`.
- **`cargo publish`:** the owner's token.
