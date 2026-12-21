# Reproducible release builds

Release binaries are built by `scripts/build-release.sh`. The same script
runs in three places:

- the **Reproducible build** workflow, on every release PR;
- `release.yml`, on a version tag;
- any reviewer's own machine.

Given the same commit, target and build environment, it produces
byte-identical archives.

## What fixes the bytes

| Input | How it is fixed |
|---|---|
| Source | One commit. A dirty checkout is refused. |
| Dependencies | `Cargo.lock`, built `--locked`. Its SHA-256 is recorded in the buildinfo. |
| Compiler | Rust **1.96.0**, pinned in the script (`TOOLCHAIN`). This is unrelated to the MSRV. |
| C compiler | **Not pinned.** The bundled SQLite is compiled by the build machine's `cc`, recorded in the buildinfo's `cc:` line. On Linux a different gcc package build gives a different binary (1.3.0-rc.9: `11.4.0-1ubuntu1~22.04.5` instead of CI's `~22.04.4` changed the aarch64 binary). |
| Paths | `--remap-path-prefix` maps the checkout to `/build/computemesh` and `CARGO_HOME` to `/cargo`. |
| Time | `SOURCE_DATE_EPOCH` is the commit time. |
| Windows linker | `/Brepro`, which writes no timestamp. |
| macOS linker | `-Wl,-S`: no debug map. Otherwise the binary's UUID would depend on where the checkout and the Rust toolchain are installed. |
| Archive | Fixed entry order, owner 0, fixed modes, every mtime set to `SOURCE_DATE_EPOCH`, and gzip with no name or time (`scripts/package_release.py`). |
| Cache | A separate `target/release-build` directory, so developer artifacts cannot leak in. |

## What CI checks

The **Reproducible build** workflow builds every target twice:

1. Once from a checkout at one path.
2. Once from a second checkout at a different path.

It fails unless both archives are byte-identical. It then uploads the
`release-candidate-<commit>` artifact, which contains:

- the archives;
- a `.buildinfo` per target;
- `SHA256SUMS`.

It never tags, releases or publishes.

| Target | CI runner |
|---|---|
| `x86_64-unknown-linux-gnu` | `ubuntu-22.04` (glibc 2.35) |
| `aarch64-unknown-linux-gnu` | `ubuntu-22.04-arm` |
| `aarch64-apple-darwin` | `macos-latest` |
| `x86_64-apple-darwin` | `macos-latest`, cross-compiled |
| `x86_64-pc-windows-msvc` | `windows-latest` |

## Rebuilding independently

Use the same OS family and, for an exact match, the same C library, SDK and
linker as recorded in the target's `.buildinfo`. The `host`,
`runner_image`, `libc`, `macos_sdk`, `xcode` and `ld` lines record them.

1. Get the source at the exact commit:

   ```sh
   git clone https://github.com/Marioiubas/computemesh && cd computemesh
   git checkout <commit>
   ```

2. Build one target:

   ```sh
   sh scripts/build-release.sh x86_64-unknown-linux-gnu ../out
   ```

3. Compare against the candidate's manifest:

   ```sh
   sha256sum ../out/cmesh-v*-x86_64-unknown-linux-gnu.tar.gz
   grep x86_64-unknown-linux-gnu SHA256SUMS
   ```

4. Compare the binaries inside the archives as well. The buildinfo's
   `binary_sha256` gives the expected hash.

On Linux, match the gcc package version too, not only the distribution:
install the exact version named in the buildinfo's `cc:` line. Ubuntu's
archive keeps only the newest build, but Launchpad serves older ones by
version (`https://launchpad.net/ubuntu/+archive/primary/+files/<package>_<version>_<arch>.deb`),
for every package built from the `gcc-11` source. With that, both Linux
targets of 1.3.0-rc.9 rebuilt byte-identical in an `ubuntu:22.04`
container.

If a hash differs, run `diffoscope` on the two archives to see what
differs. Then compare the two buildinfo files: a different SDK or linker
explains it, a different commit or toolchain is an error.

## Before publishing a tag

`release.yml` rebuilds every target on the tag, on whatever runner image
GitHub serves that day. Its draft release is only the reviewed build if its
bytes match. Before publishing the draft:

1. Compare the draft's `SHA256SUMS` with the `release-candidate-<commit>`
   manifest that was verified for the same commit.
2. If a target differs, compare the two buildinfo files. A different `cc:`
   line (Linux) or SDK/`ld` (macOS) explains it; the verified build should
   then be attached instead, or the difference reviewed. Any other
   difference is an error: do not publish.

## Checking the 1.2.2 cancellation fix

`scripts/repro-cancel-exit.sh <cmesh>` follows the Alpha 001 cancellation
steps against any binary. Expected results:

| Version | Result |
|---|---|
| 1.2.1 | `RESULT: FAIL`: `wait` exits 0 |
| 1.2.2 candidate, 1.2.3 and later | `RESULT: PASS`: `wait` exits 2, reports `2 cancelled`, and no task process remains |

## Checking database hand-over between versions

`scripts/check-db-rollback.sh <writer cmesh> <reader cmesh>` writes a
database with the first binary, then opens it with the second. The check
covers:

- finished jobs;
- stored output;
- pending work;
- job numbering.

| Writer → reader | Expected |
|---|---|
| 1.2.3 → 1.2.1 | `RESULT: PASS` (both schema 3: a 1.2.3 rollback is safe) |
| 1.2.3 → 1.3 | `RESULT: PASS` (1.3 migrates the database to schema 4) |
| 1.3 → 1.2.x | Refused by design. 1.2.x stops with "schema version 4 is newer than this build supports". Back up the state directory before upgrading to 1.3. |
