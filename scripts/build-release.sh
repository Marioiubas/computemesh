#!/bin/sh
# Builds and packages one release target reproducibly: the same commit,
# toolchain and target give byte-identical binaries and archives, whoever
# builds them and wherever the checkout lives.
#
#   scripts/build-release.sh <target> <out-dir>
#
# Used by .github/workflows/release.yml (tag builds) and
# .github/workflows/reproducible.yml (pre-release verification), and by
# reviewers rebuilding independently. Writes into <out-dir>:
#   cmesh-v<version>-<target>.tar.gz   (.zip for Windows)
#   cmesh-v<version>-<target>.buildinfo  (inputs that determine the bytes)
#   cmesh-v<version>-<target>.deb        (Linux only, from the .tar.gz)
set -eu

# Pinned so a rebuild uses the same compiler as the release. Changing it is
# a deliberate, reviewed edit; it is not the MSRV (Cargo.toml rust-version).
TOOLCHAIN=1.96.0

target=${1:?usage: $0 <target> <out-dir>}
out=${2:?usage: $0 <target> <out-dir>}
root=$(cd "$(dirname "$0")/.." && pwd)
# <out-dir> is relative to where the script was started, not the checkout.
mkdir -p "$out"
out=$(cd "$out" && pwd)
cd "$root"

if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
    echo "error: the checkout has uncommitted changes; a release is built from a commit" >&2
    exit 1
fi
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -n1)
commit=$(git rev-parse HEAD)
name="cmesh-v${version}-${target}"

python=$(command -v python3 || command -v python)
rustup toolchain install "$TOOLCHAIN" --profile minimal --target "$target" >&2
cargo_home=${CARGO_HOME:-$HOME/.cargo}

# Everything that could leak the build machine into the binary is fixed:
# source and registry paths are remapped, the build time is the commit's,
# and the MSVC linker is asked for a reproducible (timestamp-free) image.
SOURCE_DATE_EPOCH=$(git log -1 --format=%ct)
export SOURCE_DATE_EPOCH
export CARGO_INCREMENTAL=0
# Unit-separated (CARGO_ENCODED_RUSTFLAGS), so a checkout path with spaces
# still works.
us=$(printf '\037')
# rustc sees native paths: on Windows (Git Bash) /d/a/x is D:\a\x.
native() { if command -v cygpath > /dev/null 2>&1; then cygpath -w "$1"; else printf '%s' "$1"; fi; }
flags="--remap-path-prefix=$(native "$root")=/build/computemesh$us--remap-path-prefix=$(native "$cargo_home")=/cargo"
brepro=
case $target in *-windows-msvc) brepro=" -C link-arg=/Brepro" ;; esac
[ -z "$brepro" ] || flags="$flags$us-Clink-arg=/Brepro"
# Apple's linker writes a debug map, the absolute path of every object file
# it links (the checkout's and the Rust toolchain's own, e.g.
# ~/.rustup/toolchains/...), and derives the binary's UUID from it. strip =
# true drops the map afterwards, but the UUID stays, so the bytes depended
# on where the checkout and the toolchain live. -S: write no debug map.
applenomap=
case $target in *-apple-darwin) applenomap=" -C link-arg=-Wl,-S" ;; esac
[ -z "$applenomap" ] || flags="$flags$us-Clink-arg=-Wl,-S"
export CARGO_ENCODED_RUSTFLAGS="$flags"
# A target dir of its own, so a developer's cached artifacts cannot leak in.
export CARGO_TARGET_DIR="$root/target/release-build"

cargo "+$TOOLCHAIN" build --release --locked --target "$target"

exe=cmesh
case $target in *-windows-*) exe=cmesh.exe ;; esac
bin="$CARGO_TARGET_DIR/$target/release/$exe"

"$python" "$root/scripts/package_release.py" "$name" "$bin" "$out" \
    README.md CHANGELOG.md LICENSE-MIT LICENSE-APACHE
case $target in
*-linux-gnu) "$python" "$root/scripts/package_deb.py" "$out/$name.tar.gz" "$out" ;;
esac

{
    echo "name: $name"
    echo "commit: $commit"
    echo "version: $version"
    echo "target: $target"
    echo "source_date_epoch: $SOURCE_DATE_EPOCH"
    echo "cargo_lock_sha256: $("$python" -c 'import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' Cargo.lock)"
    echo "rustflags: --remap-path-prefix=<checkout>=/build/computemesh --remap-path-prefix=<cargo-home>=/cargo$brepro$applenomap"
    echo "binary_sha256: $("$python" -c 'import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$bin")"
    echo "rustc:"
    rustc "+$TOOLCHAIN" -vV | sed 's/^/  /'
    echo "cargo: $(cargo "+$TOOLCHAIN" -V)"
    # The build environment: a rebuild on another OS family, C library,
    # SDK or linker can legitimately produce different bytes.
    echo "host: $(uname -srm)"
    echo "runner_image: ${ImageOS:-none} ${ImageVersion:-}"
    case $(uname -s) in
    Linux)
        echo "libc: $(ldd --version 2>&1 | head -n1)"
        echo "cc: $(cc --version 2>&1 | head -n1)"
        ;;
    Darwin)
        echo "macos_sdk: $(xcrun --show-sdk-version 2>&1)"
        echo "xcode: $(xcodebuild -version 2>&1 | head -n1)"
        echo "ld: $(ld -v 2>&1 | head -n1)"
        ;;
    esac
} > "$out/$name.buildinfo"
cat "$out/$name.buildinfo"
