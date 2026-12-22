#!/bin/sh
# Rebuilds one 1.3.0-rc.11 target from source and compares it with the CI
# candidate manifest. Run on the target's own platform:
#   Linux x86_64 or arm64: Ubuntu 22.04 with build-essential (gcc 11.4, glibc 2.35)
#   Windows x86_64: Git Bash, Visual Studio 2026 Build Tools (C++ workload),
#                   Git for Windows defaults (core.autocrlf=true)
# Needs git, curl and rustup. About 3 GB of disk.
#   sh rebuild-and-compare.sh <target>
set -eu
target=$1
commit=6b25d7cb1ff410cf5cd0b2252a0c72e60a4e602e
ver=1.3.0-rc.11
case $target in *-windows-*) ext=zip ;; *) ext=tar.gz ;; esac
work=${TMPDIR:-/tmp}/cmesh-rebuild-$target
rm -rf "$work"; mkdir -p "$work"; cd "$work"
git clone -q --branch candidate/$ver https://github.com/Marioiubas/computemesh src
cd src; test "$(git rev-parse HEAD)" = $commit || { echo "candidate ref moved"; exit 1; }
rustup toolchain install 1.96.0 --profile minimal --target "$target" >/dev/null
sh scripts/build-release.sh "$target" ../out
cd ..
# The manifest and build record come from the frozen evidence branch.
base=https://raw.githubusercontent.com/Marioiubas/computemesh/evidence/release-candidates/$ver
curl -fsSL "$base/SHA256SUMS" -o SHA256SUMS
curl -fsSL "$base/cmesh-v$ver-$target.buildinfo" -o ci.buildinfo
sum() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -c1-64; }
a=cmesh-v$ver-$target.$ext
want_a=$(grep " $a\$" SHA256SUMS | cut -c1-64)
want_b=$(awk '/^binary_sha256:/{print $2}' ci.buildinfo)
got_a=$(sum "out/$a"); got_b=$(awk '/^binary_sha256:/{print $2}' "out/cmesh-v$ver-$target.buildinfo")
echo "target:  $target"
echo "binary:  ci $want_b"; echo "         local $got_b"
echo "archive: ci $want_a"; echo "         local $got_a"
if [ "$got_b" = "$want_b" ] && [ "$got_a" = "$want_a" ]; then echo "RESULT: MATCH"
else
  echo "RESULT: DIFFER. Compare the build records:"
  diff ci.buildinfo "out/cmesh-v$ver-$target.buildinfo" || true
  exit 1
fi
