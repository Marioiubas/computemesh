#!/bin/bash
# Run ComputeMesh 1.7.0 differential scenarios against the released, checksummed binary and keep every run's bundle.
#
# Usage: [CMESH_VERSION=1.3.0] tests/differential-1.7.0/run.sh CANDIDATE_DIR OUT_DIR [SCENARIO[:RUNS] ...]
#   CANDIDATE_DIR  what fetch-candidate.sh downloaded
#   OUT_DIR        where bundles go: OUT_DIR/<scenario>/run-N/
#   SCENARIO:RUNS  default: every scenario once
#   CMESH_VERSION  1.7.0, or 1.3.0 for the control (fetched by tests/differential-1.3.0/fetch-candidate.sh)
#
# The archive must match SHA256SUMS, and the unpacked binary the buildinfo's binary_sha256; otherwise nothing runs.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cand=$(cd "$1" && pwd); out=$2; shift 2
mkdir -p "$out"; out=$(cd "$out" && pwd)

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) target=aarch64-apple-darwin ;;
  Darwin-x86_64) target=x86_64-apple-darwin ;;
  Linux-aarch64) target=aarch64-unknown-linux-gnu ;;
  Linux-x86_64) target=x86_64-unknown-linux-gnu ;;
  *) echo "unsupported host $(uname -sm)" >&2; exit 1 ;;
esac
name=cmesh-v${CMESH_VERSION:-1.7.0}-$target
tarball=$cand/$name.tar.gz
want=$(awk -v f="$name.tar.gz" '$2 == f {print $1}' "$cand/SHA256SUMS")
got=$( (command -v sha256sum >/dev/null && sha256sum "$tarball" || shasum -a 256 "$tarball") | awk '{print $1}')
[ -n "$want" ] && [ "$want" = "$got" ] || { echo "checksum mismatch for $tarball: $got vs $want" >&2; exit 1; }
echo "verified $name.tar.gz $got"
bindir="$out/_bin"; mkdir -p "$bindir"
tar -xzf "$tarball" -C "$bindir"
"$bindir/$name/cmesh" --version

# Every process this script starts is a child of harness.py; on exit, make sure none is left.
cleanup() { pkill -9 -f "$out/" 2>/dev/null || true; }
trap cleanup EXIT

[ $# -gt 0 ] || set -- $(python3 -I "$here/harness.py" list | awk '{print $1}')
for spec in "$@"; do
  sc=${spec%%:*}; n=${spec#*:}; [ "$n" = "$spec" ] && n=1
  avail=$(df -k "$out" | awk 'NR==2 {print $4}')
  if [ "$avail" -lt 262144 ]; then echo "less than 256 MiB free; stopping before $sc" >&2; exit 1; fi
  # harness.py checks the archive and the binary again before every run.
  python3 -I "$here/harness.py" run --bin "$bindir/$name/cmesh" --buildinfo "$cand/$name.buildinfo" \
    --tarball "$tarball" --sums "$cand/SHA256SUMS" --out "$out" --scenario "$sc" --runs "$n"
done
python3 -I "$here/summarize.py" "$out"
