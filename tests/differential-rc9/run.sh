#!/bin/bash
# Run the ComputeMesh 1.3.0-rc.9 differential scenarios against a checksummed
# candidate binary and keep every run's bundle.
#
# Usage: tests/differential-rc9/run.sh CANDIDATE_DIR OUT_DIR [SCENARIO[:RUNS] ...]
#   CANDIDATE_DIR  holds SHA256SUMS, cmesh-v*-<target>.tar.gz and its .buildinfo
#   OUT_DIR        where bundles go: OUT_DIR/<scenario>/run-N/
#   SCENARIO:RUNS  default: the full campaign (see the README)
#
# The tarball must match SHA256SUMS, and the unpacked binary must match the
# buildinfo's binary_sha256; otherwise nothing runs.
set -euo pipefail
case "$2" in */_smoke|*/_smoke/*) echo "run.sh is for candidate campaigns; use smoke.sh for _smoke" >&2; exit 1 ;; esac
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
tarball=$(ls "$cand"/cmesh-v*-"$target".tar.gz)
name=$(basename "$tarball" .tar.gz)
want=$(awk -v f="$(basename "$tarball")" '$2 == f {print $1}' "$cand/SHA256SUMS")
got=$( (command -v sha256sum >/dev/null && sha256sum "$tarball" || shasum -a 256 "$tarball") | awk '{print $1}')
[ -n "$want" ] && [ "$want" = "$got" ] || { echo "checksum mismatch for $tarball: $got vs $want" >&2; exit 1; }
echo "verified $(basename "$tarball") $got"
bindir="$out/_bin"; mkdir -p "$bindir"
tar -xzf "$tarball" -C "$bindir"
bin="$bindir/$name/cmesh"
buildinfo="$cand/$name.buildinfo"
"$bin" --version

# Every process this script starts is a child of harness.py; on exit, make sure none is left.
cleanup() { pkill -9 -f "$out/" 2>/dev/null || true; }
trap cleanup EXIT

if [ $# -eq 0 ]; then
  set -- service-replica-exit:3 service-worker-kill:3 service-commit-fails:3 service-coordinator-kill-before-commit:3 \
         service-coordinator-kill-after-commit:3 service-coordinator-kill-before-start:5 \
         service-worker-kill-before-start:3 service-worker-kill-while-committing:3 service-start-fails:3 \
         service-stop-during-backoff:3 service-two-replicas-backoff:3 service-stop-while-running:3 \
         publish-restart:3 cancel-running:2 worker-kill:2 cancel-then-worker-kill:2 worker-stop:2 \
         worker-loss-bound:1 stale-partition:1
fi
for spec in "$@"; do
  sc=${spec%%:*}; n=${spec#*:}; [ "$n" = "$spec" ] && n=1
  # A whole campaign writes about 20 MB; stop well before the disk is full.
  avail=$(df -k "$out" | awk 'NR==2 {print $4}')
  if [ "$avail" -lt 262144 ]; then echo "less than 256 MiB free; stopping before $sc" >&2; exit 1; fi
  # harness.py checks the archive against SHA256SUMS, and the binary against the buildinfo, before every run.
  python3 -I "$here/harness.py" run --bin "$bin" --buildinfo "$buildinfo" --tarball "$tarball" \
    --sums "$cand/SHA256SUMS" --out "$out" --scenario "$sc" --runs "$n"
done
python3 -I "$here/summarize.py" "$out"
