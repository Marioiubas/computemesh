#!/bin/bash
# Smoke-test the rc.6 harness against a LOCAL cargo build. This is not a campaign: the binary is not a
# checksummed candidate, and its observations are no evidence about the release candidate.
#
# Usage: tests/differential-rc6/smoke.sh SRC_CHECKOUT OUT_DIR/_smoke [SCENARIO[:RUNS] ...]
#   SRC_CHECKOUT  a clean checkout whose target/release/cmesh (or $CARGO_TARGET_DIR) was built from HEAD
#   OUT_DIR       must end in a folder named `_smoke`
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
src=$(cd "$1" && pwd); out=$2; shift 2
case "$out" in */_smoke|*/_smoke/) ;; *) echo "smoke output must go to a folder named _smoke" >&2; exit 1 ;; esac
mkdir -p "$out"; out=$(cd "$out" && pwd)
bin=${CMESH_BIN:-${CARGO_TARGET_DIR:-$src/target}/release/cmesh}
"$bin" --version
cleanup() { pkill -9 -f "$out/" 2>/dev/null || true; }
trap cleanup EXIT
[ $# -eq 0 ] && set -- service-worker-kill-while-committing:1 service-worker-kill-before-start:1 worker-kill:1
for spec in "$@"; do
  sc=${spec%%:*}; n=${spec#*:}; [ "$n" = "$spec" ] && n=1
  python3 -I "$here/harness.py" run --bin "$bin" --local-src "$src" --out "$out" --scenario "$sc" --runs "$n"
done
python3 -I "$here/summarize.py" "$out"
