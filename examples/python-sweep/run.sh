#!/bin/sh
# Python hyperparameter sweep: one task per grid point, each running a real
# train.py (stdlib-only logistic regression) shipped as a job input, its
# result collected as a JSON file; then a ranking job that starts once every
# grid point succeeded, gets all the result files staged into its workspace
# (--inputs-from) and picks the best. Both jobs are submitted up front.
#
# Starts its own coordinator and two workers on 127.0.0.1 (state in a
# temporary directory, removed on exit).
#
# Usage: ./run.sh
#   CMESH=path/to/cmesh   binary to use (default: cmesh on PATH)
#   PYTHON=python3        interpreter the workers run (default: python3)
#   PORT=18000            coordinator port
#   OUT=./sweep-out       where the results and the leaderboard go (overwritten)
set -eu

CMESH=${CMESH:-cmesh}
PYTHON=${PYTHON:-python3}
PORT=${PORT:-18000}
OUT=${OUT:-$PWD/sweep-out}
HERE=$(cd "$(dirname "$0")" && pwd)

if ! command -v "$PYTHON" >/dev/null 2>&1; then
    echo "skipping: '$PYTHON' not found; set PYTHON=/path/to/python3" >&2
    exit 0
fi
# The grid lives in train.py; ask it how many points there are.
POINTS=$("$PYTHON" "$HERE/train.py" --list | wc -l | tr -d ' ')

WORK=$(mktemp -d "${TMPDIR:-/tmp}/cmesh-sweep.XXXXXX")
PIDS=""

cleanup() {
    for p in $PIDS; do kill "$p" 2>/dev/null || true; done
    wait 2>/dev/null || true
    rm -rf "$WORK"
}
trap cleanup EXIT INT TERM

# ---- a local mesh: one coordinator, two workers with their own caches
"$CMESH" coordinator -l "127.0.0.1:$PORT" --state-dir "$WORK/coordinator" \
    >"$WORK/coordinator.log" 2>&1 &
PIDS="$PIDS $!"
i=0
until grep -q 'admin token:' "$WORK/coordinator.log" 2>/dev/null; do
    i=$((i + 1))
    if [ "$i" -gt 100 ]; then cat "$WORK/coordinator.log" >&2; exit 1; fi
    sleep 0.1
done
field() { sed -n "s/^  $1: *//p" "$WORK/coordinator.log" | head -n 1; }
CMESH_COORDINATOR=127.0.0.1:$PORT
CMESH_FINGERPRINT=$(field fingerprint)
CMESH_ADMIN_TOKEN=$(field 'admin token')
CMESH_WORKER_TOKEN=$(field 'worker token')
export CMESH_COORDINATOR CMESH_FINGERPRINT CMESH_ADMIN_TOKEN CMESH_WORKER_TOKEN

for w in 1 2; do
    "$CMESH" worker -n "trainer-$w" --slots 2 --state-dir "$WORK/worker-$w" \
        >"$WORK/worker-$w.log" 2>&1 &
    PIDS="$PIDS $!"
done
i=0
until [ "$("$CMESH" status | sed -n 's/^WORKERS *\([0-9]*\).*/\1/p')" = 2 ]; do
    i=$((i + 1))
    if [ "$i" -gt 100 ]; then cat "$WORK"/worker-*.log >&2; exit 1; fi
    sleep 0.1
done
echo "local mesh up: coordinator 127.0.0.1:$PORT, 2 workers x 2 slots"

job_id() { sed -n 's/^submitted job \([0-9]*\).*/\1/p'; }

# ---- stage 1: one task per grid point. train.py is uploaded once and placed
# in every task's workspace; the task index {i} picks the grid point.
SWEEP=$("$CMESH" submit --name sweep -r "0:$((POINTS - 1))" --timeout 300 \
    --input "$HERE/train.py" --collect 'results/*.json' -- \
    "$PYTHON train.py --index {i} --out results/result_{i}.json" |
    job_id)
echo "submitted sweep job $SWEEP ($POINTS grid points)"

# ---- stage 2: submitted right away; starts when every grid point succeeded,
# with the results at deps/<sweep job>/<index>/results/result_<index>.json.
RANK=$("$CMESH" submit --name rank --inputs-from "$SWEEP" \
    --input "$HERE/rank.py" --collect leaderboard.txt --collect best.json -- \
    "$PYTHON rank.py deps/$SWEEP --expect $POINTS" |
    job_id)
echo "submitted rank job $RANK (--inputs-from $SWEEP)"

echo
"$CMESH" wait "$SWEEP" | tr '\r' '\n' | grep '^job ' | sed 's/^/  /'
"$CMESH" wait "$RANK" | tr '\r' '\n' | grep '^job ' | sed 's/^/  /'

rm -rf "$OUT"
"$CMESH" fetch "$SWEEP" --out "$OUT/results" | sed 's/^/  /'
"$CMESH" fetch "$RANK" --out "$OUT/rank" | sed 's/^/  /'

# ---- check: one result per grid point, and a leaderboard. The rank job has
# one task, index 0.
N=$(find "$OUT/results" -name 'result_*.json' | wc -l | tr -d ' ')
if [ "$N" != "$POINTS" ]; then
    echo "expected $POINTS results, fetched $N" >&2
    exit 1
fi
test -s "$OUT/rank/0/best.json"
cp "$OUT/rank/0/leaderboard.txt" "$OUT/rank/0/best.json" "$OUT/"
echo
sed 's/^/  /' "$OUT/leaderboard.txt"
echo
echo "results: $OUT/results/<index>/results/result_<index>.json; best: $OUT/best.json"
