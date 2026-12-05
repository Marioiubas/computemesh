#!/bin/sh
# Portable-workload demo: render the frames of a tiny "scene" on a local
# mesh, with the scene shipped as job inputs and the frames collected as
# outputs. No shared filesystem, no Blender: the renderer is an awk script
# that is itself one of the inputs.
#
# Starts its own coordinator and two workers on 127.0.0.1 (state in a
# temporary directory, removed on exit), submits the job twice to show
# deduplication, fetches the frames and checks one against a local render.
#
# Usage: ./run.sh [frames]
#   CMESH=path/to/cmesh   binary to use (default: cmesh on PATH)
#   PORT=17979            coordinator port
#   OUT=./render-out      where the fetched frames go (overwritten)
set -eu

CMESH=${CMESH:-cmesh}
FRAMES=${1:-24}
PORT=${PORT:-17979}
OUT=${OUT:-$PWD/render-out}
HERE=$(cd "$(dirname "$0")" && pwd)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/cmesh-render.XXXXXX")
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
    "$CMESH" worker -n "render-$w" --slots 2 --state-dir "$WORK/worker-$w" \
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

# ---- the job: one frame per task, written to frames/ in the workspace
# `scene` is uploaded once and staged into every task's workspace as
# ./scene; only files matching frames/*.ppm come back.
TASK='mkdir -p frames && awk -v frame={i} -f scene/render.awk scene/scene.txt scene/palette.txt > frames/frame_{i}.ppm'

cd "$HERE"
submit() {
    "$CMESH" submit --name render-like --input scene --collect 'frames/*.ppm' \
        -r "1:$FRAMES" --attempts 2 --timeout 120 --wait -- "$TASK" \
        >"$WORK/submit-$1.out" 2>"$WORK/submit-$1.err"
    # Progress lines use \r; keep the final summary line.
    tr '\r' '\n' <"$WORK/submit-$1.err" | grep '^inputs ' | tail -n 1 |
        sed 's/^inputs sha256:\(........\)[0-9a-f]*/inputs sha256:\1…/'
}

echo
echo "first submit (coordinator has never seen the scene):"
FIRST=$(submit 1)
echo "  $FIRST"
JOB1=$(sed -n 's/^submitted job \([0-9]*\).*/\1/p' "$WORK/submit-1.out")
tail -n 1 "$WORK/submit-1.out" | sed 's/^/  /'

echo
echo "second submit (same scene, unchanged):"
SECOND=$(submit 2)
echo "  $SECOND"
tail -n 1 "$WORK/submit-2.out" | sed 's/^/  /'

# ---- outputs
echo
"$CMESH" fetch "$JOB1" --out "$OUT" --force | sed 's/^/  /'
"$CMESH" artifacts status | sed 's/^/  /'

# The fetched frame must be byte-identical to rendering it right here.
awk -v frame=1 -f scene/render.awk scene/scene.txt scene/palette.txt >"$WORK/local_1.ppm"
if cmp -s "$WORK/local_1.ppm" "$OUT/1/frames/frame_1.ppm"; then
    echo "  frame 1 matches a local render ($(wc -c <"$WORK/local_1.ppm" | tr -d ' ') bytes)"
else
    echo "  frame 1 differs from a local render" >&2
    exit 1
fi
COUNT=$(find "$OUT" -name 'frame_*.ppm' | wc -l | tr -d ' ')
echo "  $COUNT frames in $OUT/<frame>/frames/frame_<frame>.ppm"
