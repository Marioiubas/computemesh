#!/bin/sh
# Pipeline demo: "render" frames on a local mesh, then "encode" them into one
# file in a second job that starts only once every frame succeeded and gets
# the frames staged into its workspace (--inputs-from). No outer script
# polls anything: both jobs are submitted up front. A third job depends on
# a job that fails, to show the cascade.
#
# Starts its own coordinator and two workers on 127.0.0.1 (state in a
# temporary directory, removed on exit).
#
# Usage: ./run.sh [frames]
#   CMESH=path/to/cmesh   binary to use (default: cmesh on PATH)
#   PORT=17980            coordinator port
#   OUT=./pipeline-out    where the encoded result goes (overwritten)
set -eu

CMESH=${CMESH:-cmesh}
FRAMES=${1:-8}
PORT=${PORT:-17980}
OUT=${OUT:-$PWD/pipeline-out}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/cmesh-pipeline.XXXXXX")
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
    "$CMESH" worker -n "node-$w" --slots 2 --state-dir "$WORK/worker-$w" \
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

# ---- stage 1: one frame per task, collected as frames/frame_<i>.txt
RENDER=$("$CMESH" submit --name render -r "1:$FRAMES" --collect 'frames/*' -- \
    'mkdir -p frames && sleep 0.2 && echo "frame {i} of job {job}" > frames/frame_{i}.txt' |
    job_id)
echo "submitted render job $RENDER ($FRAMES frames)"

# ---- stage 2: submitted right away; waits for every frame, then sees them
# under deps/<render job>/<frame>/frames/frame_<frame>.txt.
ENCODE=$("$CMESH" submit --name encode --inputs-from "$RENDER" --collect 'video.txt' -- \
    "cat deps/$RENDER/*/frames/frame_*.txt | sort -t' ' -k2,2n > video.txt" |
    job_id)
echo "submitted encode job $ENCODE (--inputs-from $RENDER)"
"$CMESH" job "$ENCODE" | sed 's/^/  /'

# ---- a broken stage and its dependent: the dependent is cancelled
BROKEN=$("$CMESH" submit --name broken --attempts 1 -- 'sleep 0.5; exit 3' | job_id)
NEVER=$("$CMESH" submit --name never --after "$BROKEN" -- 'echo this never runs' | job_id)

echo
"$CMESH" wait "$ENCODE" | tr '\r' '\n' | grep '^job ' | sed 's/^/  /'
"$CMESH" fetch "$ENCODE" --out "$OUT" --force | sed 's/^/  /'
# The encode job has one task, index 0.
LINES=$(wc -l <"$OUT/0/video.txt" | tr -d ' ')
if [ "$LINES" != "$FRAMES" ]; then
    echo "  expected $FRAMES frames in video.txt, got $LINES" >&2
    exit 1
fi
echo "  $OUT/0/video.txt holds all $LINES frames in order:"
head -n 3 "$OUT/0/video.txt" | sed 's/^/    /'

echo
set +e
"$CMESH" wait "$NEVER" >"$WORK/never.out"
CODE=$?
set -e
echo "job $NEVER (--after $BROKEN, which failed): cmesh wait exited $CODE"
grep 'cancelled:' "$WORK/never.out" | sed 's/^ */  /'
[ "$CODE" = 2 ]
