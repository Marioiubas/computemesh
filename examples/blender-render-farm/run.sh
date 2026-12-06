#!/bin/sh
# Blender render farm: build a small procedural scene, ship the .blend to
# the workers as a job input, render one frame per task with Cycles on the
# CPU, collect the PNGs, then assemble them into a contact sheet in a second
# job that starts once every frame is done and gets the frames staged into
# its workspace (--inputs-from). Both jobs are submitted up front.
#
# Starts its own coordinator and two workers on 127.0.0.1 (state in a
# temporary directory, removed on exit). Needs Blender; exits 0 with a
# message if it can't find one.
#
# Usage: ./run.sh [frames]
#   CMESH=path/to/cmesh   binary to use (default: cmesh on PATH)
#   BLENDER=path/to/blender  Blender to use (default: blender on PATH)
#   PORT=17990            coordinator port
#   OUT=./render-farm-out where the frames and the contact sheet go (overwritten)
set -eu

CMESH=${CMESH:-cmesh}
FRAMES=${1:-8}
PORT=${PORT:-17990}
OUT=${OUT:-$PWD/render-farm-out}
HERE=$(cd "$(dirname "$0")" && pwd)

BLENDER=${BLENDER:-blender}
if ! command -v "$BLENDER" >/dev/null 2>&1; then
    echo "skipping: Blender not found ('$BLENDER' is not on PATH)."
    echo "Install Blender or point BLENDER at it, e.g. BLENDER=/Applications/Blender.app/Contents/MacOS/Blender $0"
    exit 0
fi
# The workers run on this machine, so hand them the absolute path. On a real
# mesh each worker needs its own Blender on PATH (see README.md).
BLENDER=$(command -v "$BLENDER")

WORK=$(mktemp -d "${TMPDIR:-/tmp}/cmesh-blender.XXXXXX")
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
    "$CMESH" worker -n "farm-$w" --slots 4 --state-dir "$WORK/worker-$w" \
        >"$WORK/worker-$w.log" 2>&1 &
    PIDS="$PIDS $!"
done
i=0
until [ "$("$CMESH" status | sed -n 's/^WORKERS *\([0-9]*\).*/\1/p')" = 2 ]; do
    i=$((i + 1))
    if [ "$i" -gt 100 ]; then cat "$WORK"/worker-*.log >&2; exit 1; fi
    sleep 0.1
done
echo "local mesh up: coordinator 127.0.0.1:$PORT, 2 workers x 4 slots"
echo "using $("$BLENDER" --version 2>/dev/null | head -n 1) at $BLENDER"

# ---- the scene: generated here (no binary .blend in the repo)
mkdir -p "$WORK/scene"
"$BLENDER" -b --factory-startup --python "$HERE/scene.py" -- \
    "$WORK/scene/scene.blend" "$FRAMES" >"$WORK/scene.log" 2>&1 ||
    { cat "$WORK/scene.log" >&2; exit 1; }
sed -n 's/^saved .*scene.blend: /scene.blend: /p' "$WORK/scene.log"

job_id() { sed -n 's/^submitted job \([0-9]*\).*/\1/p'; }

# ---- stage 1: one frame per task. scene.blend is uploaded once and placed in
# every task's workspace; `//frames/` is relative to the .blend, i.e. the
# workspace. --cpus 2 reserves two slots per task and Blender's -t uses the
# same number of threads ($CMESH_CPUS), so a 4-slot worker renders 2 frames
# at a time. Blender can exit 0 after a failed render: check the file exists.
RENDER=$("$CMESH" submit --name render -r "1:$FRAMES" --cpus 2 --timeout 600 \
    --input "$WORK/scene/scene.blend" --collect 'frames/*.png' -- \
    "'$BLENDER' -b scene.blend -t \"\$CMESH_CPUS\" -o '//frames/frame_####' -F PNG -f {i} &&
     test -s frames/frame_\$(printf %04d {i}).png" |
    job_id)
echo "submitted render job $RENDER ($FRAMES frames)"

# ---- stage 2: submitted right away; waits for every frame, then sees them at
# deps/<render job>/<frame>/frames/frame_<frame>.png.
SHEET=$("$CMESH" submit --name contact-sheet --inputs-from "$RENDER" \
    --input "$HERE/sheet.py" --collect sheet.png -- \
    "'$BLENDER' -b --factory-startup --python sheet.py -- deps/$RENDER sheet.png &&
     test -s sheet.png" |
    job_id)
echo "submitted contact-sheet job $SHEET (--inputs-from $RENDER)"

echo
"$CMESH" wait "$RENDER" | tr '\r' '\n' | grep '^job ' | sed 's/^/  /'
"$CMESH" wait "$SHEET" | tr '\r' '\n' | grep '^job ' | sed 's/^/  /'
"$CMESH" job "$RENDER" | grep '^ *task ' | sed 's/^ */  /'

rm -rf "$OUT"
"$CMESH" fetch "$RENDER" --out "$OUT/frames" | sed 's/^/  /'
"$CMESH" fetch "$SHEET" --out "$OUT/sheet" | sed 's/^/  /'

# ---- check: every frame came back, and the sheet exists
N=$(find "$OUT/frames" -name 'frame_*.png' | wc -l | tr -d ' ')
if [ "$N" != "$FRAMES" ]; then
    echo "expected $FRAMES frames, fetched $N" >&2
    exit 1
fi
# The contact-sheet job has one task, index 0.
test -s "$OUT/sheet/0/sheet.png"
cp "$OUT/sheet/0/sheet.png" "$OUT/contact-sheet.png"
echo
echo "$N frames in $OUT/frames/<frame>/frames/frame_<frame>.png"
echo "contact sheet: $OUT/contact-sheet.png"
