#!/bin/sh
# Transcode three generated clips on a temporary two-worker loopback mesh.
set -eu

if ! command -v ffmpeg >/dev/null || ! command -v ffprobe >/dev/null; then
    echo 'Skipping: install ffmpeg and ffprobe to run the transcode example.'
    exit 0
fi

CMESH=${CMESH:-cmesh}
case $CMESH in
    /*) ;;
    */*) CMESH="$PWD/$CMESH" ;;
esac
command -v "$CMESH" >/dev/null
PORT=${PORT:-17980}
OUT=${OUT:-$PWD/transcode-out}
case $OUT in /*) ;; *) OUT="$PWD/$OUT" ;; esac
if [ -e "$OUT" ] || [ -L "$OUT" ]; then
    echo "Output already exists: $OUT (choose a new OUT directory)." >&2
    exit 1
fi

WORK=$(mktemp -d "${TMPDIR:-/tmp}/cmesh-transcode.XXXXXX")
PIDS=
cleanup() {
    for p in $PIDS; do kill "$p" 2>/dev/null || true; done
    wait 2>/dev/null || true
    rm -rf "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"$CMESH" coordinator -l "127.0.0.1:$PORT" --state-dir "$WORK/coordinator" \
     >"$WORK/coordinator.log" 2>&1 &
coordinator=$!
PIDS="$coordinator"
i=0
until grep -q 'admin token:' "$WORK/coordinator.log"; do
    i=$((i + 1))
    if ! kill -0 "$coordinator" 2>/dev/null || [ "$i" -gt 100 ]; then
        echo "Coordinator did not start on loopback port $PORT." >&2
        exit 1
    fi
    sleep 0.1
done
field() { sed -n "s/^  $1: *//p" "$WORK/coordinator.log" | head -n 1; }
CMESH_COORDINATOR=127.0.0.1:$PORT
CMESH_FINGERPRINT=$(field fingerprint)
CMESH_ADMIN_TOKEN=$(field 'admin token')
CMESH_WORKER_TOKEN=$(field 'worker token')
export CMESH_COORDINATOR CMESH_FINGERPRINT CMESH_ADMIN_TOKEN CMESH_WORKER_TOKEN

for w in 1 2; do
    "$CMESH" worker -n "transcode-$w" --slots 1 --state-dir "$WORK/worker-$w" \
         >"$WORK/worker-$w.log" 2>&1 &
    PIDS="$PIDS $!"
done
i=0
until [ "$("$CMESH" status | sed -n 's/^WORKERS *\([0-9]*\).*/\1/p')" = 2 ]; do
    i=$((i + 1))
    if [ "$i" -gt 100 ]; then
        echo 'The two local workers did not register.' >&2
        exit 1
    fi
    sleep 0.1
done

cd "$WORK"
mkdir clips
for i in 1 2 3; do
    width=$((80 + 16 * i))
    ffmpeg -hide_banner -loglevel error -filter_threads 1 -f lavfi \
         -i "testsrc=size=${width}x64:rate=5" -frames:v 5 -an \
         -pix_fmt yuv420p -c:v ffv1 -threads 1 "clips/clip_$i.mkv"
done

task='mkdir -p results && ffmpeg -hide_banner -loglevel error -nostdin -i clips/clip_{i}.mkv -an -c:v mpeg4 -threads 1 -q:v 5 -y results/clip_{i}.mp4'
"$CMESH" submit --name ffmpeg-transcode --input clips --collect 'results/*.mp4' \
     -r 1:3 --timeout 30 --wait -- "$task" >submit.out
job=$(sed -n 's/^submitted job \([0-9]*\).*/\1/p' submit.out)
test -n "$job"
"$CMESH" fetch "$job" --out "$OUT"

for i in 1 2 3; do
    width=$((80 + 16 * i))
    clip="$OUT/$i/results/clip_$i.mp4"
    stream=$(ffprobe -v error -select_streams v:0 -count_frames \
         -show_entries stream=codec_name,width,height,nb_read_frames -of csv=p=0 "$clip")
    if [ "$stream" != "mpeg4,$width,64,5" ]; then
        echo "Unexpected media properties for clip $i: $stream" >&2
        exit 1
    fi
done
echo "Verified 3 MPEG-4 clips (5 frames each) under $OUT"
