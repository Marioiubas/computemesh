#!/bin/sh
# Batch transcode with ffmpeg: generate a few clips, ship them to the workers
# as a job input, transcode one clip per task, collect the results and compare
# each one with its source (size, codecs, number of frames).
#
# Starts its own coordinator and two workers on 127.0.0.1 (state in a
# temporary directory, removed on exit). Needs ffmpeg and ffprobe; exits 0
# with a message if it can't find them.
#
# Usage: ./run.sh [clips]
#   CMESH=path/to/cmesh      binary to use (default: cmesh on PATH)
#   FFMPEG=path/to/ffmpeg    ffmpeg to use (default: ffmpeg on PATH)
#   FFPROBE=path/to/ffprobe  ffprobe to use (default: ffprobe on PATH)
#   PORT=18010               coordinator port
#   OUT=./transcode-out      where the new clips go (overwritten)
set -eu

CMESH=${CMESH:-cmesh}
CLIPS=${1:-4}
PORT=${PORT:-18010}
OUT=${OUT:-$PWD/transcode-out}
HERE=$(cd "$(dirname "$0")" && pwd)

FFMPEG=${FFMPEG:-ffmpeg}
FFPROBE=${FFPROBE:-ffprobe}
for tool in "$FFMPEG" "$FFPROBE"; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "skipping: '$tool' not found. Install ffmpeg, or set FFMPEG and FFPROBE to its programs."
        exit 0
    fi
done
# The workers run on this machine, so hand them the absolute path. On a real
# mesh each worker needs its own ffmpeg on PATH (see README.md).
FFMPEG=$(command -v "$FFMPEG")

WORK=$(mktemp -d "${TMPDIR:-/tmp}/cmesh-ffmpeg.XXXXXX")
PIDS=""

cleanup() {
    for p in $PIDS; do kill "$p" 2>/dev/null || true; done
    wait 2>/dev/null || true
    rm -rf "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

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
    "$CMESH" worker -n "media-$w" --slots 2 --state-dir "$WORK/worker-$w" \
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
echo "using $("$FFMPEG" -version | sed -n '1s/ Copyright.*//p') at $FFMPEG"

# ---- the clips: test pattern plus a tone, 1 to 3 seconds long, generated
# here (no video files in the repo). The space in the names is deliberate.
mkdir "$WORK/clips"
n=1
while [ "$n" -le "$CLIPS" ]; do
    "$FFMPEG" -hide_banner -loglevel error -nostdin \
        -f lavfi -i "testsrc=size=640x360:rate=24" \
        -f lavfi -i "sine=frequency=$((220 * n)):sample_rate=48000" \
        -t "$(((n - 1) % 3 + 1))" -c:v mjpeg -q:v 3 -pix_fmt yuvj420p \
        -c:a pcm_s16le "$WORK/clips/take $n.mov"
    n=$((n + 1))
done
echo "generated $CLIPS clips (640x360, Motion JPEG + PCM)"

# ---- one clip per task. The folder is uploaded once; transcode.sh picks clip
# number {i} from it. --cpus 2 reserves two slots per task, and ffmpeg gets
# the same number of threads ($CMESH_CPUS).
JOB=$("$CMESH" submit --name transcode -r "1:$CLIPS" --cpus 2 --timeout 300 \
    --env "FFMPEG=$FFMPEG" --input "$WORK/clips" --input "$HERE/transcode.sh" \
    --collect 'out/*.mp4' -- 'sh transcode.sh {i}' |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
echo "submitted transcode job $JOB ($CLIPS clips)"

echo
if ! "$CMESH" wait "$JOB" >"$WORK/wait.log" 2>&1; then
    "$CMESH" job "$JOB" --failed --output >&2
    exit 1
fi
tr '\r' '\n' <"$WORK/wait.log" | grep '^job ' | sed 's/^/  /'
"$CMESH" job "$JOB" | grep '^ *task ' | sed 's/^ */  /'

rm -rf "$OUT"
"$CMESH" fetch "$JOB" --out "$OUT" | sed 's/^/  /'

# ---- check every clip against its source
probe() { # file, stream (v or a), field
    "$FFPROBE" -v error -count_frames -select_streams "$2:0" \
        -show_entries "stream=$3" -of default=noprint_wrappers=1:nokey=1 "$1"
}
echo
n=0
for new in "$OUT"/*/out/*.mp4; do
    name=$(basename "$new" .mp4)
    old="$WORK/clips/$name.mov"
    frames=$(probe "$new" v nb_read_frames)
    got="$(probe "$new" v width)x$(probe "$new" v height) $(probe "$new" v codec_name)+$(probe "$new" a codec_name) $frames frames"
    want="320x180 mpeg4+aac $(probe "$old" v nb_read_frames) frames"
    if [ "$got" != "$want" ]; then
        echo "$name.mp4: expected $want, got $got" >&2
        exit 1
    fi
    echo "  $name.mp4: $got"
    n=$((n + 1))
done
if [ "$n" != "$CLIPS" ]; then
    echo "expected $CLIPS clips, fetched $n" >&2
    exit 1
fi
echo
echo "$n clips in $OUT/<clip number>/out/<name>.mp4"
