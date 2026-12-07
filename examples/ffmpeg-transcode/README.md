# Transcode three generated clips

Run the example from the repository root on a Unix-like host with `cmesh`,
`ffmpeg` and `ffprobe` on PATH:

```sh
examples/ffmpeg-transcode/run.sh
```

The script runs a coordinator and two workers on loopback. It generates
three five-frame FFV1 inputs with FFmpeg's `testsrc` filter, ships them
with `--input clips`, and submits one transcode per clip. The workers
collect only `results/*.mp4`; after fetching, `ffprobe` checks that each
video decodes to five frames with the expected resolution and MPEG-4
codec. No input media is checked into the repository.

Set `CMESH=./target/debug/cmesh` to use a local build, `PORT` to select
another loopback port, or `OUT` to choose a new output directory. The
default output is `./transcode-out`; the script refuses to overwrite it.
The mesh and intermediate clips are removed when the script exits. If
either media utility is absent, it prints a skip and exits successfully.

## Use an existing mesh

If the coordinator and workers are already running, set the coordinator
address, fingerprint and admin token as in the
[quick start](../../README.md#quick-start). Install FFmpeg on every worker
that may run these tasks. Run these commands in a fresh local directory:

```sh
mkdir clips
for i in 1 2 3; do
  width=$((80 + 16 * i))
  ffmpeg -hide_banner -loglevel error -filter_threads 1 -f lavfi \
    -i "testsrc=size=${width}x64:rate=5" -frames:v 5 -an \
    -pix_fmt yuv420p -c:v ffv1 -threads 1 "clips/clip_$i.mkv"
done
cmesh submit --name ffmpeg-transcode --input clips --collect 'results/*.mp4' \
  -r 1:3 --timeout 30 --wait -- \
  'mkdir -p results && ffmpeg -hide_banner -loglevel error -nostdin -i clips/clip_{i}.mkv -an -c:v mpeg4 -threads 1 -q:v 5 -y results/clip_{i}.mp4'
# Replace the example ID 1 with the job ID printed above.
cmesh fetch 1 --out transcode-out
ffprobe -v error -select_streams v:0 -count_frames \
  -show_entries stream=codec_name,width,height,nb_read_frames \
  -of csv=p=0 transcode-out/1/results/clip_1.mp4
# mpeg4,96,64,5
```
