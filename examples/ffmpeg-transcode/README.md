# Batch transcode with ffmpeg

Transcode a folder of clips across the mesh, one clip per task, with no
shared filesystem: the clips go out as a job input, the new files come back as
collected outputs.

```sh
N=$(ls clips | wc -l | tr -d ' ')
J=$(cmesh submit --name transcode -r "1:$N" --cpus 2 \
      --input clips --input transcode.sh --collect 'out/*.mp4' -- \
      'sh transcode.sh {i}' |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
cmesh wait "$J"
cmesh fetch "$J" --out transcoded      # transcoded/<clip number>/out/<name>.mp4
```

- `transcode.sh` is the work of one task: it takes clip number `{i}` from a
  sorted listing of `clips/`, so the files can have any name, and writes
  `out/<name>.mp4`. **The ffmpeg command is in there; edit it to change codec,
  size or quality.** It uses ffmpeg's own MPEG-4 and AAC encoders, which need
  no extra library; if your ffmpeg has x264, `-c:v libx264 -crf 20` usually
  gives better quality at the same size.
- `--input clips` uploads the folder once. Clips the coordinator already has
  are not uploaded again, so adding one clip and resubmitting sends one file.
- `--cpus 2` reserves two slots per task, and `transcode.sh` gives ffmpeg that
  many threads (`$CMESH_CPUS`).
- If ffmpeg fails on a clip, that task fails and is retried, up to
  `--attempts` (default 3); the other clips carry on.

## Run it

`run.sh` starts a throw-away local mesh (coordinator on `127.0.0.1:18010`, two
workers with 2 slots each, all state in a temporary directory). It generates a
few short clips with ffmpeg's `testsrc` and `sine` sources, so no video is
checked in, transcodes them, fetches the results into `OUT`, and uses `ffprobe`
to check each one's size and codecs, and that it has as many frames as its
source.

```bash
cargo build --release
CMESH=../../target/release/cmesh ./run.sh      # or ./run.sh 12 for 12 clips
```

Environment: `CMESH` (binary), `FFMPEG` and `FFPROBE` (default: from `PATH`),
`PORT` (default 18010), `OUT` (default `./transcode-out`, replaced on every
run). Without ffmpeg or ffprobe it says so and exits 0.

```text
local mesh up: coordinator 127.0.0.1:18010, 2 workers x 2 slots
using ffmpeg version 9.0 at /usr/local/bin/ffmpeg
generated 4 clips (640x360, Motion JPEG + PCM)
…
submitted transcode job 1 (4 clips)

  job 1 "transcode": 4 succeeded, 0 failed, 0 running, 0 pending of 4 (finished in 737ms)
  task 1      succeeded  failures 0  exit 0       414ms  media-1
  task 2      succeeded  failures 0  exit 0       444ms  media-2
  …
  fetched 4 files (256.2 KiB) from 4 task(s) into ./transcode-out

  take 1.mp4: 320x180 mpeg4+aac 24 frames
  take 2.mp4: 320x180 mpeg4+aac 48 frames
  …

4 clips in ./transcode-out/<clip number>/out/<name>.mp4
```

## On a real mesh

Every worker that may get a clip needs `ffmpeg` on its `PATH`. Tag those
machines and require the tag, so the others never get one:

```bash
# on each machine that has ffmpeg
cmesh worker --tag ffmpeg            # with CMESH_COORDINATOR / CMESH_FINGERPRINT / CMESH_WORKER_TOKEN set

# where you submit from (the values `cmesh coordinator` printed)
export CMESH_COORDINATOR=192.168.1.10:7878 CMESH_FINGERPRINT=sha256:d3a6… CMESH_ADMIN_TOKEN=a_<admin-token>

N=$(ls clips | wc -l | tr -d ' ')
J=$(cmesh submit --name transcode -r "1:$N" --cpus 4 --require ffmpeg --timeout 3600 \
      --input clips --input transcode.sh --collect 'out/*.mp4' -- \
      'sh transcode.sh {i}' |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
cmesh wait "$J"
cmesh fetch "$J" --out transcoded
```

After 1.4, `cmesh fetch "$J" --out transcoded --flatten` puts every file
directly in `transcoded/`.

**Large files:** `--input` places the whole folder in every task's workspace,
so each worker downloads all the clips, not only the ones it transcodes. That
is fine for a few gigabytes on a fast network. For more, submit one job per
clip, so that each clip only goes to the worker that needs it:

```bash
for f in clips/*; do
    cmesh submit --name "$(basename "$f")" --cpus 4 --require ffmpeg --timeout 3600 \
        --input "$f:clips/$(basename "$f")" --input transcode.sh \
        --collect 'out/*.mp4' -- 'sh transcode.sh 1'
done
```
