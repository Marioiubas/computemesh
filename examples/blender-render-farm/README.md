# Blender render farm

Render an animation across every machine that has Blender, then assemble
the frames into a contact sheet, with no shared filesystem: the `.blend` goes
out as a job input, the PNGs come back as collected outputs.

```sh
R=$(cmesh submit --name render -r 1:8 --cpus 2 \
      --input scene.blend --collect 'frames/*.png' -- \
      'blender -b scene.blend -t "$CMESH_CPUS" -o //frames/frame_#### -F PNG -f {i}' |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
cmesh submit --name contact-sheet --inputs-from "$R" \
      --input sheet.py --collect sheet.png --wait -- \
      "blender -b --factory-startup --python sheet.py -- deps/$R sheet.png"
cmesh fetch "$R" --out frames      # frames/<frame>/frames/frame_<frame>.png
```

- `--input scene.blend` uploads the file once (content-addressed, so a
  resubmit of the same scene uploads nothing) and places it in every task's
  fresh workspace. `//frames/` is relative to the `.blend`, so the frames land
  in the workspace too, where `--collect 'frames/*.png'` picks them up.
- `--cpus 2` reserves two slots per task, and Blender's `-t "$CMESH_CPUS"`
  renders with that many threads, so a worker with `--slots 8` renders four
  frames at a time without oversubscribing its cores.
- The contact-sheet job is accepted at once but only scheduled when every
  frame has succeeded; it then sees them at
  `deps/<render job>/<frame>/frames/frame_<frame>.png`. `sheet.py` tiles them
  with Blender's own image API, so the worker needs nothing besides Blender
  (no ffmpeg, no PIL). If a frame fails for good, the sheet job is cancelled.

The files:

| file | what it does |
| --- | --- |
| `scene.py` | builds a small procedural scene (a gold monkey and a ring of shapes, a camera that orbits once over the frame range; Cycles on the CPU, 320x180, 32 samples) and saves it as a `.blend`. Nothing binary is checked in. |
| `sheet.py` | tiles all PNGs under a directory into one contact sheet |
| `run.sh` | the whole thing on a throw-away local mesh |

## Run it

`run.sh` starts a local mesh (coordinator on `127.0.0.1:17990`, two workers
with 4 slots each, all state in a temporary directory), generates
`scene.blend` with `scene.py`, submits both jobs, fetches the frames and the
sheet into `OUT` and checks every frame came back.

```bash
cargo build --release
CMESH=../../target/release/cmesh ./run.sh        # 8 frames; ./run.sh 24 for more
```

It needs Blender: `blender` on `PATH`, or `BLENDER=/path/to/blender`
(on macOS, e.g. `/Applications/Blender.app/Contents/MacOS/Blender`). Without
one it prints a message and exits 0. Environment: `CMESH` (binary),
`BLENDER`, `PORT` (default 17990), `OUT` (default `./render-farm-out`,
replaced on every run).

```text
local mesh up: coordinator 127.0.0.1:17990, 2 workers x 4 slots
using Blender 5.3.0 at /opt/homebrew/bin/blender
scene.blend: 8 frames, 320x180, CYCLES 32 samples
…
submitted render job 1 (8 frames)
…
submitted contact-sheet job 2 (--inputs-from 1)

  job 1 "render": 8 succeeded, 0 failed, 0 running, 0 pending of 8 (finished in 4.5s)
  job 2 "contact-sheet": 1 succeeded, 0 failed, 0 running, 0 pending of 1 (finished in 5.3s)
  task 1      succeeded  failures 0  exit 0        2.3s  farm-2
  task 2      succeeded  failures 0  exit 0        2.4s  farm-1
  …
  fetched 8 files (768.6 KiB) from 8 task(s) into ./render-farm-out/frames
  fetched 1 files (642.1 KiB) from 1 task(s) into ./render-farm-out/sheet

8 frames in ./render-farm-out/frames/<frame>/frames/frame_<frame>.png
contact sheet: ./render-farm-out/contact-sheet.png
```

(Timings from an M-series laptop; each frame is about 2 s of Cycles on
2 threads.)

## On a real mesh

Every worker that may get a frame needs Blender on its `PATH` (the task runs
`blender` through `sh -c` with the worker's environment). Tag those machines
and require the tag, so machines without Blender never get a frame:

```bash
# on each render machine
cmesh worker --tag blender            # with CMESH_COORDINATOR / CMESH_FINGERPRINT / CMESH_WORKER_TOKEN set

# where you submit from (the values `cmesh coordinator` printed)
export CMESH_COORDINATOR=192.168.1.10:7878 CMESH_FINGERPRINT=sha256:d3a6… CMESH_ADMIN_TOKEN=a_<admin-token>

blender -b --factory-startup --python scene.py -- scene.blend 120   # or use your own .blend
R=$(cmesh submit --name render -r 1:120 --cpus 4 --require blender --timeout 1800 \
      --input scene.blend --collect 'frames/*.png' -- \
      'blender -b scene.blend -t "$CMESH_CPUS" -o //frames/frame_#### -F PNG -f {i}' |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
cmesh submit --name contact-sheet --require blender --inputs-from "$R" \
      --input sheet.py --collect sheet.png -- \
      "blender -b --factory-startup --python sheet.py -- deps/$R sheet.png"
cmesh wait "$R"
cmesh fetch "$R" --out frames
```

A scene with textures or linked libraries: pack them into the `.blend`
(File > External Data > Pack Resources) or ship the folder, e.g.
`--input ./textures:textures`, keeping the paths the `.blend` expects
relative (`//textures/…`). If a worker's Blender lives elsewhere, put it on
that worker's `PATH` before starting `cmesh worker`; the command template is
the same for every task. Blender sometimes exits 0 after a failed render;
`run.sh` adds `&& test -s frames/frame_$(printf %04d {i}).png` so such a
task fails (and is retried) instead of succeeding with no frame.
