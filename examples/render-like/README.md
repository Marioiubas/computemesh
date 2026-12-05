# Render-like portable workload

A frame-rendering job whose files travel with it: the "scene" is uploaded
as job inputs, every task renders one frame into its own workspace, the
frames come back as collected outputs and `cmesh fetch` downloads them. No
shared filesystem, and no Blender: the renderer is a small awk program
that is itself one of the inputs, so this runs on any Unix machine.

```text
scene/
  scene.txt     image size, animation length, ball size and bounce
  palette.txt   sky, ground and ball colours
  render.awk    the "renderer": writes one frame as a PPM (P3) image
```

Each task runs, in a fresh workspace that contains `scene/`:

```sh
mkdir -p frames && awk -v frame={i} -f scene/render.awk scene/scene.txt scene/palette.txt > frames/frame_{i}.ppm
```

with `--input scene --collect 'frames/*.ppm'`. The output is a pure
function of the inputs and the frame number, so a retried or duplicated
run (execution is at-least-once) writes the same bytes.

## Run it

`run.sh` does everything against a throw-away local mesh: it starts a
coordinator on `127.0.0.1:17979` and two workers (2 slots each, separate
caches) in a temporary directory, submits the job, submits it again
unchanged, fetches the frames of the first job, checks frame 1 against a
local render and stops the mesh.

```bash
cargo build --release
CMESH=../../target/release/cmesh ./run.sh        # 24 frames; ./run.sh 100 for more
```

`OUT=dir` changes where the frames go (default `./render-out`, overwritten),
`PORT=n` the coordinator port. Against your own mesh, run only the
`cmesh submit … --input scene --collect 'frames/*.ppm'` line from `run.sh`
and `cmesh fetch <job>`.

A real run (macOS, Apple M4; output paths shortened):

```console
$ CMESH=…/release/cmesh OUT=…/render-out ./run.sh
local mesh up: coordinator 127.0.0.1:17979, 2 workers x 2 slots

first submit (coordinator has never seen the scene):
  inputs sha256:3b506f3e…: uploaded 1.9 KiB, skipped 0 B already on the coordinator (deduplicated per whole file)
  job 1 "render-like": 24 succeeded, 0 failed, 0 running, 0 pending of 24 (finished in 1.3s)

second submit (same scene, unchanged):
  inputs sha256:3b506f3e…: uploaded 0 B, skipped 1.9 KiB already on the coordinator (deduplicated per whole file)
  job 2 "render-like": 24 succeeded, 0 failed, 0 running, 0 pending of 24 (finished in 546ms)

  fetched 24 files (3.3 MiB) from 24 task(s) into …/render-out
  ARTIFACT STORE  52 blobs, 3.3 MiB of 256.0 GiB used
    since start: uploaded 3.3 MiB in 52 new blob(s), downloaded 3.3 MiB; 0 data connection(s) open
  frame 1 matches a local render (142256 bytes)
  24 frames in …/render-out/<frame>/frames/frame_<frame>.ppm
```

What the numbers say:

* The second submit uploaded **0 bytes**: every input file was already on
  the coordinator.
* The second job's frames are identical to the first job's, so the workers
  found them already on the coordinator and sent nothing either: the store
  holds 52 blobs (3 scene files, the input manifest, 24 frames and 24
  per-task output manifests), not 100.
* "downloaded 3.3 MiB" is mostly the `fetch` (24 frames of about 140 KB);
  the two workers downloaded the 1.9 KiB scene once each.
* The first job took longer partly because its tasks waited for the
  workers to download and cache the scene; on a two-worker localhost mesh
  the times are dominated by per-task overhead, not by this tiny scene.

Open a frame with any image viewer that reads PPM (on macOS:
`sips -s format png render-out/12/frames/frame_12.ppm --out frame_12.png`).
