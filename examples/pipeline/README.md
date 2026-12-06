# Pipeline: render, then encode

Two stages, both submitted up front, no outer script waiting between them:

```sh
R=$(cmesh submit --name render -r 1:8 --collect 'frames/*' -- \
      'mkdir -p frames && echo "frame {i} of job {job}" > frames/frame_{i}.txt' |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
cmesh submit --name encode --inputs-from "$R" --collect video.txt --wait -- \
      "cat deps/$R/*/frames/frame_*.txt | sort -t' ' -k2,2n > video.txt"
```

The encode job is accepted at once but none of its tasks is scheduled until
every render task has succeeded (`cmesh job` shows `waiting for job 1 (3/8
tasks done)`). Then each of its tasks runs in a workspace that holds every
render output at `deps/<render job>/<frame>/<path>`. Nothing is copied on
the coordinator to do this: the encode job's input manifest points at the
blobs the render job already published.

If a render task fails for good (or the render job is cancelled), the encode
job is cancelled with the reason, and so is anything that depends on it;
`cmesh wait` exits with status 2. `--after JOB` gives the ordering without
the files.

## Run it

`run.sh` starts a throw-away local mesh (coordinator on `127.0.0.1:17980`,
two workers with 2 slots each, all state in a temporary directory), submits
both stages plus a failing job with a dependent, fetches the encoded result
and checks it holds every frame.

```bash
cargo build --release
CMESH=../../target/release/cmesh ./run.sh        # 8 frames; ./run.sh 50 for more
```

```text
local mesh up: coordinator 127.0.0.1:17980, 2 workers x 2 slots
submitted render job 1 (8 frames)
submitted encode job 2 (--inputs-from 1)
  job 2 "encode": 0 succeeded, 0 failed, 0 running, 1 pending of 1 (running for 11ms)
    depends on job 1
    waiting for job 1 (0/8 tasks done)
    task 0      pending    failures 0  exit -           -

  job 2 "encode": 1 succeeded, 0 failed, 0 running, 0 pending of 1 (finished in 898ms)
  fetched 1 files (…) from 1 task(s) into ./pipeline-out
  ./pipeline-out/0/video.txt holds all 8 frames in order:
    frame 1 of job 1
    frame 2 of job 1
    frame 3 of job 1

job 4 (--after 3, which failed): cmesh wait exited 2
  cancelled: dependency job 3 failed (1 of 1 tasks failed)
```

Needs a coordinator that announces the `dependencies` feature; the CLI
refuses `--after` / `--inputs-from` against an older one (it would run the
dependent job immediately).
