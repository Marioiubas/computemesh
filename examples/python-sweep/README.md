# Python hyperparameter sweep

Train one model per grid point across the mesh, collect each result as a
JSON file, then rank them in a final job that starts once every grid point
has succeeded:

```sh
S=$(cmesh submit --name sweep -r 0:23 --input train.py --collect 'results/*.json' -- \
      'python3 train.py --index {i} --out results/result_{i}.json' |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
cmesh submit --name rank --inputs-from "$S" --input rank.py \
      --collect leaderboard.txt --collect best.json --wait -- \
      "python3 rank.py deps/$S --expect 24"
```

- `train.py` is a real (if small) training script, stdlib only: logistic
  regression with mini-batch gradient descent on a synthetic dataset that
  every task regenerates from a fixed seed. Its grid is learning rate x L2
  penalty x batch size (4 x 3 x 2 = 24 points); `--index i` picks point `i`
  (`python3 train.py --list` prints them). It writes validation loss and
  accuracy, training accuracy, the run time, the host and `$CMESH_ATTEMPT` to
  `results/result_<i>.json`.
- `--input train.py` uploads the script once and places it in every task's
  fresh workspace; `--collect 'results/*.json'` brings each result back.
- The rank job is accepted at once but only scheduled when all 24 tasks
  succeeded. It then sees the results at
  `deps/<sweep job>/<index>/results/result_<index>.json`, sorts them by
  validation loss and writes `leaderboard.txt` and `best.json`. If a grid
  point fails for good (after `--attempts`, default 3), the rank job is
  cancelled with the reason and `cmesh wait` exits 2.

To sweep your own model, keep the shape: a script that maps `--index` to its
parameters and writes one result file, and a ranking step that reads
`deps/<job>/*/…`. `--after <job>` instead of `--inputs-from` gives the
ordering without staging the files.

## Run it

`run.sh` starts a throw-away local mesh (coordinator on `127.0.0.1:18000`,
two workers with 2 slots each, all state in a temporary directory), submits
both jobs, fetches every result and the leaderboard into `OUT` and checks
there is one result per grid point.

```bash
cargo build --release
CMESH=../../target/release/cmesh ./run.sh
```

Environment: `CMESH` (binary), `PYTHON` (interpreter the tasks run, default
`python3`), `PORT` (default 18000), `OUT` (default `./sweep-out`, replaced on
every run).

```text
local mesh up: coordinator 127.0.0.1:18000, 2 workers x 2 slots
…
submitted sweep job 1 (24 grid points)
…
submitted rank job 2 (--inputs-from 1)

  job 1 "sweep": 24 succeeded, 0 failed, 0 running, 0 pending of 24 (finished in 1.5s)
  job 2 "rank": 1 succeeded, 0 failed, 0 running, 0 pending of 1 (finished in 1.8s)
  fetched 24 files (7.9 KiB) from 24 task(s) into ./sweep-out/results
  fetched 2 files (1.6 KiB) from 1 task(s) into ./sweep-out/rank

  24 runs ranked by validation loss (best first):
  rank  task      lr      l2  batch  val loss  val acc  train acc   secs  host
     1    15     0.3   0.001    128    0.2390    0.897      0.960   0.06  laptop.local
     2     6    0.03     0.0     16    0.2395    0.893      0.953   0.06  laptop.local
     3    13     0.3     0.0    128    0.2406    0.895      0.957   0.06  laptop.local
  …
  worst: task 5 {'lr': 0.003, 'l2': 0.03, 'batch': 128, 'epochs': 150} val loss 0.5486
  best:  task 15 lr=0.3 l2=0.001 batch=128: val loss 0.2390, accuracy 0.897

results: ./sweep-out/results/<index>/results/result_<index>.json; best: ./sweep-out/best.json
```

The numbers are deterministic (fixed data and per-task shuffle seeds), so
every run ranks the same way.

## On a real mesh

Workers need `python3` on their `PATH`; nothing else is installed or shared.
With the values `cmesh coordinator` printed:

```bash
export CMESH_COORDINATOR=192.168.1.10:7878 CMESH_FINGERPRINT=sha256:d3a6… CMESH_ADMIN_TOKEN=a_<admin-token>

S=$(cmesh submit --name sweep -r 0:23 --timeout 300 \
      --input train.py --collect 'results/*.json' -- \
      'python3 train.py --index {i} --out results/result_{i}.json' |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
R=$(cmesh submit --name rank --inputs-from "$S" --input rank.py \
      --collect leaderboard.txt --collect best.json -- \
      "python3 rank.py deps/$S --expect 24" |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
cmesh wait "$R"
cmesh fetch "$R" --out rank && cat rank/0/leaderboard.txt
cmesh fetch "$S" --out results      # every grid point's JSON
```

For heavier models, reserve resources per task: `--cpus 4` (and use
`$CMESH_CPUS` for the thread count), `--mem 8000`, or `--gpus 1 --vram 16000`
(the task then sees only its GPU via `CUDA_VISIBLE_DEVICES`). Ship a data
directory with `--input ./data:data`; it is uploaded once and cached on each
worker.
