# Parameter sweep

A grid search over two hyper-parameters (6 learning rates x 5 batch sizes =
30 tasks), one task per grid point, then a ranking of the results.

* The task index `{i}` is decoded into `(lr, batch)` inside the command, so
  workers need nothing but `/bin/sh` and `awk`.
* The "training" is a stand-in: a deterministic loss surface with its
  minimum at `lr=0.01, batch=32` plus a little seed-dependent noise. Replace
  the `awk` program in `run.sh` with your real command, e.g.
  `python train.py --lr "$lr" --batch "$bs"`.
* Each grid point reserves `--cpus 2` slots and `--mem 256` MiB on the
  worker that runs it, and is retried up to `--attempts 3` times. The task
  prints `$CMESH_ATTEMPT` and the host name to stderr so you can see where
  and how often it ran (`cmesh job <id> --output`).
* The ranking reads each task's `RESULT …` line from its captured stdout,
  so no shared filesystem is needed.

## Run it

Start a coordinator and at least one worker (see the main
[README](../../README.md#quick-start)), then:

```bash
export CMESH_COORDINATOR=127.0.0.1:7878
export CMESH_FINGERPRINT=sha256:…    # printed by `cmesh coordinator`
export CMESH_ADMIN_TOKEN=a_…         # printed by `cmesh coordinator`

./run.sh
```

Set `CMESH=/path/to/cmesh` if `cmesh` is not on your `PATH`.

Output of a real run (one machine, two local workers with 4 and 6 slots):

```text
submitted job 5: 30 grid points
[##############################] 30/30 done, 0 running, 0 failed, 53ms
job 5 "sweep": 30 succeeded, 0 failed, 0 running, 0 pending of 30 (finished in 53ms)
best 5 of 30:
  loss 0.0035  lr=0.01 batch=32
  loss 0.2298  lr=0.03 batch=32
  loss 0.2521  lr=0.01 batch=16
  loss 0.2551  lr=0.01 batch=64
  loss 0.2834  lr=0.003 batch=32
```

## Adapting it

* More dimensions: extend the decoding (`i / (N_LR * N_BS)` for a third
  axis) and the `--range`.
* Real training writes checkpoints: write them to
  `runs/lr=$lr,batch=$bs/` on shared storage so a rerun overwrites the same
  directory instead of creating a second one (tasks are delivered
  at-least-once).
* GPU runs: start GPU workers with `--tag gpu` and add `--require gpu`.
