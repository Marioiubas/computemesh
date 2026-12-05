# Monte Carlo estimate of pi

Splits a Monte Carlo estimate of pi into independent tasks, then combines
their results in a small aggregation step.

* Each task throws `SAMPLES` random points at the unit square using its task
  index as the random seed, and prints one line: `PI_SAMPLE <hits> <samples>`.
* The aggregation step reads every task's captured stdout back from the
  coordinator (`cmesh job <id> --output`), sums hits and samples, and prints
  `4 * hits / samples`.

Nothing is written to disk on the workers, so this works across machines
without a shared filesystem. It only needs `/bin/sh` and `awk` on each
worker.

The tasks are **idempotent**: the same seed always gives the same line, so
a retry or a duplicate run (delivery is at-least-once) cannot skew the
result.

## Run it

Start a coordinator and at least one worker (see the main
[README](../../README.md#quick-start)), then:

```bash
export CMESH_COORDINATOR=127.0.0.1:7878
export CMESH_FINGERPRINT=sha256:…    # printed by `cmesh coordinator`
export CMESH_ADMIN_TOKEN=a_…         # printed by `cmesh coordinator`

./run.sh              # 100 tasks x 200,000 samples
./run.sh 400 1000000  # 400 tasks x 1,000,000 samples
```

Set `CMESH=/path/to/cmesh` if `cmesh` is not on your `PATH`.

Output of a real run (one machine, two local workers with 4 and 6 slots):

```text
submitted job 4: 100 tasks x 200000 samples
[##############################] 100/100 done, 0 running, 0 failed, 544ms
job 4 "monte-carlo-pi": 100 succeeded, 0 failed, 0 running, 0 pending of 100 (finished in 544ms)
pi ~= 3.141496  (20000000 samples from 100 tasks, error -0.000097)
```

## Limits

`cmesh job --output` returns at most 500 tasks with their output, so the
script refuses more than 500 tasks. For bigger jobs, have each task write
`result_{i}.txt` to shared storage and aggregate from there.
