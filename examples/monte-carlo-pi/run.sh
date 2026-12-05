#!/bin/sh
# Estimate pi by Monte Carlo, split across the mesh.
#
# Each task throws SAMPLES random darts at the unit square with its own seed
# ({i}) and prints one line "PI_SAMPLE <hits> <samples>". Nothing is written
# to disk on the workers, so no shared filesystem is needed: the aggregation
# step reads every task's captured stdout back from the coordinator.
#
# Requires CMESH_COORDINATOR, CMESH_FINGERPRINT and CMESH_ADMIN_TOKEN (printed
# by `cmesh coordinator`). Usage: ./run.sh [tasks] [samples-per-task]
set -eu

CMESH=${CMESH:-cmesh}
TASKS=${1:-100}
SAMPLES=${2:-200000}

if [ "$TASKS" -gt 500 ]; then
    # `cmesh job --output` returns at most 500 tasks with their output.
    echo "use at most 500 tasks (output of larger jobs is paged)" >&2
    exit 1
fi

# Deterministic per task: a retry or a duplicate run (delivery is
# at-least-once) prints exactly the same line, so the result is idempotent.
TASK="awk -v seed={i} -v n=$SAMPLES 'BEGIN { srand(seed); h = 0;
  for (k = 0; k < n; k++) { x = rand(); y = rand(); if (x*x + y*y <= 1) h++ }
  print \"PI_SAMPLE\", h, n }'"

ID=$($CMESH submit --name monte-carlo-pi -r "1:$TASKS" --attempts 2 --timeout 120 -- "$TASK" |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
echo "submitted job $ID: $TASKS tasks x $SAMPLES samples"

$CMESH wait "$ID"

# Aggregate: sum hits and samples over every task's stdout tail.
$CMESH job "$ID" --output --limit "$TASKS" |
    awk '$1 == "PI_SAMPLE" { h += $2; n += $3; t++ }
         END {
           if (t == 0) { print "no results"; exit 1 }
           printf "pi ~= %.6f  (%d samples from %d tasks, error %+.6f)\n",
                  4 * h / n, n, t, 4 * h / n - 3.14159265358979
         }'
