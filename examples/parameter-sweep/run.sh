#!/bin/sh
# Grid search over two hyper-parameters, one task per grid point.
#
# The task index {i} is decoded into (learning rate, batch size) inside the
# command itself, so workers need nothing but /bin/sh and awk. The "training"
# is a stand-in: a deterministic loss surface with a minimum at lr=0.01,
# batch=32, plus a little seed-dependent noise. Replace the awk program with
# your real `python train.py --lr "$lr" --batch "$bs"`.
#
# Requires CMESH_COORDINATOR, CMESH_FINGERPRINT and CMESH_ADMIN_TOKEN (printed
# by `cmesh coordinator`). Usage: ./run.sh
set -eu

CMESH=${CMESH:-cmesh}
LRS="0.0003 0.001 0.003 0.01 0.03 0.1"
BATCHES="8 16 32 64 128"
N_LR=6
N_BS=5
TASKS=$((N_LR * N_BS))

# {i} runs 0..TASKS-1: lr = LRS[i % N_LR], batch = BATCHES[i / N_LR].
# $CMESH_ATTEMPT is set by the worker (1 on the first try).
TASK="i={i}; set -- $LRS; shift \$((i % $N_LR)); lr=\$1;
set -- $BATCHES; shift \$((i / $N_LR)); bs=\$1;
awk -v lr=\$lr -v bs=\$bs -v seed={i} 'BEGIN { srand(seed);
  a = log(lr) / log(10) + 2; b = log(bs) / log(2) - 5;
  printf \"RESULT lr=%s batch=%s loss=%.4f\\n\", lr, bs, a*a + b*b/4 + rand()/100 }';
echo \"attempt \$CMESH_ATTEMPT on \$(hostname)\" >&2"

# --cpus 2 and --mem 256: each grid point reserves 2 slots and 256 MiB on the
# worker that runs it, so a 16 GB / 8-slot machine runs at most 4 at once.
ID=$($CMESH submit --name sweep -r "0:$((TASKS - 1))" --cpus 2 --mem 256 --attempts 3 -- "$TASK" |
    sed -n 's/^submitted job \([0-9]*\).*/\1/p')
echo "submitted job $ID: $TASKS grid points"

$CMESH wait "$ID"

echo "best 5 of $TASKS:"
$CMESH job "$ID" --output --limit "$TASKS" |
    awk '$1 == "RESULT" { sub(/^loss=/, "", $4); print $4, $2, $3 }' |
    sort -n | head -5 |
    awk '{ printf "  loss %s  %s %s\n", $1, $2, $3 }'
