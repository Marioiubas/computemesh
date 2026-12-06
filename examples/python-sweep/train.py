#!/usr/bin/env python3
"""Train one logistic-regression model of a hyperparameter grid. Stdlib only.

Every task builds the same synthetic dataset (fixed seed), so the only thing
that differs between tasks is the grid point picked by --index:

    learning rate x L2 penalty x batch size  (see GRID below)

It trains with mini-batch gradient descent, scores the held-out split and
writes one JSON record to --out.

    python3 train.py --index 7 --out results/result_7.json
    python3 train.py --list          # print the grid and exit
"""
import argparse
import itertools
import json
import math
import os
import platform
import random
import time

GRID = {
    "lr": [0.003, 0.03, 0.3, 1.0],
    "l2": [0.0, 0.001, 0.03],
    "batch": [16, 128],
}
POINTS = list(itertools.product(GRID["lr"], GRID["l2"], GRID["batch"]))
EPOCHS = 150


def dataset(n=2400, d=20, informative=6, noise=1.0, seed=1234):
    """Linearly separable-ish data: `informative` real features, the rest noise."""
    rng = random.Random(seed)
    w_true = [rng.uniform(-2, 2) if j < informative else 0.0 for j in range(d)]
    rows = []
    for _ in range(n):
        x = [rng.gauss(0, 1) for _ in range(d)]
        z = sum(a * b for a, b in zip(w_true, x)) + rng.gauss(0, noise)
        rows.append((x, 1 if z > 0 else 0))
    cut = n * 3 // 4
    # Few training rows for many features: L2 has something to do.
    return rows[:cut // 6], rows[cut:]


def sigmoid(z):
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-z))
    e = math.exp(z)
    return e / (1.0 + e)


def evaluate(w, b, rows):
    loss = correct = 0
    for x, y in rows:
        p = min(max(sigmoid(sum(a * c for a, c in zip(w, x)) + b), 1e-12), 1 - 1e-12)
        loss -= y * math.log(p) + (1 - y) * math.log(1 - p)
        correct += (p >= 0.5) == (y == 1)
    return loss / len(rows), correct / len(rows)


def train(rows, lr, l2, batch, epochs, seed):
    rng = random.Random(seed)
    d = len(rows[0][0])
    w, b = [0.0] * d, 0.0
    rows = list(rows)
    for _ in range(epochs):
        rng.shuffle(rows)
        for start in range(0, len(rows), batch):
            chunk = rows[start:start + batch]
            gw, gb = [0.0] * d, 0.0
            for x, y in chunk:
                err = sigmoid(sum(a * c for a, c in zip(w, x)) + b) - y
                for j in range(d):
                    gw[j] += err * x[j]
                gb += err
            k = len(chunk)
            for j in range(d):
                w[j] -= lr * (gw[j] / k + l2 * w[j])
            b -= lr * gb / k
    return w, b


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--index", type=int, help="grid point, 0..%d" % (len(POINTS) - 1))
    ap.add_argument("--out", help="where to write the JSON result")
    ap.add_argument("--list", action="store_true", help="print the grid and exit")
    args = ap.parse_args()
    if args.list:
        for i, (lr, l2, batch) in enumerate(POINTS):
            print(f"{i:3d}  lr={lr:<6} l2={l2:<6} batch={batch}")
        return
    if args.index is None or args.out is None:
        ap.error("--index and --out are required")
    if not 0 <= args.index < len(POINTS):
        ap.error(f"--index must be in 0..{len(POINTS) - 1}")

    lr, l2, batch = POINTS[args.index]
    train_rows, val_rows = dataset()
    t0 = time.perf_counter()
    w, b = train(train_rows, lr, l2, batch, EPOCHS, seed=args.index)
    seconds = time.perf_counter() - t0
    train_loss, train_acc = evaluate(w, b, train_rows)
    val_loss, val_acc = evaluate(w, b, val_rows)

    result = {
        "index": args.index,
        "params": {"lr": lr, "l2": l2, "batch": batch, "epochs": EPOCHS},
        "train": {"loss": round(train_loss, 5), "accuracy": round(train_acc, 4), "rows": len(train_rows)},
        "val": {"loss": round(val_loss, 5), "accuracy": round(val_acc, 4), "rows": len(val_rows)},
        "seconds": round(seconds, 3),
        "host": platform.node(),
        "attempt": os.environ.get("CMESH_ATTEMPT"),
    }
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w") as f:
        json.dump(result, f, indent=2)
    print(f"[{args.index}] lr={lr} l2={l2} batch={batch}: "
          f"val loss {val_loss:.4f} acc {val_acc:.3f} ({seconds:.2f}s)")


if __name__ == "__main__":
    main()
