#!/usr/bin/env python3
"""Rank the results of a sweep. Stdlib only.

Reads every result JSON under DIR (for a job submitted with
--inputs-from <sweep job>, that is deps/<sweep job>/<task>/results/*.json),
sorts by validation loss and writes leaderboard.txt and best.json.

    python3 rank.py deps/1 [--expect 24]
"""
import argparse
import glob
import json
import os
import sys


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("--expect", type=int, help="fail unless exactly this many results are found")
    ap.add_argument("--top", type=int, default=10)
    args = ap.parse_args()

    results = []
    for path in glob.glob(os.path.join(args.dir, "**", "*.json"), recursive=True):
        with open(path) as f:
            results.append(json.load(f))
    if not results:
        sys.exit(f"no results under {args.dir}")
    if args.expect is not None and len(results) != args.expect:
        sys.exit(f"expected {args.expect} results, found {len(results)}")

    results.sort(key=lambda r: (r["val"]["loss"], -r["val"]["accuracy"]))
    lines = [f"{len(results)} runs ranked by validation loss (best first):",
             f"{'rank':>4}  {'task':>4}  {'lr':>6}  {'l2':>6}  {'batch':>5}  "
             f"{'val loss':>8}  {'val acc':>7}  {'train acc':>9}  {'secs':>5}  host"]
    for rank, r in enumerate(results[:args.top], 1):
        p = r["params"]
        lines.append(f"{rank:>4}  {r['index']:>4}  {p['lr']:>6}  {p['l2']:>6}  {p['batch']:>5}  "
                     f"{r['val']['loss']:>8.4f}  {r['val']['accuracy']:>7.3f}  "
                     f"{r['train']['accuracy']:>9.3f}  {r['seconds']:>5.2f}  {r['host']}")
    worst = results[-1]
    lines.append(f"worst: task {worst['index']} {worst['params']} val loss {worst['val']['loss']:.4f}")
    best = results[0]
    lines.append(f"best:  task {best['index']} lr={best['params']['lr']} l2={best['params']['l2']} "
                 f"batch={best['params']['batch']}: val loss {best['val']['loss']:.4f}, "
                 f"accuracy {best['val']['accuracy']:.3f}")
    text = "\n".join(lines) + "\n"

    with open("leaderboard.txt", "w") as f:
        f.write(text)
    with open("best.json", "w") as f:
        json.dump(best, f, indent=2)
    sys.stdout.write(text)


if __name__ == "__main__":
    main()
