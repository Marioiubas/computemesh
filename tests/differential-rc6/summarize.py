#!/usr/bin/env python3
"""Summarise the bundles under OUT_DIR into OUT_DIR/SUMMARY.md and SUMMARY.json.

Every run is listed, whatever its status (success, failed, inconclusive)."""

import collections
import json
import os
import sys

out = sys.argv[1]
rows, summary = [], {}
for sc in sorted(os.listdir(out)):
    sdir = os.path.join(out, sc)
    if sc.startswith("_") or not os.path.isdir(sdir):
        continue
    runs = sorted((d for d in os.listdir(sdir) if d.startswith("run-")), key=lambda d: int(d[4:]))
    counts = collections.Counter()
    entries = []
    for d in runs:
        p = os.path.join(sdir, d, "observation.json")
        if not os.path.exists(p):
            counts["missing"] += 1
            continue
        o = json.load(open(p))
        v = o["volatile"]
        r = o["runs"][0]
        counts[v["run_status"]] += 1
        e = dict(run=d, status=v["run_status"], outcome=r["outcome"], properties=r["properties"],
                 measurements=r["measurements"], inconclusive=v.get("inconclusive_because", []),
                 scenario_sha256=o["scenario"]["sha256"])
        if "reading" in v:
            e["reading"] = v["reading"]
        if "wait" in v:
            e["wait"] = v["wait"]
        entries.append(e)
    summary[sc] = dict(counts=dict(counts), runs=entries,
                       system_revision=o["system"]["revision"] if entries else None,
                       harness_revision=o["harness"]["revision"] if entries else None)

json.dump(summary, open(os.path.join(out, "SUMMARY.json"), "w"), indent=1, sort_keys=True)
smoke = os.path.exists(os.path.join(out, "NOT-A-CANDIDATE.md"))
lines = ["# ComputeMesh 1.3.0-rc.6 differential observations" + (" — SMOKE, NOT A CANDIDATE BINARY" if smoke else ""), ""]
if smoke:
    lines += ["These runs used a local cargo build, not a checksummed candidate. They only show that the harness",
              "works against rc.6 code; they are not evidence about the release candidate.", ""]
lines += [
         "| Scenario | success | inconclusive | failed |", "|---|---|---|---|"]
for sc, s in summary.items():
    c = s["counts"]
    lines.append(f"| `{sc}` | {c.get('success', 0)} | {c.get('inconclusive', 0)} | {c.get('failed', 0)} |")
for sc, s in summary.items():
    lines += ["", f"## `{sc}`", ""]
    for e in s["runs"]:
        props = ", ".join(f"{k}={v}" for k, v in sorted(e["properties"].items()))
        meas = ", ".join(f"{k}={v}" for k, v in sorted(e["measurements"].items()))
        lines.append(f"- **{e['run']}** {e['status']}: outcome `{e['outcome']}`; {props}; {meas}")
        if "wait" in e:
            lines.append(f"  - `cmesh wait` exit {e['wait']['exit']} (json-output.md: {e['wait']['expected_by_json_output_md']})")
        for why in e["inconclusive"]:
            lines.append(f"  - inconclusive: {why}")
open(os.path.join(out, "SUMMARY.md"), "w").write("\n".join(lines) + "\n")
print("\n".join(lines))
