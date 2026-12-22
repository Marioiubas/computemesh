#!/usr/bin/env python3
"""Summarise the bundles under OUT_DIR into OUT_DIR/SUMMARY.md. Every run is listed, whatever its status."""

import json
import os
import sys

out = sys.argv[1]
lines = ["# ComputeMesh 1.3.0 differential observations", ""]
for sc in sorted(os.listdir(out)):
    sdir = os.path.join(out, sc)
    if sc.startswith("_") or not os.path.isdir(sdir):
        continue
    lines += [f"## `{sc}`", ""]
    for d in sorted((d for d in os.listdir(sdir) if d.startswith("run-")), key=lambda d: int(d[4:])):
        p = os.path.join(sdir, d, "observation.json")
        if not os.path.exists(p):
            lines.append(f"- **{d}** missing: the harness wrote no observation")
            continue
        o = json.load(open(p))
        r, v = o["runs"][0], o["volatile"]
        show = lambda x: ", ".join(f"{k}={v}" for k, v in sorted(x.items()))
        lines.append(f"- **{d}** {v['run_status']}: outcome `{r['outcome']}`; {show(r['properties'])}; "
                     f"{show(r['measurements'])}")
        lines += [f"  - inconclusive: {why}" for why in v["inconclusive_because"]]
        lines += [f"  - {name}: {why}" for name, l in v.get("reasons", {}).items() for why in l[:3]]
    lines.append("")
open(os.path.join(out, "SUMMARY.md"), "w").write("\n".join(lines))
print("\n".join(lines))
