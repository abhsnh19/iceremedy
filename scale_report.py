"""Summarises scale.py output. Usage: scale_report.py scale.jsonl..."""
import json
import statistics
import sys

R = [json.loads(l) for f in sys.argv[1:] for l in open(f)]
print(len(R), "tables,", sum(r["files"] for r in R), "files,", round(sum(r["bytes"] for r in R) / 1e6), "MB; metadata scan, median s:",
      statistics.median(r["scan_seconds"] for r in R))
groups = {}
for r in R:
    for x in r["runs"]:
        groups.setdefault((x["reader"], x["scope"]), []).append((x["bytes"] / r["bytes"], x["files"], x, r["seed"]))
for key, xs in groups.items():
    share = [s for s, *_ in xs]
    failed = [x for _, _, x, _ in xs if any(v != 0 for v in x["wrong_before"])]
    fixed = [x for x in failed if all(v == 0 for v in x["wrong_after"]) and x["same_rows"]]
    print(f"{key[0]:13} {key[1]:22} tables {len(xs):2}  failed before {len(failed):2}  fixed {len(fixed):2}  "
          f"data rewritten: mean {statistics.mean(share):.0%}, median {statistics.median(share):.0%}, range {min(share):.0%}-{max(share):.0%}")
