#!/usr/bin/env python3
"""Recomputes the paper's main numbers from the raw results. Needs only Python; no Docker."""
import collections
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent / "results"
load = lambda pattern: [json.loads(line) for f in sorted(HERE.glob(pattern)) for line in open(f)]
bad = 0


def check(what, got, paper):
    global bad
    bad += got != paper
    print("ok   " if got == paper else "DIFF ", what, "|", got, "" if got == paper else f"| paper: {paper}")


tables = load("random-tables/risk-?.jsonl")
asked = [q for t in tables for q in t["questions"]]
check("random tables", len(tables), 60)
check("files", sum(t["files"] for t in tables), 198)
check("predictions", len(asked), 28850)
for reader, paper in {"py": (116, 116, 0), "duck": (0, 0, 0), "rust-release": (1330, 1330, 43), "rust-main": (289, 289, 0), "rust-fixed": (0, 0, 0)}.items():
    q = [x for x in asked if x["reader"] == reader]
    failed = [x for x in q if x["outcome"] != "ok"]
    check(f"{reader}: failed, caught, false alarms", (len(failed), sum(x["risk"] for x in failed), sum(x["risk"] and x["outcome"] == "ok" for x in q)), paper)
check("silent failures", sum(x["outcome"] == "wrong rows" for x in asked), 1272)
check("false alarms of the simple policy", sum(x["naive"] and x["outcome"] == "ok" for x in asked), 20460)

btc = load("bitcoin/btc-check-all.jsonl")
check("Bitcoin: failures by reader", dict(collections.Counter(x["reader"] for x in btc if x["outcome"] != "ok")), {"py": 10, "rust-release": 30, "rust-main": 30})
check("Bitcoin: wrong predictions", sum(x["risk"] != (x["outcome"] != "ok") for x in btc), 0)
whole = [x for x in load("bitcoin/btc-repair-*.jsonl") if x["step"] == "table"]
check("Bitcoin repair: files, total, wrong after", {(x["files"], x["total"], x["wrong_after"]) for x in whole}, {(255, 400, 0)})
check("Bitcoin repair: share of bytes", {round(100 * x["bytes"] / x["bytes_total"]) for x in whole}, {52})

found = load("cause-finder/explanations.jsonl")
groups = [g for x in found for g in x["diagnosis"]["groups"]]
check("explained: tables, failures, file groups, confirmed", (len({x["seed"] for x in found}), len(found), len(groups), sum(bool(g["cause"]) for g in groups)), (41, 320, 367, 367))
joined = load("joined-filters/final-*.jsonl")
asked = [q for t in joined for q in t["questions"] if q["kind"] != "single"]
failed = [q for q in asked if q["outcome"] != "ok"]
check("joined filters: tables, answers, failures", (len(joined), len(asked), len(failed)), (120, 18512, 2374))
check("joined filters: missed, false alarms", (sum(not q["risk"] for q in failed), sum(q["risk"] and q["outcome"] == "ok" for q in asked)), (0, 499))
repairs = [x for t in joined for x in t["repairs"]]
check("joined filters: repairs tried, worked", (len(repairs), sum(x["after"] == "ok" and x["same_rows"] for x in repairs)), (179, 179))
model = load("reference-check/model.jsonl")
check("Java against rows computed without Iceberg: tables, same", (len(model), sum(x["same"] for x in model)), (60, 60))

raise SystemExit(f"{bad} numbers differ" if bad else print("All numbers match the paper."))
