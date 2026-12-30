#!/usr/bin/env python3
"""What happens to predictions when Iceberg keeps no value counts? (Files written by the Rust test writer still have them.)
Usage: nocounts.py --start N --seeds K --out FILE"""
import argparse
import json
import random
import time

import risk
from risk import fuzz, server, inspect, truth_of, ask, outcome, files_at_risk

a = argparse.ArgumentParser()
a.add_argument("--start", type=int, required=True); a.add_argument("--seeds", type=int, default=5); a.add_argument("--out", required=True)
a = a.parse_args()
fuzz.WORK.mkdir(parents=True, exist_ok=True)
began, libs, rules = time.time(), server.Libraries(), json.loads(risk.RULES.read_text())
java = libs.java


def without_counts(**c):
    done = java(**c)
    if c["do"] == "create":
        java(do="sql", table=c["table"], sql="ALTER TABLE {table} SET TBLPROPERTIES ('write.metadata.metrics.default'='none')")
    return done


libs.java = without_counts
try:
    with open(a.out, "a") as log:
        for seed in range(a.start, a.start + a.seeds):
            described, _ = fuzz.execute(libs, "patient", fuzz.generate(seed))
            names, raw, rows = truth_of(libs, "patient", described)
            preds = list({p["sql"]: p for i in range(3) for p in fuzz.predicates(random.Random(i), described, names, raw)}.values())
            meta = inspect(libs, "patient")
            got = ask(libs, "patient", risk.READERS, names, preds)
            out = {"seed": seed, "counted_fields": sum(len(f["fields"]) for f in meta["files"]), "files": len(meta["files"]), "questions": []}
            for r in risk.READERS:
                for p, answer in zip(preds, got[r]):
                    out["questions"].append({"reader": r, "sql": p["sql"], "outcome": outcome(answer, rows, names, p),
                                             "risk": bool(files_at_risk(rules, r, meta, p["column"], p))})
            log.write(json.dumps(out) + "\n"); log.flush()
            bad = [q for q in out["questions"] if q["outcome"] != "ok"]
            print(seed, "failed", len(bad), "missed", sum(not q["risk"] for q in bad), f"{time.time() - began:.0f} s", flush=True)
finally:
    libs.close()
