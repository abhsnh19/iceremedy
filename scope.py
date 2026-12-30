#!/usr/bin/env python3
"""Do the frozen rules also hold for filters on several columns and for partitioned tables?
Usage: scope.py --mode plain|key|column --start N --seeds K --out FILE

A joined filter is predicted to be at risk if any of its parts is, on any file. Nothing is learned here.
plain: unpartitioned; key: partitioned by bucket(3, id); column: partitioned by a data column that can be widened or renamed."""
import argparse
import json
import random
import time

import risk
from risk import fuzz, inspect, server, files_at_risk, truth_of, ask, outcome, repair, suspects

args = argparse.ArgumentParser()
args.add_argument("--mode", choices=["plain", "key", "column"], default="plain")
args.add_argument("--start", type=int, required=True)
args.add_argument("--seeds", type=int, default=5)
args.add_argument("--out", required=True)
args = args.parse_args()


def plan_for(seed):
    plan = fuzz.generate(seed)
    if args.mode != "plain":  # the Rust test writer cannot write partitioned tables
        for op in plan["ops"]:
            if op["op"] == "append":
                op["writer"] = "spark"
        if args.mode == "key":
            plan["partitioned_by"] = "bucket(3, id)"
        else:
            uid, name, kind = plan["initial"][0]
            plan["partitioned_by"] = name if kind not in ("float", "double") else f"bucket(3, id)"
            if kind not in ("float", "double"):
                plan["partitioned_by"] = f"truncate(50, {name})" if kind != "string" else name
            plan["ops"] = [o for o in plan["ops"] if not (o["op"] == "drop" and o.get("uid") == uid)]
            plan["source"] = name
    return plan


def joined(rng, singles):
    """Pairs and triples over different columns, half AND, half OR, and some nested."""
    by = {}
    for p in singles:
        by.setdefault(p["column"], []).append(p)
    out = []
    if len(by) < 2:
        return out
    for i in range(40):
        n = 3 if i % 4 == 3 and len(by) > 2 else 2
        parts = [rng.choice(by[c]) for c in rng.sample(sorted(by), n)]
        key = ("all", "any")[i % 2]
        if n == 3:
            parts = [parts[0], fuzz.combine({"all": "any", "any": "all"}[key], parts[1:])]
        out.append(fuzz.combine(key, parts))
    return list({p["sql"]: p for p in out}.values())


def at_risk(rules, reader, meta, p):
    return set().union(*[files_at_risk(rules, reader, meta, q["column"], q) for q in fuzz.parts_of(p)])


fuzz.WORK.mkdir(parents=True, exist_ok=True)
began, libs, rules = time.time(), server.Libraries(), json.loads(risk.RULES.read_text())
try:
    with open(args.out, "a") as log:
        for seed in range(args.start, args.start + args.seeds):
            plan = plan_for(seed)
            try:
                described, failed = fuzz.execute(libs, "patient", plan)
            except RuntimeError as e:
                print(f"seed {seed}: could not build: {str(e)[:150]}", flush=True)
                log.write(json.dumps({"seed": seed, "mode": args.mode, "not_built": str(e)[:300]}) + "\n")
                continue
            names, raw, rows = truth_of(libs, "patient", described)
            rng = random.Random(seed)
            singles = list({p["sql"]: p for p in fuzz.predicates(rng, described, names, raw)}.values())
            preds = singles + joined(rng, singles)
            meta = inspect(libs, "patient")
            java = ask(libs, "patient", ["java"], names, preds)["java"]
            got = ask(libs, "patient", risk.READERS, names, preds)
            record = {"seed": seed, "mode": args.mode, "partitioned_by": plan.get("partitioned_by"), "files": len(meta["files"]), "questions": [], "repairs": []}
            record["java_wrong"] = [p["sql"] for p, a in zip(preds, java) if outcome(a, rows, names, p) != "ok"]
            seen = {c: any(f["suspects"] for f in suspects(meta, c)[0].values()) for c in names[1:]}
            bad = {}
            for r in risk.READERS:
                for p, a in zip(preds, got[r]):
                    o, k = outcome(a, rows, names, p), bool(at_risk(rules, r, meta, p))
                    kind = "single" if "column" in p else "all" if "all" in p else "any"
                    record["questions"].append({"reader": r, "sql": p["sql"], "kind": kind, "risk": k, "outcome": o,
                                                "naive": any(seen[q["column"]] for q in fuzz.parts_of(p)),
                                                "error": a["error"][:200] if isinstance(a, dict) else None})
                    if o != "ok" and kind != "single":
                        bad.setdefault(r, []).append(p)
            first = True
            for r, wrong in bad.items():  # repair one joined filter per library
                p = random.Random(seed).choice(wrong)
                if not first:
                    fuzz.execute(libs, "patient", plan)
                first = False
                meta = inspect(libs, "patient")
                chosen = set().union(*[files_at_risk(rules, r, meta, q["column"], q, ignore={risk.LATE}) for q in fuzz.parts_of(p)])
                try:
                    libs.java(do="rewrite", table="patient", paths=sorted(chosen))
                    again = outcome(ask(libs, "patient", [r], names, [p])[r][0], rows, names, p)
                    same = truth_of(libs, "patient", described)[2] == rows
                except RuntimeError as e:
                    again, same = f"repair failed: {str(e)[:200]}", None
                record["repairs"].append({"reader": r, "sql": p["sql"], "files": len(chosen), "total": len(meta["files"]), "after": again, "same_rows": same})
            log.write(json.dumps(record) + "\n")
            log.flush()
            print(f"seed {seed}: {len(meta['files'])} files, {time.time() - began:.0f} s", flush=True)
finally:
    libs.close()
