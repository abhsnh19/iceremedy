#!/usr/bin/env python3
"""Checks Java's reading against rows computed in memory from the operations, without any Iceberg library.
Usage: model.py --start N --seeds K --out FILE"""
import argparse
import json
import random
import time

import risk
from risk import fuzz, server, truth_of


def expected(plan):
    live = {u: [n, t] for u, n, t in plan["initial"]}
    table, next_id = {}, 0  # id -> {column uid: text value}
    for op in plan["ops"]:
        kind, u = op["op"], op.get("uid")
        if kind == "append":
            rng = random.Random(op["seed"])
            for _ in range(op["n"]):
                table[next_id] = {c: None if rng.random() < 0.08 else fuzz.value_for(t, rng) for c, (_, t) in live.items()}
                next_id += 1
        elif kind == "delete":
            table = {i: r for i, r in table.items() if i % op["mod"] != op["rem"]}
        elif kind == "add" and op["name"] not in [n for n, _ in live.values()]:
            live[u] = [op["name"], op["type"]]
            for r in table.values():
                r[u] = op["default"]
        elif kind == "widen" and u in live and fuzz.widened(live[u][1]):
            live[u][1] = fuzz.widened(live[u][1])
        elif kind == "rename" and u in live:
            live[u][0] = op["name"]
        elif kind == "drop" and u in live and len(live) > 1:
            del live[u]
    names = ["id"] + [n for n, _ in live.values()]
    return names, [[i] + [fuzz.parse(t, table[i][c]) for c, (_, t) in live.items()] for i in sorted(table)]


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--start", type=int, required=True); a.add_argument("--seeds", type=int, default=20); a.add_argument("--out", required=True)
    a = a.parse_args()
    fuzz.WORK.mkdir(parents=True, exist_ok=True)
    began, libs = time.time(), server.Libraries()
    try:
        with open(a.out, "a") as log:
            for seed in range(a.start, a.start + a.seeds):
                plan = fuzz.generate(seed)
                described, _ = fuzz.execute(libs, "patient", plan)
                names, _, rows = truth_of(libs, "patient", described)
                want_names, want = expected(plan)
                ok = names == want_names and rows == want
                log.write(json.dumps({"seed": seed, "rows": len(rows), "cells": len(rows) * len(names), "same": ok}) + "\n"); log.flush()
                print(seed, len(rows), ok, f"{time.time() - began:.0f} s", flush=True)
    finally:
        libs.close()
