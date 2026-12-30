#!/usr/bin/env python3
"""Repair on larger tables: 200 files and 500,000 rows, with schema changes at random points in the table's life.
Compares rewriting only the files at risk with rewriting everything, through the same code. Run it alone: it is timed.
Usage: scale.py --start 0 --tables 8     writes out/fuzz/scale.jsonl"""
import argparse
import json
import random
import time

import risk
from risk import fuzz, inspect, server

BATCHES, FILES, ROWS = 10, 20, 2500  # batches of files, files in a batch, rows in a file


def build(libs, seed):
    """Each change comes after a random batch, so its age is random too."""
    rng = random.Random(seed)
    changes = {"widen": "ALTER TABLE {table} ALTER COLUMN a TYPE bigint", "add": "ALTER TABLE {table} ADD COLUMN b int",
               "default": None, "rename": "ALTER TABLE {table} RENAME COLUMN d0 TO d"}
    when = {c: rng.randint(1, BATCHES - 1) for c in changes}
    live = {"a": "int", "d0": "int", "note": "string"}
    libs.java(do="create", table="big", columns=[["id", "bigint"]] + [list(c) for c in live.items()])
    for batch in range(BATCHES):
        for change, at in when.items():
            if at != batch:
                continue
            if change == "default":
                libs.java(do="add_default", table="big", name="c", type="int", default="7")
                live["c"] = "int"
            else:
                libs.java(do="sql", table="big", sql=changes[change])
                live = {"widen": dict(live, a="bigint"), "add": dict(live, b="int"),
                        "rename": {("d" if n == "d0" else n): t for n, t in live.items()}}[change]
        # Table columns are matched by name; the note makes files a realistic width.
        values = {n: f"CAST(pmod(xxhash64(id, '{n}'), 1000) AS {t}) AS {n}" for n, t in live.items() if n != "note"}
        values["note"] = "concat(sha2(cast(id AS string), 256), sha2(cast(id + 1 AS string), 256)) AS note"
        order = [c[0] for c in libs.java(do="query", table="big", sql="DESCRIBE {table}") if c[0] in values]
        libs.java(do="sql", table="big", sql="INSERT INTO {table} SELECT /*+ REPARTITION(" + str(FILES) + ") */ id, "
                  + ", ".join(values[n] for n in order)
                  + f" FROM range({batch * FILES * ROWS}, {(batch + 1) * FILES * ROWS})")
    return when


QUESTIONS = [("widened column", {"column": "a", "op": "gt", "value": "990", "type": "bigint", "sql": "a > 990"}),
             ("column added later", {"column": "b", "op": "lt", "value": "10", "type": "int", "sql": "b < 10"}),
             ("column with a default", {"column": "c", "op": "eq", "value": "7", "type": "int", "sql": "c = 7"}),
             ("renamed column", {"column": "d", "op": "lt", "value": "10", "type": "int", "sql": "d < 10"})]


def wrong(libs, reader, truth):
    """How many rows each answer gets wrong. None means the reader failed."""
    out = []
    for _, p in QUESTIONS:
        got = risk.ask(libs, "big", [reader], ["id"], [p])[reader][0]
        out.append(None if isinstance(got, dict) else len({int(i) for i in got} ^ truth[p["sql"]]))
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", type=int, default=0)
    parser.add_argument("--tables", type=int, default=8)
    args = parser.parse_args()
    fuzz.WORK.mkdir(parents=True, exist_ok=True)
    rules, libs, began = json.loads(risk.RULES.read_text()), server.Libraries(), time.time()
    fingerprint = "SELECT count(*), sum(cast(xxhash64(id, a, b, c, d, note) AS decimal(38,0))) FROM {table}"
    try:
        for seed in range(args.start, args.start + args.tables):
            when = build(libs, seed)
            start = libs.java(do="query", table="big", sql="SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1")[0][0]
            size = int(libs.java(do="query", table="big", sql="SELECT sum(file_size_in_bytes) FROM {table}.files")[0][0])
            truth = {p["sql"]: {int(r[0]) for r in libs.java(do="query", table="big", sql=f"SELECT id FROM {{table}} WHERE {p['sql']}")}
                     for _, p in QUESTIONS}
            before = libs.java(do="query", table="big", sql=fingerprint)
            record = {"seed": seed, "when": when, "files": BATCHES * FILES, "bytes": size, "runs": []}
            clock = time.time()
            meta = inspect(libs, "big")
            at_risk = {r: {c: set(risk.files_at_risk(rules, r, meta, c)) for c in ("a", "b", "c", "d", "note")} for r in risk.READERS}
            record["scan_seconds"] = round(time.time() - clock, 2)
            everything = {f["path"] for f in meta["files"]}
            initial = {r: wrong(libs, r, truth) for r in risk.READERS}
            jobs = [(r, "whole table", None, set().union(*at_risk[r].values())) for r in risk.READERS]
            jobs += [("rust-release", name, i, set(risk.files_at_risk(rules, "rust-release", meta, p["column"], p)))
                     for i, (name, p) in enumerate(QUESTIONS) if initial["rust-release"][i] != 0]
            jobs.append(("rust-release", "everything", None, everything))
            for reader, scope, i, paths in jobs:
                # Back to the table as it was, including which schema its last snapshot recorded.
                libs.java(do="sql", table="big", sql=f"CALL rest.system.set_current_snapshot('fuzz.big', {start})")
                done = libs.java(do="rewrite", table="big", paths=sorted(paths))
                left = wrong(libs, reader, truth)
                record["runs"].append(dict(done, reader=reader, scope=scope, wrong_before=initial[reader] if i is None else [initial[reader][i]],
                                           wrong_after=left if i is None else [left[i]],
                                           same_rows=libs.java(do="query", table="big", sql=fingerprint) == before))
            with open(fuzz.WORK / "scale.jsonl", "a") as log:
                log.write(json.dumps(record) + "\n")
            print(f"table {seed}: done, {time.time() - began:.0f} s", flush=True)
    finally:
        libs.close()


if __name__ == "__main__":
    main()
