#!/usr/bin/env python3
"""Learns which kinds of file history make a reader fail, then predicts and repairs from metadata alone.

risk.py learn --part 0/3       one part of the lab sweep; writes out/fuzz/lab.jsonl
risk.py rules FILE...          turns sweep results into rules.json
risk.py test --seeds 5 --start 6000    predicts every question on random tables, then checks, repairs, checks again

The lab tables hold one or two files and one tested column. No random table is used for learning.
"""
import argparse
import itertools
import json
import random
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import doctor
from doctor import LATE, fuzz, inspect, lab_plan, server, suspects

READERS = [r["id"] for r in server.READERS if r["id"] != "java"]  # Java is the reference
RULES = Path(__file__).parent / "rules.json"
DEFAULT = "missing with default"
kind_of = lambda t: doctor.spark_type(t).split("(")[0]


def default_flag(default, p):
    """Does the column's default value satisfy the question? Known from metadata."""
    return fuzz.matches(p, fuzz.parse(p.get("type", "string"), default))


def ask(libs, table, readers, names, preds):
    spec = {"columns": names, "predicates": preds}

    def one(reader):
        try:
            return reader, libs.read(reader, table, spec)["filter"]
        except RuntimeError as e:
            return reader, [{"error": str(e)}] * len(preds)
    with ThreadPoolExecutor(len(readers)) as pool:
        return dict(pool.map(one, readers))


def truth_of(libs, table, described):
    """Rows as Java reads them, parsed, sorted by id."""
    names = ["id"] + list(described)
    kinds = ["bigint"] + [described[n][0] for n in names[1:]]
    raw = libs.java(do="read", table=table, columns=names, predicates=[])["full"]
    return names, raw, sorted(([fuzz.parse(t, v) for t, v in zip(kinds, r)] for r in raw), key=lambda r: r[0])


def outcome(answer, rows, names, p):
    if isinstance(answer, dict):
        return "error"
    want = [r[0] for r in rows if fuzz.matches(p, r[names.index(p["column"])])]
    return "ok" if sorted(int(i) for i in answer) == want else "wrong rows"


# ---------- learning ----------

def sweep():
    """Every combination of suspects that a file can have, for every type."""
    for base in fuzz.TYPES:
        for absent, reused, late, deleted in itertools.product(["missing", DEFAULT], *[[0, 1]] * 3):
            yield base, None, {absent} | ({"reused name"} if reused else set()) | ({LATE} if late else set()) | (
                {"deleted rows"} if deleted else set())
        for older, name, deleted in itertools.product([0, 1], [0, 1], [0, 1]):
            now = fuzz.widened(base) if older else base
            if not now:
                continue
            for late in ([0, 1] if name else [0]):
                yield now, base if older else None, {n for n, on in (
                    ("older type", older), ("older name", name), ("deleted rows", deleted), (LATE, late)) if on}


def lab_questions(kind, rows, default):
    out = [{"column": "x", "op": "is_null", "sql": "x IS NULL"}, {"column": "x", "op": "not_null", "sql": "x IS NOT NULL"}]
    # Values from the rows, plus others, because a column can hold nothing but its default.
    present = sorted({r[-1] for r in rows if r[-1] is not None} |
                     {fuzz.parse(kind, fuzz.value_for(kind, random.Random(i))) for i in range(9)})
    values = {present[round(q * (len(present) - 1) / 4)] for q in range(5)}
    if default is not None:
        values.add(fuzz.parse(kind, default))
    values = sorted(values)
    for value, other in zip(values, values[1:] + values[:1]):
        for op in ["eq", "ne", "in", "not_in"] + ([] if kind == "string" else ["gt", "lt", "le", "ge"]):
            out.append(fuzz.question("x", op, kind, [value, other] if op in ("in", "not_in") else [value]))
    return out


def learn(libs, part, parts):
    for i, (now, old, chosen) in enumerate(sweep()):
        if i % parts != part:
            continue
        default = fuzz.value_for(now, random.Random(i)) if DEFAULT in chosen else None
        described, _ = fuzz.execute(libs, "lab", lab_plan(chosen, now, old, default))
        described = {"x": described["x"]}
        names, _, rows = truth_of(libs, "lab", described)
        # The lab table must really have the suspects it was built for, judged by the same code used for prediction.
        found = set().union(*[f["suspects"] for f in suspects(inspect(libs, "lab"), "x")[0].values()])
        preds = lab_questions(now, rows, default)
        got = ask(libs, "lab", READERS, names, preds)
        with open(fuzz.WORK / "lab.jsonl", "a") as log:
            for reader, p, answer in ((r, p, a) for r in READERS for p, a in zip(preds, got[r])):
                log.write(json.dumps({
                    "reader": reader, "type": kind_of(now), "op": p["op"], "value": p.get("value", p.get("values")), "chosen": sorted(chosen),
                    "found": sorted(found), "default_matches": default_flag(default, p) if default is not None else None,
                    "outcome": outcome(answer, rows, names, p)}) + "\n")


def make_rules(files):
    """For each reader, type and question, the smallest sets of suspects that failed in the lab."""
    failing, tried, mismatched = {}, 0, 0
    for r in (json.loads(l) for f in files for l in open(f)):
        tried += 1
        mismatched += r["found"] != r["chosen"]
        if r["outcome"] != "ok":
            failing.setdefault((r["reader"], r["type"], r["op"], r["default_matches"]), set()).add(frozenset(r["chosen"]))
    rules = []
    for (reader, kind, op, flag), sets in failing.items():
        for s in sorted(sets, key=len):
            if not any(o < s for o in sets):
                rules.append({"reader": reader, "type": kind, "op": op, "default_matches": flag, "cause": sorted(s)})
    # A rule without a default in its cause holds whatever the default is.
    for r in rules:
        if DEFAULT not in r["cause"]:
            r["default_matches"] = None
    rules = [json.loads(t) for t in sorted({json.dumps(r) for r in rules})]
    RULES.write_text(json.dumps(rules, indent=0))
    print(f"{tried} lab answers, {mismatched} with unexpected suspects, {len(rules)} rules")
    return rules


# ---------- predicting and repairing ----------

def files_at_risk(rules, reader, meta, column, p=None, ignore=frozenset()):
    """Metadata only. p=None asks about every question on the column."""
    info, now = suspects(meta, column)
    out = {}
    for path, f in info.items():
        found = f["suspects"] - ignore
        for r in rules:
            if r["reader"] != reader or r["type"] != kind_of(now["type"]) or not set(r["cause"]) <= found:
                continue
            if p and (r["op"] != p["op"] or r["default_matches"] not in (None, default_flag(now["default"], p))):
                continue
            out[path] = r["cause"]
            break
    return out


def repair(libs, rules, reader, table, columns, p=None, reverse=False):
    """A new snapshot always records the current schema, so only what is still at risk after that needs a rewrite.
    reverse=True is the control: it rewrites every file except those."""
    meta, chosen = inspect(libs, table), set()
    for c in columns:
        chosen |= set(files_at_risk(rules, reader, meta, c, p, ignore={LATE}))
    before = {f["path"] for f in meta["files"]}
    if reverse:
        chosen = before - chosen
    done = libs.java(do="rewrite", table=table, paths=sorted(chosen))
    after = {f["path"] for f in inspect(libs, table)["files"]}
    return dict(done, total=len(before), untouched_kept=before - chosen <= after, removed=not chosen & after)


def test_seed(libs, rules, seed, log):
    plan = fuzz.generate(seed)
    described, _ = fuzz.execute(libs, "patient", plan)
    names, raw, rows = truth_of(libs, "patient", described)
    preds = {p["sql"]: p for i in range(3) for p in fuzz.predicates(random.Random(i), described, names, raw)}
    preds = list(preds.values())
    meta = inspect(libs, "patient")
    predicted = {r: [bool(files_at_risk(rules, r, meta, p["column"], p)) for p in preds] for r in READERS}
    got = ask(libs, "patient", READERS, names, preds)
    history = {c: any(f["suspects"] for f in suspects(meta, c)[0].values()) for c in names[1:]}  # the naive rule
    record = {"seed": seed, "files": len(meta["files"]), "questions": [], "repairs": []}
    first = {}
    for r in READERS:
        first[r] = [outcome(a, rows, names, p) for a, p in zip(got[r], preds)]
        for p, risk, o in zip(preds, predicted[r], first[r]):
            record["questions"].append({"reader": r, "sql": p["sql"], "op": p["op"], "type": described[p["column"]][0],
                                        "risk": risk, "naive": history[p["column"]], "outcome": o})
    fresh = True
    for r in READERS:
        bad = [i for i, o in enumerate(first[r]) if o != "ok"]
        if not bad:
            continue
        one = preds[random.Random(seed).choice(bad)]
        for scope, columns, p in (("question", [one["column"]], one), ("table", names[1:], None)):
            if not fresh:
                fuzz.execute(libs, "patient", plan)
            fresh = False
            done = repair(libs, rules, r, "patient", columns, p)
            _, _, rows_after = truth_of(libs, "patient", described)
            ask_now = [one] if p else preds
            again = [outcome(a, rows, names, q) for a, q in zip(ask(libs, "patient", [r], names, ask_now)[r], ask_now)]
            record["repairs"].append(dict(done, reader=r, scope=scope, sql=p and p["sql"], same_rows=rows_after == rows,
                                          wrong_before=1 if p else len(bad), wrong_after=sum(o != "ok" for o in again)))
            if p and 0 < done["files"] < done["total"]:
                fuzz.execute(libs, "patient", plan)
                repair(libs, rules, r, "patient", columns, p, reverse=True)
                record["repairs"][-1]["reverse_still_wrong"] = outcome(
                    ask(libs, "patient", [r], names, [p])[r][0], rows, names, p) != "ok"
    log.write(json.dumps(record) + "\n")
    log.flush()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("do", choices=["learn", "rules", "test"])
    parser.add_argument("files", nargs="*")
    parser.add_argument("--part", default="0/1")
    parser.add_argument("--start", type=int, default=6000)
    parser.add_argument("--seeds", type=int, default=5)
    args = parser.parse_args()
    if args.do == "rules":
        make_rules(args.files)
        return
    fuzz.WORK.mkdir(parents=True, exist_ok=True)
    began, libs = time.time(), server.Libraries()
    try:
        if args.do == "learn":
            learn(libs, *map(int, args.part.split("/")))
        else:
            rules = json.loads(RULES.read_text())
            with open(fuzz.WORK / "risk.jsonl", "a") as log:
                for seed in range(args.start, args.start + args.seeds):
                    test_seed(libs, rules, seed, log)
                    print(f"seed {seed}: done, {time.time() - began:.0f} s", flush=True)
    finally:
        libs.close()
    print(f"finished, {time.time() - began:.0f} s")


if __name__ == "__main__":
    main()
