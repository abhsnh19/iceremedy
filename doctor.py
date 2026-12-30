#!/usr/bin/env python3
"""Explains why a reader gives a wrong answer about an Iceberg table.

1. Detect   ask the same reader the same question about the table and about a clean copy (same rows, no history).
2. Locate   trace each wrong row to its data file.
3. Suspect  list what the metadata says is unusual about those files, for the column in the question.
4. Confirm  rebuild each suspect alone in a small lab table. A cause is a smallest set that fails there
            while the same lab table without it passes.

Usage: doctor.py --start 1000 --seeds 20     random tables; writes out/fuzz/doctor.jsonl
"""
import argparse
import collections
import itertools
import json
import random
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "demo"))
import server  # noqa: E402
from server import fuzz  # noqa: E402

TEXT = {
    "missing": "the file was written without this column",
    "missing with default": "the file was written without this column with a default value",
    "older type": "the file stores the column in an older, narrower type",
    "older name": "the column had another name when the file was written",
    "deleted rows": "the file has deleted rows",
    "reused name": "an earlier, dropped column had the same name when the file was written",
    "changed after last write": "the column was added or renamed after the table's last write",
}
LATE = "changed after last write"


def row_key(i):
    """Row keys are numbers in the generated tables and hashes in the Bitcoin table."""
    return int(i) if len(str(i)) < 20 else i


def inspect(libs, table):
    done = subprocess.run(["docker", "exec", libs.py, "python", "/fuzz/inspect_table.py", table],
                          capture_output=True, text=True)
    lines = [l for l in done.stdout.splitlines() if l.startswith("@@")]
    if not lines:
        raise RuntimeError(f"could not inspect {table}: {done.stderr[-300:]}")
    meta = json.loads(lines[0][2:])
    # PyIceberg does not say which data file a delete belongs to, so ask Java's metadata table.
    deleted = dict(libs.java(do="query", table=table,
                             sql="SELECT referenced_data_file, record_count FROM {table}.delete_files"))
    for f in meta["files"]:
        f["deleted"] = int(deleted.get(f["path"], 0))
    return meta


def suspects(meta, column):
    """For each data file, what sets it apart for this column. Metadata only."""
    current = meta["schemas"][str(meta["current_schema"])]
    field, now = next((k, f) for k, f in current.items() if f["name"] == column)
    last = meta["schemas"].get(str(meta["snapshot_schema"]), {}).get(field)
    late = {LATE} if last is None or last["name"] != now["name"] else set()
    out = {}
    for f in meta["files"]:
        found = set(late)
        then = meta["schemas"].get(str(f["schema"]), {}).get(field)
        if int(field) not in f["fields"]:
            found.add("missing" if now["default"] is None else "missing with default")
        elif then:
            if then["type"] != now["type"]:
                found.add("older type")
            if then["name"] != now["name"]:
                found.add("older name")
        if any(k != field and v["name"] == column for k, v in meta["schemas"].get(str(f["schema"]), {}).items()):
            found.add("reused name")
        if f["deleted"]:
            found.add("deleted rows")
        out[f["path"]] = {"suspects": found, "rows": f["rows"], "old_type": then["type"] if then else None}
    return out, now


def lab_plan(chosen, now_type, old_type, default):
    """The smallest history that contains only the chosen suspects."""
    rows = lambda seed: {"op": "append", "writer": "spark", "n": 60, "seed": seed}
    absent = {"missing", "missing with default"} & chosen
    if absent:
        initial, ops = [(0, "other", "int")], [rows(.1)]
        if "reused name" in chosen:
            initial.append((9, "x", "double" if now_type != "double" else "int"))
            ops.append({"op": "drop", "uid": 9})
        ops.append({"op": "add", "uid": 1, "name": "x", "type": now_type,
                    "default": default if "missing with default" in chosen else None})
    else:
        start = old_type if "older type" in chosen else now_type
        initial = [(0, "other", "int"), (1, "x0" if "older name" in chosen else "x", start)]
        ops = [rows(.1)]
        while start != now_type and fuzz.widened(start):
            ops.append({"op": "widen", "uid": 1})
            start = fuzz.widened(start)
        if "older name" in chosen:
            ops.append({"op": "rename", "uid": 1, "name": "x"})
    if "deleted rows" in chosen:  # right after the first write, so a later schema change stays the last step
        ops.insert(1, {"op": "delete", "mod": 4, "rem": 1})
    if LATE not in chosen:
        ops.append(rows(.2))
    return {"initial": initial, "ops": ops}


SPARK_TYPE = {"long": "bigint"}
spark_type = lambda t: SPARK_TYPE.get(t, t.replace(", ", ","))


class Doctor:
    def __init__(self, libs):
        self.libs, self.lab = libs, {}
        self.lab_runs = 0

    def fails_in_lab(self, reader, op, symptom, chosen, now_type, old_type, default, value=None):
        """symptom: "error" or "wrong rows". Only the same symptom counts as the same failure."""
        key = (reader, op, symptom, frozenset(chosen), now_type, old_type if "older type" in chosen else None,
               default if "missing with default" in chosen else None, str(value))
        if key not in self.lab:
            self.lab_runs += 1
            result = server.evaluate(self.libs, lab_plan(chosen, now_type, old_type, default), [reader],
                                     value and {"column": "x", "op": op, "value": value})
            asked = [i for i, p in enumerate(result["predicates"]) if p["column"] == "x" and p["op"] == op]
            seen = [(result["answers"][reader][i], result["expected"][i]) for i in asked]
            self.lab[key] = any(isinstance(got, dict) if symptom == "error" else
                                not isinstance(got, dict) and got != want for got, want in seen)
        return self.lab[key]

    def cause(self, reader, predicate, symptom, found, now, old_type):
        """Asks the lab table with a value from its own rows, then with the value from the real question:
        some failures only show for some values."""
        op, value = predicate["op"], predicate.get("value", predicate.get("values"))
        now_type = spark_type(now["type"])
        old = spark_type(old_type) if old_type else None
        ask = lambda s, v: self.fails_in_lab(reader, op, symptom, set(s), now_type, old, now["default"], v)
        test = lambda s: ask(s, None) or (value is not None and ask(s, value))
        if test(()):
            return None  # fails with no history at all, so history is not the cause
        for size in range(1, len(found) + 1):
            for chosen in itertools.combinations(sorted(found), size):
                if test(chosen):
                    return list(chosen)
        return None

    def copy_clean(self, table, columns):
        """Same rows and columns, written once with no history."""
        self.libs.java(do="create", table="clean", columns=columns)
        self.libs.java(do="sql", table="clean",
                       sql=f"INSERT INTO {{table}} SELECT {', '.join(n for n, _ in columns)} FROM rest.fuzz.{table}")

    def explain(self, table, reader, predicate, columns, say=lambda text: None):
        """Call copy_clean first. columns: [[name, type]] of the current table. Returns None if the answers agree."""
        libs, names = self.libs, [n for n, _ in columns]
        spec = {"columns": names, "predicates": [predicate]}
        answers = []
        for t in (table, "clean"):
            try:
                answers.append(libs.read(reader, t, spec)["filter"][0])
            except RuntimeError as e:  # the reader crashed
                answers.append({"error": str(e)})
        if isinstance(answers[1], dict):
            return {"groups": [], "note": "the clean copy fails too: " + answers[1]["error"][:120]}
        clean = {row_key(i) for i in answers[1]}
        meta = inspect(libs, table)
        info, now = suspects(meta, predicate["column"])
        homes = {row_key(i): path for i, path in libs.java(do="query", table=table, sql="SELECT id, _file FROM {table}")}
        if isinstance(answers[0], dict):
            wrong, whole = clean, True
            by_file = {p: 0 for p in info}
        else:
            wrong, whole = {row_key(i) for i in answers[0]} ^ clean, False
            by_file = collections.Counter(homes[i] for i in wrong)
        if not wrong and not whole:
            return None
        groups = {}
        for path, count in by_file.items():
            f = info[path]
            key = (frozenset(f["suspects"]), f["old_type"])
            group = groups.setdefault(key, {"files": 0, "wrong_rows": 0})
            group["files"] += 1
            group["wrong_rows"] += count
        out = []
        say("Rebuilding each suspect in a small test table")
        for (found, old_type), group in groups.items():
            out.append(dict(group, suspects=sorted(found), cause=self.cause(
                reader, predicate, "error" if whole else "wrong rows", found, now, old_type)))
        if whole:  # one bad file is enough to fail the whole read, so keep the simplest confirmed cause
            confirmed = [g for g in out if g["cause"]]
            if confirmed:
                best = min(confirmed, key=lambda g: (len(g["cause"]), -g["files"]))["cause"]
                out = [g for g in confirmed if set(best) <= set(g["suspects"])]
                for g in out:
                    g["cause"] = best
        causes = {tuple(g["suspects"]): g["cause"] for g in out}
        files = [{"path": f["path"], "rows": f["rows"], "deleted": f["deleted"], "suspects": sorted(info[f["path"]]["suspects"]),
                  "wrong_rows": by_file.get(f["path"], 0),
                  "cause": causes.get(tuple(sorted(info[f["path"]]["suspects"]))) if whole or by_file.get(f["path"]) else None}
                 for f in sorted(meta["files"], key=lambda f: f["order"])]
        return {"files": files, "groups": out, "error": whole, "files_total": len(info), "wrong_rows": len(wrong) if not whole else None}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", type=int, default=1000)
    parser.add_argument("--seeds", type=int, default=20)
    parser.add_argument("--only", type=int, nargs="+", help="run just these seeds")
    args = parser.parse_args()
    fuzz.WORK.mkdir(parents=True, exist_ok=True)
    libs = server.Libraries()
    doctor, began = Doctor(libs), time.time()
    readers = ["rust-release", "rust-main"]
    try:
        for seed in args.only or range(args.start, args.start + args.seeds):
            plan = fuzz.generate(seed)
            try:
                result = server.evaluate(libs, plan, readers)
            except RuntimeError as e:
                print(f"seed {seed}: could not run: {e}", flush=True)
                continue
            names = ["id"] + [c[0] for c in result["columns"][1:]]
            preds = fuzz.predicates(random.Random(1), {n: (t, "") for n, t in result["columns"][1:]}, names, result["rows"])
            ready = False
            for reader in readers:
                for i, p in enumerate(preds):
                    if result["answers"][reader][i] == result["expected"][i]:
                        continue
                    if not ready:  # the lab uses the table name "demo", so the patient gets its own
                        fuzz.execute(libs, "patient", plan)
                        doctor.copy_clean("patient", result["columns"])
                        ready = True
                    diagnosis = doctor.explain("patient", reader, p, result["columns"])
                    record = {"seed": seed, "lab_runs": doctor.lab_runs, "reader": reader, "op": p["op"], "sql": p["sql"], "diagnosis": diagnosis}
                    with open(fuzz.WORK / "doctor.jsonl", "a") as log:
                        log.write(json.dumps(record) + "\n")
            print(f"seed {seed}: done, {time.time() - began:.0f} s", flush=True)
    finally:
        libs.close()


if __name__ == "__main__":
    main()
