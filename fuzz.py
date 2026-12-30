#!/usr/bin/env python3
"""Random-sequence fuzzer for Iceberg v3 tables. Usage: fuzz.py [--seeds N] [--rev COMMIT]

The checks know nothing about particular bugs. For each reader:
  filter   a filtered read returns exactly the rows its own full read says should match
  project  reading (id, column) agrees with its own full read
  agree    its full read equals Java's
and for Java: compaction does not change results.
"""
import argparse
import json
import os
import random
import subprocess
import sys
import time
import uuid
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).parent
WORK = ROOT / "out" / "fuzz"
TYPES = ["int", "bigint", "float", "double", "decimal(9,2)", "string"]


# ---------- generating operation sequences ----------

def value_for(kind, rng):
    n = rng.randint(-20, 200)
    if kind in ("int", "bigint"):
        return str(n)
    if kind in ("float", "double"):
        return str(n / 4)  # quarters are exact in both float widths
    if kind.startswith("decimal"):
        return f"{Decimal(n) / 4:.2f}"
    return rng.choice("abcdefgh")


def widened(kind):
    if kind.startswith("decimal"):
        precision = int(kind[len("decimal("):].split(",")[0])
        return f"decimal({precision + 4},2)" if precision <= 14 else None
    return {"int": "bigint", "float": "double"}.get(kind)


def generate(seed, length=9):
    rng = random.Random(seed)
    initial = [(u, f"c{u}", rng.choice(TYPES)) for u in range(3)]
    live = {u: (n, t) for u, n, t in initial}
    dropped, uid = [], 3
    ops = [{"op": "append", "writer": "spark", "n": 60, "seed": rng.random()}]
    for _ in range(length):
        kind = rng.choices(["append", "delete", "add", "widen", "rename", "drop", "compact"],
                           [28, 10, 24, 18, 8, 8, 4])[0]
        if kind == "append":
            ops.append({"op": kind, "writer": rng.choice(["spark", "rust"]), "n": rng.randint(20, 80),
                        "seed": rng.random()})
        elif kind == "delete":
            m = rng.randint(3, 11)
            ops.append({"op": kind, "mod": m, "rem": rng.randrange(m)})
        elif kind == "add":
            t = rng.choice(TYPES)
            name = dropped.pop() if dropped and rng.random() < 0.6 else f"c{uid}"
            ops.append({"op": kind, "uid": uid, "name": name, "type": t,
                        "default": value_for(t, rng) if rng.random() < 0.6 else None})
            live[uid] = (name, t)
            uid += 1
        elif kind == "widen":
            options = [u for u, (_, t) in live.items() if widened(t)]
            if options:
                u = rng.choice(options)
                live[u] = (live[u][0], widened(live[u][1]))
                ops.append({"op": kind, "uid": u})
        elif kind == "rename" and live:
            u = rng.choice(list(live))
            live[u] = (f"c{uid}", live[u][1])
            ops.append({"op": kind, "uid": u, "name": f"c{uid}"})
            uid += 1
        elif kind == "drop" and len(live) > 1:
            u = rng.choice(list(live))
            dropped.append(live.pop(u)[0])
            ops.append({"op": kind, "uid": u})
        elif kind == "compact":
            ops.append({"op": kind})
    return {"initial": initial, "ops": ops}


# ---------- talking to the three libraries ----------

class Libraries:
    def __init__(self, rev):
        self.env = dict(os.environ, RUST_REV=rev, RUST_TAG=rev[:7] or "release")
        self.compose("build", "-q")
        self.compose("up", "-d", "rest")
        suffix = f"{os.getpid()}"
        self.rust, self.py, self.duck = (f"fuzz-{n}-{suffix}" for n in ("rust", "py", "duck"))
        mount = ["-v", f"{ROOT / 'fuzz'}:/fuzz"]
        self.compose("run", "-d", "--name", self.rust, "--entrypoint", "sleep", *mount, "rust", "infinity")
        self.compose("run", "-d", "--name", self.py, "--entrypoint", "sleep", *mount, "pyiceberg", "infinity")
        self.compose("run", "-d", "--name", self.duck, "--entrypoint", "sleep", *mount, "duckdb", "infinity")
        self.spark = subprocess.Popen(
            ["docker", "compose", "run", "--rm", "-T", *mount, "spark",
             "bash", "-c",
             "export SPARK_HOME=/opt/spark; "
             "export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip); "
             "exec python3 -u /fuzz/spark_server.py"],
            cwd=ROOT, env=self.env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=open(WORK / "spark.log", "w"), text=True)

    def compose(self, *args):
        subprocess.run(["docker", "compose", *args], cwd=ROOT, env=self.env, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def java(self, **command):
        self.spark.stdin.write(json.dumps(command) + "\n")
        self.spark.stdin.flush()
        for line in self.spark.stdout:
            if line.startswith("@@"):
                reply = json.loads(line[2:])
                if "error" in reply:
                    raise RuntimeError(f"java {command['do']}: {reply['error']}")
                return reply["ok"]
        raise SystemExit("Spark stopped; see out/fuzz/spark.log")

    def exec(self, container, *args):
        done = subprocess.run(["docker", "exec", container, *args], capture_output=True, text=True)
        if done.returncode:
            raise RuntimeError(f"{args[0]} {args[1]}: {(done.stderr or done.stdout)[-400:]}")

    def close(self):
        self.spark.stdin.close()
        self.spark.wait(timeout=60)
        subprocess.run(["docker", "rm", "-f", self.rust, self.py, self.duck], stdout=subprocess.DEVNULL)
        self.compose("down")


# ---------- running one sequence ----------

def execute(libs, table, plan):
    """Apply the operations. Ops whose column is gone are skipped, so shrinking stays valid."""
    live = {u: [n, t] for u, n, t in plan["initial"]}
    history = {u: set() for u in live}
    failures, next_id, seen_names = [], 0, {n for n, _ in live.values()}
    columns = lambda: [["id", "bigint"]] + [list(v) for v in live.values()]
    libs.java(do="create", table=table, columns=columns(), partitioned_by=plan.get("partitioned_by"))
    for op in plan["ops"]:
        kind, u = op["op"], op.get("uid")
        if kind == "append":
            rng = random.Random(op["seed"])
            rows = []
            for _ in range(op["n"]):
                row = {n: None if rng.random() < 0.08 else value_for(t, rng) for n, t in live.values()}
                row["id"] = str(next_id)
                next_id += 1
                rows.append(row)
            if op["writer"] == "spark":
                libs.java(do="append", table=table, columns=columns(), rows=rows)
            else:
                batch = WORK / f"rows-{uuid.uuid4().hex[:12]}.json"  # a new name, so a stale copy is never read
                batch.write_text(json.dumps(rows))
                try:
                    libs.exec(libs.rust, "fuzz", "append", table, f"/out/fuzz/{batch.name}")
                except RuntimeError as e:
                    failures.append(("rust", "append", "error", str(e)))
                finally:
                    batch.unlink(missing_ok=True)
        elif kind == "delete":
            libs.java(do="sql", table=table, sql=f"DELETE FROM {{table}} WHERE id % {op['mod']} = {op['rem']}")
        elif kind == "add":
            name, t = op["name"], op["type"]
            if name in [n for n, _ in live.values()]:
                continue
            tags = {"added"}
            if name in seen_names:
                tags.add("reused name")
            if op["default"] is None:
                libs.java(do="sql", table=table, sql=f"ALTER TABLE {{table}} ADD COLUMN {name} {t}")
            else:
                libs.java(do="add_default", table=table, name=name, type=t, default=op["default"])
                tags.add("default")
            live[u], history[u] = [name, t], tags
            seen_names.add(name)
        elif kind == "widen" and u in live and widened(live[u][1]):
            name, old = live[u]
            new = widened(old)
            libs.java(do="sql", table=table, sql=f"ALTER TABLE {{table}} ALTER COLUMN {name} TYPE {new}")
            live[u][1] = new
            history[u].add(f"widened {old.split('(')[0]}->{new.split('(')[0]}")
        elif kind == "rename" and u in live:
            libs.java(do="sql", table=table, sql=f"ALTER TABLE {{table}} RENAME COLUMN {live[u][0]} TO {op['name']}")
            live[u][0] = op["name"]
            seen_names.add(op["name"])
            history[u].add("renamed")
        elif kind == "drop" and u in live and len(live) > 1:
            libs.java(do="sql", table=table, sql=f"ALTER TABLE {{table}} DROP COLUMN {live.pop(u)[0]}")
        elif kind == "compact":
            names = [n for n, _ in columns()]
            read = lambda: sorted(libs.java(do="read", table=table, columns=names, predicates=[])["full"], key=str)
            before = read()
            libs.java(do="compact", table=table)
            if read() != before:
                failures.append(("java", "compaction", "changed results", "full read differs after compaction"))
    described = {n: (t, ", ".join(sorted(history[u])) or "unchanged") for u, (n, t) in live.items()}
    return described, failures


def same(rows, wanted, typed, types):
    try:
        return typed(rows, types) == wanted
    except (ValueError, ArithmeticError):
        return False


def parse(kind, value):
    if value is None:
        return None
    if kind in ("int", "bigint"):
        return int(value)
    if kind in ("float", "double"):
        return float(value)
    return Decimal(value) if kind.startswith("decimal") else value


def combine(key, parts):
    """A filter that joins several questions. key: "all" (AND) or "any" (OR)."""
    word = {"all": " AND ", "any": " OR "}[key]
    return {key: parts, "sql": word.join(f"({p['sql']})" for p in parts), "py": word.join(f"({p.get('py', p['sql'])})" for p in parts)}


def parts_of(p):
    return [q for part in p.get("all") or p.get("any") for q in parts_of(part)] if "all" in p or "any" in p else [p]


def matches_row(p, row, names):
    """Without NOT, "unknown" and "false" both leave a row out, so two values are enough."""
    if "all" in p:
        return all(matches_row(q, row, names) for q in p["all"])
    if "any" in p:
        return any(matches_row(q, row, names) for q in p["any"])
    return matches(p, row[names.index(p["column"])])


def matches(p, value):
    if p["op"] == "is_null":
        return value is None
    if p["op"] == "not_null":
        return value is not None
    if value is None:
        return False
    if p["op"] in ("in", "not_in"):
        return (value in [parse(p["type"], v) for v in p["values"]]) == (p["op"] == "in")
    wanted = parse(p["type"], p["value"])
    return {"eq": value == wanted, "gt": value > wanted, "lt": value < wanted,
            "ne": value != wanted, "le": value <= wanted, "ge": value >= wanted}[p["op"]]


def predicates(rng, described, names, java_full):
    out = []
    for i, name in enumerate(names[1:], 1):
        kind = described[name][0]
        out.append({"column": name, "op": "is_null", "sql": f"{name} IS NULL"})
        out.append({"column": name, "op": "not_null", "sql": f"{name} IS NOT NULL"})
        present = sorted({r[i] for r in java_full if r[i] is not None})
        if not present:
            continue
        for op, symbol in (("eq", "="), ("gt", ">"), ("lt", "<")):
            if kind == "string" and op != "eq":
                continue
            value = rng.choice(present)
            literal = f"'{value}'" if kind == "string" else value
            out.append({"column": name, "op": op, "value": value, "type": kind, "sql": f"{name} {symbol} {literal}"})
    for i, name in enumerate(names[1:], 1):  # added later, so the questions above stay the same for a given seed
        kind = described[name][0]
        present = sorted({r[i] for r in java_full if r[i] is not None})
        if present:
            for op in ["ne", "in", "not_in"] + ([] if kind == "string" else ["le", "ge"]):
                values = [rng.choice(present) for _ in range(2 if "in" in op else 1)]
                out.append(question(name, op, kind, values))
    return out


SYMBOLS = {"eq": "=", "gt": ">", "lt": "<", "ne": "!=", "le": "<=", "ge": ">=", "in": "IN", "not_in": "NOT IN"}


def question(name, op, kind, values):
    """One question about a column, in the form every reader understands."""
    if op in ("in", "not_in") and len(set(values)) == 1:  # libraries turn a one-value list into = or !=
        op, values = {"in": "eq", "not_in": "ne"}[op], values[:1]
    literal = [f"'{v}'" if kind == "string" else str(v) for v in values]
    text = f"({', '.join(literal)})" if op in ("in", "not_in") else literal[0]
    out = {"column": name, "op": op, "type": kind, "sql": f"{name} {SYMBOLS[op]} {text}"}
    if op == "not_in":  # PyIceberg keeps nulls here, with or without history. SQL drops them, so say so.
        out["py"] = f"{out['sql']} AND {name} IS NOT NULL"
    return dict(out, values=[str(v) for v in values]) if op in ("in", "not_in") else dict(out, value=str(values[0]))


def check(reader, got, java_full, preds, names, described):
    kinds = ["bigint"] + [described[n][0] for n in names[1:]]

    def typed(rows, types):
        return sorted(([parse(t, v) for t, v in zip(types, r)] for r in rows), key=lambda r: r[0])

    if isinstance(got["full"], dict):
        yield (reader, "full read", "error", got["full"]["error"])
        return
    try:
        full = typed(got["full"], kinds)
    except (ValueError, ArithmeticError) as e:  # a value that cannot belong to the column's type
        yield (reader, "agree", "impossible value", f"{type(e).__name__}: {e}")
        return
    java = typed(java_full, kinds)
    if [r[0] for r in full] != [r[0] for r in java]:
        yield (reader, "agree", "row set", f"{len(full)} rows, Java has {len(java)}")
    else:
        for i, name in enumerate(names[1:], 1):
            bad = sum(a[i] != b[i] for a, b in zip(full, java))
            if bad:
                yield (reader, "agree", described[name][1], f"{name} {kinds[i]}: {bad} values differ from Java")
    for i, name in enumerate(names[1:], 1):
        result = got["project"][name]
        if isinstance(result, dict):
            yield (reader, "project", described[name][1], result["error"])
        elif not same(result, [[r[0], r[i]] for r in full], typed, ["bigint", kinds[i]]):
            yield (reader, "project", described[name][1], f"(id, {name}) differs from full read")
    for p, result in zip(preds, got["filter"]):
        history = described[p["column"]][1]
        if isinstance(result, dict):
            yield (reader, "filter", history, f"{p['sql']}: {result['error']}")
            continue
        i = names.index(p["column"])
        want = [r[0] for r in full if matches(p, r[i])]
        have = sorted(int(v) for v in result)
        if have != want:
            yield (reader, "filter", history, f"{p['sql']}: {len(have)} rows, full read implies {len(want)}")


def run(libs, table, plan):
    described, failures = execute(libs, table, plan)
    names = ["id"] + list(described)
    base = libs.java(do="read", table=table, columns=names, predicates=[])
    preds = predicates(random.Random(1), described, names, base["full"])
    results = {"java": libs.java(do="read", table=table, columns=names, predicates=preds)}
    spec = WORK / "spec.json"
    spec.write_text(json.dumps({"columns": names, "predicates": preds}))
    readers = {"rust": (libs.rust, "fuzz", "read", table, "/out/fuzz/spec.json", "/out/fuzz/rust.json"),
               "py": (libs.py, "python", "/fuzz/py_read.py", table, "/out/fuzz/spec.json", "/out/fuzz/py.json"),
               "duck": (libs.duck, "python", "/fuzz/duck_read.py", table, "/out/fuzz/spec.json", "/out/fuzz/duck.json")}
    for reader, command in readers.items():
        output = WORK / f"{reader}.json"
        output.unlink(missing_ok=True)
        try:
            libs.exec(*command)
            results[reader] = json.loads(output.read_text())
        except RuntimeError as e:
            failures.append((reader, "full read", "error", str(e)))
    for reader, got in results.items():
        failures += list(check(reader, got, results["java"]["full"], preds, names, described))
    return failures


def shrink(libs, plan, key):
    """Drop operations one at a time while the same kind of failure remains."""
    detail, i = None, len(plan["ops"]) - 1
    while i >= 0:
        smaller = dict(plan, ops=plan["ops"][:i] + plan["ops"][i + 1:])
        try:
            same = [f for f in run(libs, "shrink", smaller) if f[:3] == key]
        except RuntimeError:
            same = []
        if same:
            plan, detail = smaller, same[0][3]
        i -= 1
    return plan, detail


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seeds", type=int, default=30)
    parser.add_argument("--start", type=int, default=0, help="first seed")
    parser.add_argument("--rev", default="", help="iceberg-rust commit; default is release 0.11.0")
    args = parser.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    tag = args.rev[:7] or "release"
    libs = Libraries(args.rev)
    found, harness_errors = {}, []
    try:
        for seed in range(args.start, args.start + args.seeds):
            plan, began = generate(seed), time.time()
            try:
                failures = run(libs, f"seed{seed}", plan)
            except RuntimeError as e:
                harness_errors.append((seed, str(e)))
                print(f"seed {seed}: could not run: {e}", flush=True)
                continue
            for f in failures:
                entry = found.setdefault(f[:3], {"seed": seed, "detail": f[3], "plan": plan, "seeds": set()})
                entry["seeds"].add(seed)
            with open(WORK / f"seeds-{tag}.jsonl", "a") as log:
                log.write(json.dumps({"seed": seed, "seconds": round(time.time() - began, 2), "ops": plan["ops"],
                                      "initial": plan["initial"], "failures": failures}) + "\n")
            print(f"seed {seed}: {len(failures)} failed checks", flush=True)
        report = []
        for key, entry in sorted(found.items()):
            plan, detail = shrink(libs, entry["plan"], key)
            report.append({"reader": key[0], "rule": key[1], "column history": key[2], "first seed": entry["seed"],
                           "seeds hit": len(entry["seeds"]), "example": detail or entry["detail"],
                           "minimal": plan})
            print(f"shrunk {key}: {len(entry['plan']['ops'])} -> {len(plan['ops'])} ops", flush=True)
    finally:
        libs.close()
    (WORK / f"report-{tag}-{args.start}.json").write_text(json.dumps(
        {"seeds": args.seeds, "failures": report, "harness errors": harness_errors}, indent=1))
    print(f"\n{len(report)} distinct failures over {args.seeds} seeds, {len(harness_errors)} seeds could not run")
    for r in report:
        steps = [o["op"] + (f"({o['writer']})" if "writer" in o else "") for o in r["minimal"]["ops"]]
        print(f"  {r['reader']:4} {r['rule']:8} [{r['column history']}] seeds={r['seeds hit']}\n"
              f"       {r['example'][:150]}\n       {' > '.join(steps)}")
    return 1 if report or harness_errors else 0


if __name__ == "__main__":
    sys.exit(main())
