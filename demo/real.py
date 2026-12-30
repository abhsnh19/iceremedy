"""The Bitcoin table of the demo: 400 real daily files, registered unchanged, in date order.

The files come from the AWS Public Blockchain Data (s3://aws-public-blockchain/v1.0/btc/transactions/).
They carry no Iceberg column ids, so the table maps columns by name; file column `hash` is the row key `id`.
"""
import json
import shutil
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import fuzz

DATA = Path(__file__).resolve().parents[1] / "data" / "btc-transactions"
TABLE = "btc"
SHOWN = [["id", "string"], ["fee", "double"], ["input_value", "double"], ["output_value", "double"]]
KINDS = dict(SHOWN)
SIDE = "index:bigint,required_signatures:bigint,script_asm:string,script_hex:string"
FIRST = [["id", "string"], ["version", "bigint"], ["size", "bigint"], ["block_number", "bigint"], ["index", "bigint"],
         ["virtual_size", "bigint"], ["lock_time", "bigint"], ["input_count", "bigint"], ["output_count", "bigint"],
         ["output_value", "double"], ["block_hash", "string"], ["date", "string"], ["txid", "string"], ["is_coinbase", "boolean"],
         ["block_timestamp", "timestamp"], ["last_modified", "timestamp"],
         ["outputs", f"array<struct<{SIDE},type:string,value:double,address:string>>"]]
LATER = (f"fee double, input_value double, inputs array<struct<{SIDE},sequence:bigint,spent_output_index:bigint,"
         "spent_transaction_hash:string,type:string,value:double,address:string>>")
BEFORE = 4  # the fifth file is the first one with the new columns
OPS = ["eq", "ne", "gt", "ge", "lt", "le", "in", "not_in"]
VALUES = {"fee": {"lt": ["0.01"], "ge": ["0.01"], "in": ["0.0", "1.0"], "not_in": ["0.0", "1.0"], "": ["0.0"]},
          "input_value": {"in": ["50.0", "100.0"], "not_in": ["50.0", "100.0"], "": ["50.0"]},
          "output_value": {"in": ["50.0", "100.0"], "not_in": ["50.0", "100.0"], "": ["50.0"]}}


def questions():
    out = []
    for name, by_op in VALUES.items():
        out += [fuzz.question(name, op, KINDS[name], by_op.get(op, by_op[""])) for op in OPS]
        out += [{"column": name, "op": op, "sql": f"{name} IS {word}"} for op, word in (("is_null", "NULL"), ("not_null", "NOT NULL"))]
    return out


class Real:
    """Builds the table once and keeps the answers, because each question reads 400 files."""

    def __init__(self, libs, readers):
        self.libs, self.readers = libs, readers
        self.start, self.rows, self.home, self.days = None, None, None, None
        self.repaired, self.cache = False, {}

    # ---------- the table ----------

    def build(self, say):
        files = sorted(DATA.glob("*.parquet"))
        if len(files) != 400:
            raise ValueError(f"Expected 400 files in {DATA}, found {len(files)}. Run: python3 data/download_btc.py")
        say("Registering 400 real files")
        # Dropping a table deletes its files, so each build registers fresh copies.
        top = fuzz.WORK.parent / "btc"
        shutil.rmtree(top, ignore_errors=True)
        home = f"src-{uuid.uuid4().hex[:8]}"
        parts = {"a": files[:BEFORE], "b": files[BEFORE:]}
        for part, chosen in parts.items():
            (top / home / part).mkdir(parents=True)
            for f in chosen:
                shutil.copy(f, top / home / part)
        java = self.libs.java
        java(do="create", table=TABLE, columns=FIRST)
        java(do="map", table=TABLE)
        for part in parts:
            if part == "b":
                java(do="sql", table=TABLE, sql=f"ALTER TABLE {{table}} ADD COLUMNS ({LATER})")
                java(do="map", table=TABLE)
            java(do="sql", table=TABLE, sql=f"CALL rest.system.add_files(table => 'fuzz.{TABLE}', "
                                            f"source_table => '`parquet`.`file:///out/btc/{home}/{part}`')")
        say("Reading the rows with Java")
        self.rows = self.read_rows()
        where = java(do="query", table=TABLE, sql="SELECT id, _file FROM {table}")
        self.days = sorted({self.day(path) for _, path in where})
        number = {d: i for i, d in enumerate(self.days)}
        self.home = {i: number[self.day(path)] for i, path in where}
        self.start = self.snapshot()

    @staticmethod
    def day(path):
        return path.rsplit("/", 1)[-1][:10]

    def snapshot(self):
        return self.libs.java(do="query", table=TABLE, sql="SELECT snapshot_id FROM {table}.refs WHERE name = 'main'")[0][0]

    def read_rows(self):
        got = self.libs.java(do="read", table=TABLE, columns=[n for n, _ in SHOWN], predicates=[])["full"]
        return sorted([[fuzz.parse(k, v) for (_, k), v in zip(SHOWN, r)] for r in got], key=lambda r: r[0])

    def original(self, say):
        """The table before any repair. Going back uses Iceberg's own snapshots."""
        if self.start is None:
            self.build(say)
        elif self.repaired:
            say("Going back to the snapshot before the repair")
            self.libs.java(do="sql", table=TABLE, sql=f"CALL rest.system.rollback_to_snapshot('fuzz.{TABLE}', {self.start})")
            if self.snapshot() != self.start:
                raise RuntimeError("The table did not go back to its first snapshot.")
            self.cache = {}
        self.repaired = False

    # ---------- the four steps ----------

    def ask(self, preds):
        """Answers for the questions not asked yet, every reader at once."""
        def one(reader):
            new = [p for p in preds if (reader, p["sql"]) not in self.cache]
            if not new:
                return
            try:
                got = self.libs.read(reader, TABLE, {"columns": ["id"], "predicates": new})["filter"]
            except RuntimeError as e:
                got = [{"error": str(e)}] * len(new)
                self.cache.update({(reader, p["sql"]): a for p, a in zip(new, got)})
                return
            for p, a in zip(new, got):
                self.cache[reader, p["sql"]] = a if isinstance(a, dict) else self.judge(p, a)
        with ThreadPoolExecutor(len(self.readers)) as pool:
            list(pool.map(one, self.readers))

    def judge(self, p, answer):
        """Compares an answer with the rows and sums it up per file: one character for each of the 400 files."""
        at = [n for n, _ in SHOWN].index(p["column"])
        want, got = {r[0] for r in self.rows if fuzz.matches(p, r[at])}, set(answer)
        cells = ["."] * len(self.days)
        for ids, mark in ((want & got, "y"), (want - got, "m"), (got - want, "x")):
            for i in ids:
                cells[self.home[i]] = mark
        return {"n": len(answer), "extra": len(answer) - len(want & got), "missing": len(want - got), "cells": "".join(cells)}

    def result(self, question, say):
        import risk
        preds = questions()
        if question:
            preds = [question] + [p for p in preds if p["sql"] != question["sql"]]
        say("Asking each library about 400 files")
        self.ask(preds)
        say("Reading the metadata")
        rules, meta = json.loads(risk.RULES.read_text()), risk.inspect(self.libs, TABLE)
        lacks = {self.day(p) for p, f in risk.suspects(meta, "fee")[0].items() if "missing" in f["suspects"]}
        answers = {r: [self.cache[r, p["sql"]] for p in preds] for r in self.readers}
        wrong = lambda a: "error" in a or a["extra"] or a["missing"]
        return {
            "real": True, "columns": SHOWN, "total": len(self.rows), "files": len(meta["files"]),
            "rows": [[None if v is None else str(v) for v in r] for r in self.rows if r[1] is not None][:100]
                    + [[None if v is None else str(v) for v in r] for r in self.rows if r[1] is None][:100],
            "questions": [p["sql"] for p in preds], "predicates": preds, "days": self.days, "lacks": sorted(lacks),
            "answers": answers, "fullErrors": {},
            "findings": [{"reader": r, "rule": "filter", "history": "", "question": i,
                          "detail": f"{p['sql']}: " + (a["error"] if "error" in a else
                                                       f"{a['n']} rows, full read implies {a['n'] - a['extra'] + a['missing']}")}
                         for r in self.readers for i, (p, a) in enumerate(zip(preds, answers[r])) if wrong(a)],
            "risk": {r: [len(risk.files_at_risk(rules, r, meta, p["column"], p)) for p in preds] for r in risk.READERS}}

    def explain(self, doctor, reader, question, say):
        columns = [["id", "string"], [question["column"], KINDS[question["column"]]]]
        say("Making a clean copy of the table")
        doctor.copy_clean(TABLE, columns)
        say("Tracing wrong rows to files")
        found = doctor.explain(TABLE, reader, question, columns, say)
        if found:
            for f in found.get("files", []):
                f["day"] = self.day(f.pop("path"))
            found.get("files", []).sort(key=lambda f: f["day"])
        return found

    def repair(self, reader, question, everything, say):
        import risk
        rules, meta = json.loads(risk.RULES.read_text()), risk.inspect(self.libs, TABLE)
        columns = [n for n, _ in SHOWN[1:]] if everything else [question["column"]]
        chosen = set().union(*[risk.files_at_risk(rules, reader, meta, c, None if everything else question, ignore={risk.LATE})
                               for c in columns])
        say(f"Rewriting {len(chosen)} of {len(meta['files'])} files")
        self.repaired, self.cache = True, {}  # set first, so a failed rewrite is undone by the next request
        self.libs.java(do="rewrite", table=TABLE, paths=sorted(chosen))
        say("Checking that the rows are the same")
        if self.read_rows() != self.rows:
            raise RuntimeError("The rows changed during the repair.")
        files = sorted(({"day": self.day(f["path"]), "rows": f["rows"], "rewritten": f["path"] in chosen} for f in meta["files"]),
                       key=lambda f: f["day"])
        return self.result(question, say), files
