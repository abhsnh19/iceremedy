"""Real daily files, registered unchanged in an Iceberg table in date order; then detect, explain, predict, repair.
The transaction hash is the row key: the name mapping reads file column `hash` as table column `id`."""
import json, random, sys, time, os
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]; os.chdir(ROOT); sys.path.insert(0, str(ROOT))
import risk, doctor
from risk import fuzz, inspect, suspects, server, files_at_risk, repair, ask
FLAT = [("id","string"),("version","bigint"),("size","bigint"),("block_number","bigint"),("index","bigint"),("virtual_size","bigint"),
        ("lock_time","bigint"),("input_count","bigint"),("output_count","bigint"),("output_value","double"),("block_hash","string"),("date","string")]
ADDED = [("fee","double"),("input_value","double")]
COLS = FLAT + ADDED; NAMES = [n for n, _ in COLS]
T0 = time.time(); say = lambda *a: print(f"{time.time()-T0:5.0f}s", *a, flush=True)
DATA = sorted((ROOT / "data/btc-transactions").glob("*.parquet"))
SETS = [DATA[:4]] + [DATA[i:i+36] for i in range(4, 400, 36)]
import shutil, uuid

OUT = "array<struct<index:bigint,required_signatures:bigint,script_asm:string,script_hex:string,type:string,value:double,address:string>>"
INP = "array<struct<index:bigint,required_signatures:bigint,script_asm:string,script_hex:string,sequence:bigint,spent_output_index:bigint,spent_transaction_hash:string,type:string,value:double,address:string>>"
OTHER = [("txid","string"),("is_coinbase","boolean"),("block_timestamp","timestamp"),("last_modified","timestamp"),("outputs",OUT)]  # in the table, not asked about

def build(libs, t):
    # DROP ... PURGE deletes a table's files, so every build registers its own fresh copies
    home = f"src-{uuid.uuid4().hex[:8]}"
    for i, files in enumerate(SETS):
        d = Path("out/btc") / home / f"b{i:02d}"; d.mkdir(parents=True)
        for f in files: shutil.copy(f, d)
    libs.java(do="create", table=t, columns=FLAT + OTHER); libs.java(do="map", table=t)
    for i in range(len(SETS)):
        if i == 1:
            libs.java(do="sql", table=t, sql="ALTER TABLE {table} ADD COLUMNS (fee double, input_value double, inputs " + INP + ")"); libs.java(do="map", table=t)
        libs.java(do="sql", table=t, sql=f"CALL rest.system.add_files(table => 'fuzz.{t}', source_table => '`parquet`.`file:///out/btc/{home}/b{i:02d}`')")

def truth(libs, t):
    raw = libs.java(do="read", table=t, columns=NAMES, predicates=[])["full"]
    return sorted(([fuzz.parse(k, v) for (_, k), v in zip(COLS, r)] for r in raw), key=lambda r: r[0])

def outcome(a, rows, p):
    if isinstance(a, dict): return "error"
    i = NAMES.index(p["column"])
    return "ok" if sorted(a) == [r[0] for r in rows if fuzz.matches(p, r[i])] else "wrong rows"

def questions(rows):
    out = {}
    for i, (n, k) in enumerate(COLS[1:], 1):
        for op in ("is_null", "not_null"):
            q = {"column": n, "op": op, "sql": f"{n} IS {'NOT ' if op=='not_null' else ''}NULL"}; out[q["sql"]] = q
        vals = sorted({r[i] for r in rows if r[i] is not None}); pick = sorted({vals[round(x*(len(vals)-1)/4)] for x in range(5)})
        for v, w in zip(pick, pick[1:] + pick[:1]):
            for op in ["eq","ne","in","not_in"] + ([] if k == "string" else ["gt","lt","le","ge"]):
                q = fuzz.question(n, op, k, [v, w] if "in" in op else [v]); out[q["sql"]] = q
    return list(out.values())
