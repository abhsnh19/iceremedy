"""DuckDB reader for the fuzzer. Usage: duck_read.py <table> <spec.json> <out.json>
PyIceberg is used only to ask the catalog where the current metadata file is."""
import json
import sys

import duckdb
from pyiceberg.catalog import load_catalog

name, spec_path, out_path = sys.argv[1:]
spec = json.load(open(spec_path))
meta = load_catalog("rest", type="rest", uri="http://rest:8181").load_table(f"fuzz.{name}").metadata_location
con = duckdb.connect()
con.execute("LOAD iceberg")
source = f"iceberg_scan('{meta.removeprefix('file://')}')"


def read(columns, where=None):
    try:
        got = con.execute(f"SELECT {', '.join(columns)} FROM {source}" + (f" WHERE {where}" if where else "")).fetchall()
        return [[None if v is None else str(v) for v in r] for r in got]
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"[:400]}


def ids(result):
    return result if isinstance(result, dict) else [r[0] for r in result]


with open(out_path, "w") as f:
    json.dump({
        "full": read(spec["columns"]),
        "project": {c: read(["id", c]) for c in spec["columns"] if c != "id"},
        "filter": [ids(read(["id"], p["sql"])) for p in spec["predicates"]],
    }, f)
