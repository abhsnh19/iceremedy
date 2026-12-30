"""PyIceberg reader for the fuzzer. Usage: py_read.py <table> <spec.json> <out.json>"""
import json
import sys

from pyiceberg.catalog import load_catalog

name, spec_path, out_path = sys.argv[1:]
spec = json.load(open(spec_path))
table = load_catalog("rest", type="rest", uri="http://rest:8181").load_table(f"fuzz.{name}")


def read(columns, where=None):
    try:
        kwargs = {"selected_fields": tuple(columns)}
        if where:
            kwargs["row_filter"] = where
        data = table.scan(**kwargs).to_arrow().to_pylist()
        return [[None if r[c] is None else str(r[c]) for c in columns] for r in data]
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"[:400]}


def ids(result):
    return result if isinstance(result, dict) else [r[0] for r in result]


with open(out_path, "w") as f:
    json.dump({
        "full": read(spec["columns"]),
        "project": {c: read(["id", c]) for c in spec["columns"] if c != "id"},
        "filter": [ids(read(["id"], p.get("py", p["sql"]))) for p in spec["predicates"]],
    }, f)
