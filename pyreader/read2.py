"""PyIceberg side of sequence 2 (read only). Usage: read2.py <table>"""
import json
import sys

from pyiceberg.catalog import load_catalog

from queries import COLUMNS, QUERIES, SINGLE

name = sys.argv[1]
table = load_catalog("rest", type="rest", uri="http://rest:8181").load_table(f"demo.{name}")


def collect(columns, where=None):
    kwargs = {"selected_fields": tuple(columns)}
    if where:
        kwargs["row_filter"] = where
    return [[r[c] for c in columns] for r in table.scan(**kwargs).to_arrow().to_pylist()]


def attempt(read):
    try:
        return read()
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}"[:500]}


out = {
    "full": attempt(lambda: collect(COLUMNS)),
    "single": {c: attempt(lambda: collect(["id", c])) for c in SINGLE},
    "filters": {q: attempt(lambda: [r[0] for r in collect(["id"], w)]) for q, w in QUERIES.items()},
}
with open(f"/out/{name}.py.json", "w") as f:
    json.dump(out, f, default=str)
