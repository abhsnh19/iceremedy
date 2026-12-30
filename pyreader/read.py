"""PyIceberg side of the harness (read only). Usage: read.py <table>"""
import json
import sys

from pyiceberg.catalog import load_catalog

name = sys.argv[1]
table = load_catalog("rest", type="rest", uri="http://rest:8181").load_table(f"demo.{name}")
data = table.scan(selected_fields=("id", "src")).to_arrow()
with open(f"/out/{name}.py.json", "w") as f:
    json.dump({"rows": [[r["id"], r["src"]] for r in data.to_pylist()]}, f)
