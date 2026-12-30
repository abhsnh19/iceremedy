"""PyIceberg writer. Usage: py_write.py <table> append <rows.json> | py_write.py <table> delete <id>"""
import json
import sys

import pyarrow as pa
from pyiceberg.catalog import load_catalog

name, step, arg = sys.argv[1:]
table = load_catalog("rest", type="rest", uri="http://rest:8181").load_table(f"fuzz.{name}")
try:
    if step == "append":
        rows = json.load(open(arg))
        schema = table.schema().as_arrow()
        columns = [pa.array([r[f.name] for r in rows], pa.string()).cast(f.type) for f in schema]
        table.append(pa.Table.from_arrays(columns, schema=schema))
    else:
        table.delete(f"id = {int(arg)}")
except Exception as e:
    sys.exit(f"{type(e).__name__}: {e}"[:400])
