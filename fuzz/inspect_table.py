"""What a table's metadata says about each data file. Reads no data files. Usage: inspect_table.py <table>"""
import json
import sys

from pyiceberg.catalog import load_catalog
from pyiceberg.manifest import DataFileContent

table = load_catalog("rest", type="rest", uri="http://rest:8181").load_table(f"fuzz.{sys.argv[1]}")
meta = table.metadata
snapshot = table.current_snapshot()
schema_of = {s.snapshot_id: s.schema_id for s in meta.snapshots}
age = {s.snapshot_id: i for i, s in enumerate(meta.snapshots)}
fields = lambda schema: {f.field_id: {"name": f.name, "type": str(f.field_type),
                                      "default": None if f.initial_default is None else str(f.initial_default)}
                         for f in schema.fields}
files, deletes = [], {}
for manifest in snapshot.manifests(table.io) if snapshot else []:
    for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
        f = entry.data_file
        if f.content != DataFileContent.DATA:
            deletes[getattr(f, "referenced_data_file", None) or "?"] = f.record_count
            continue
        files.append({"path": f.file_path, "rows": f.record_count, "spec": f.spec_id if f.spec_id is not None else manifest.partition_spec_id,
                      "snapshot": entry.snapshot_id, "order": age.get(entry.snapshot_id, 0), "schema": schema_of.get(entry.snapshot_id),
                      "fields": sorted((f.value_counts or {}).keys()),
                      "bound_bytes": {k: len(v) for k, v in (f.lower_bounds or {}).items()}})
for f in files:
    f["deleted"] = deletes.get(f["path"], 0)
print("@@" + json.dumps({
    "files": files, "unmatched_deletes": deletes.get("?", 0),
    "schemas": {s.schema_id: fields(s) for s in meta.schemas},
    "current_schema": meta.current_schema_id, "default_spec": meta.default_spec_id,
    "snapshot": snapshot.snapshot_id if snapshot else None, "snapshot_schema": snapshot.schema_id if snapshot else None}))
