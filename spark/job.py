"""Java side of the harness. Usage: job.py <setup|append|read> <table>"""
import json
import sys
import urllib.request

from pyspark.sql import SparkSession

step, name = sys.argv[1], sys.argv[2]
spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.rest", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.rest.type", "rest")
    .config("spark.sql.catalog.rest.uri", "http://rest:8181")
    .config("spark.sql.catalog.rest.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.sql.catalog.rest.cache-enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
table = f"rest.demo.{name}"


def rows(query):
    return [r.asDict() for r in spark.sql(query).collect()]


def insert(start, end, src):
    spark.range(start, end).selectExpr("id", f"'{src}' AS src").coalesce(1).writeTo(table).append()


def dump(label):
    meta = json.load(urllib.request.urlopen(f"http://rest:8181/v1/namespaces/demo/tables/{name}"))["metadata"]
    current = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
    state = {
        "rows": rows(f"SELECT id, src, _row_id AS row_id, _last_updated_sequence_number AS seq FROM {table}"),
        "delete_files": rows(f"SELECT file_path, file_format, record_count, referenced_data_file FROM {table}.delete_files"),
        "data_files": [r["file_path"] for r in rows(f"SELECT file_path FROM {table}.data_files")],
        "format_version": meta["format-version"],
        "next_row_id": meta.get("next-row-id"),
        "summary": current["summary"],
    }
    with open(f"/out/{name}.{label}.json", "w") as f:
        json.dump(state, f, indent=1, default=str)


if step == "setup":
    spark.sql("CREATE NAMESPACE IF NOT EXISTS rest.demo")
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, src STRING) USING iceberg TBLPROPERTIES ("
        "'format-version'='3', 'write.delete.mode'='merge-on-read')"
    )
    insert(0, 500, "spark")
    insert(500, 1000, "spark")
    spark.sql(f"DELETE FROM {table} WHERE id % 10 = 3")
    dump("before")
elif step == "append":
    insert(1000, 1500, "writer")
elif step == "read":
    dump("after")
else:
    sys.exit(f"unknown step {step}")
spark.stop()
