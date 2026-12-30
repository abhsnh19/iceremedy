"""Java side of sequence 2. Usage: seq2.py <setup|append|read> <table>"""
import json
import sys

from pyspark.sql import SparkSession

from queries import COLUMNS, QUERIES, SINGLE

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


def dump(file, value):
    with open(f"/out/{file}", "w") as f:
        json.dump(value, f, default=str)


def collect(columns, where="true"):
    return [list(r) for r in spark.sql(f"SELECT {', '.join(columns)} FROM {table} WHERE {where}").collect()]


def attempt(read):
    try:
        return read()
    except Exception as e:  # a failed read is a result, not a harness crash
        return {"error": str(e).splitlines()[0][:500]}


def evolve():
    for column, new_type in (("qty", "BIGINT"), ("ratio", "DOUBLE"), ("amount", "DECIMAL(18,2)")):
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} TYPE {new_type}")
    spark.sql(f"ALTER TABLE {table} RENAME COLUMN name TO title")
    spark.sql(f"ALTER TABLE {table} DROP COLUMN gone")
    spark.sql(f"ALTER TABLE {table} ADD COLUMN gone STRING")

    # Spark SQL has no route to initial-default here, so use the Java API.
    jvm = spark._jvm
    java_table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    types = jvm.org.apache.iceberg.types.Types
    lit = jvm.org.apache.iceberg.expressions.Expressions.lit
    (java_table.updateSchema()
        .addColumn("tier", types.StringType.get(), lit("bronze"))
        .addColumn("score", types.LongType.get(), lit(7))
        .commit())

    # The spec allows date -> timestamp in v3. Record whether Java lets us do it.
    java_table.refresh()
    try:
        java_table.updateSchema().updateColumn("d", types.TimestampType.withoutZone()).commit()
        result = "accepted"
    except Exception as e:
        result = "rejected: " + str(getattr(e, "java_exception", e)).splitlines()[0][:300]
    dump(f"{name}.date_promotion.json", result)


if step == "setup":
    spark.sql("CREATE NAMESPACE IF NOT EXISTS rest.demo")
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, qty INT, ratio FLOAT, amount DECIMAL(9,2), name STRING, "
        "d DATE, gone STRING) USING iceberg TBLPROPERTIES "
        "('format-version'='3', 'write.delete.mode'='merge-on-read')"
    )
    for start in (0, 500):
        spark.range(start, start + 500).selectExpr(
            "id", "CAST(id AS INT) AS qty", "CAST(id / 2.0 AS FLOAT) AS ratio",
            "CAST(id + 0.25 AS DECIMAL(9,2)) AS amount", "concat('n', id) AS name",
            "date_add(DATE'2026-01-01', CAST(id % 30 AS INT)) AS d", "'old' AS gone",
        ).coalesce(1).writeTo(table).append()
    spark.sql(f"DELETE FROM {table} WHERE id % 10 = 3")
    evolve()
elif step == "append":
    spark.range(1000, 1500).selectExpr(
        "id", "id AS qty", "CAST(id / 2.0 AS DOUBLE) AS ratio", "CAST(id + 0.25 AS DECIMAL(18,2)) AS amount",
        "concat('n', id) AS title", "date_add(DATE'2026-01-01', CAST(id % 30 AS INT)) AS d",
        "'new' AS gone", "'gold' AS tier", "CAST(100 AS BIGINT) AS score",
    ).coalesce(1).writeTo(table).append()
elif step == "read":
    dump(f"{name}.java.json", {
        "full": attempt(lambda: collect(COLUMNS)),
        "single": {c: attempt(lambda: collect(["id", c])) for c in SINGLE},
        "filters": {q: attempt(lambda: [r[0] for r in collect(["id"], sql)]) for q, sql in QUERIES.items()},
    })
else:
    sys.exit(f"unknown step {step}")
spark.stop()
