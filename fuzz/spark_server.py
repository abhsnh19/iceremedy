"""Long-running Java side of the fuzzer: one JSON command per stdin line, one @@-prefixed reply."""
import json
import sys
import time
import uuid

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.rest", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.rest.type", "rest")
    .config("spark.sql.catalog.rest.uri", "http://rest:8181")
    .config("spark.sql.catalog.rest.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.sql.catalog.rest.cache-enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm


def rows(query):
    return [[None if v is None else str(v) for v in r] for r in spark.sql(query).collect()]


def literal(kind, value):
    lit = jvm.org.apache.iceberg.expressions.Expressions.lit
    if kind in ("int", "bigint"):
        return lit(int(value))
    if kind in ("float", "double"):
        return lit(float(value))
    if kind.startswith("decimal"):
        return lit(jvm.java.math.BigDecimal(value))
    return lit(value)


def iceberg_type(kind):
    types = jvm.org.apache.iceberg.types.Types
    if kind.startswith("decimal"):
        precision, scale = kind[len("decimal("):-1].split(",")
        return types.DecimalType.of(int(precision), int(scale))
    name = {"int": "IntegerType", "bigint": "LongType", "float": "FloatType",
            "double": "DoubleType", "string": "StringType"}[kind]
    return getattr(types, name).get()


def each(java_iterable):
    items = java_iterable.iterator()
    while items.hasNext():
        yield items.next()


def rewrite(name, paths):
    """Rewrites only the named data files, in the table's current schema. No paths: just adds a new snapshot,
    which records the current schema. Every other file stays as it is."""
    spark_table = lambda: jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table, paths = spark_table(), set(paths)
    if not paths:
        table.newFastAppend().commit()
        return {"files": 0, "bytes": 0}
    start, group = table.currentSnapshot(), str(uuid.uuid4())
    chosen, tasks = jvm.java.util.ArrayList(), table.newScan().planFiles()
    for task in each(tasks):
        if task.file().location() in paths:
            chosen.add(task)
    tasks.close()
    if chosen.size() != len(paths):
        raise ValueError(f"found {chosen.size()} of {len(paths)} files")
    # py4j cannot tell SparkTableCache.get() from its get(String), so call it by reflection.
    new_array, lang = spark.sparkContext._gateway.new_array, jvm.java.lang
    loader = lang.Thread.currentThread().getContextClassLoader()
    cache = (lang.Class.forName("org.apache.iceberg.spark.SparkTableCache", True, loader)
             .getMethod("get", new_array(lang.Class, 0)).invoke(None, new_array(lang.Object, 0)))
    staged = jvm.org.apache.iceberg.spark.ScanTaskSetManager.get()
    coordinator = jvm.org.apache.iceberg.spark.FileRewriteCoordinator.get()
    cache.add(group, table)
    staged.stageTasks(table, group, chosen)
    try:
        (spark.read.format("iceberg").option("scan-task-set-id", group).load(group)
         .write.format("iceberg").option("rewritten-file-scan-task-set-id", group).mode("append").save(group))
        commit = table.newRewrite().validateFromSnapshot(start.snapshotId()).dataSequenceNumber(start.sequenceNumber())
        for task in chosen:
            commit.deleteFile(task.file())
            for deleted in each(task.deletes()):  # row deletes for this file were applied by the rewrite
                if str(deleted.format()) == "PUFFIN":
                    commit.deleteFile(deleted)
        for new in each(coordinator.fetchNewFiles(table, group)):
            commit.addFile(new)
        commit.commit()
    finally:
        cache.remove(group)
        staged.removeTasks(table, group)
        coordinator.clearRewrite(table, group)
    return {"files": len(paths), "bytes": sum(t.file().fileSizeInBytes() for t in chosen)}


def handle(c):
    do, table = c["do"], f"rest.fuzz.{c['table']}"
    if do == "create":
        spark.sql("CREATE NAMESPACE IF NOT EXISTS rest.fuzz")
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        cols = ", ".join(f"{n} {t}" for n, t in c["columns"])
        spark.sql(f"CREATE TABLE {table} ({cols}) USING iceberg TBLPROPERTIES "
                  "('format-version'='3', 'write.delete.mode'='merge-on-read')"
                  + (f" PARTITIONED BY ({c['partitioned_by']})" if c.get("partitioned_by") else ""))
    elif do == "append":
        names = [n for n, _ in c["columns"]]
        data = [tuple(r[n] for n in names) for r in c["rows"]]
        frame = spark.createDataFrame(data, ", ".join(f"{n} string" for n in names))
        frame.selectExpr(*[f"CAST({n} AS {t}) AS {n}" for n, t in c["columns"]]).coalesce(1).writeTo(table).append()
    elif do == "sql":
        spark.sql(c["sql"].format(table=table))
    elif do == "query":
        return rows(c["sql"].format(table=table))
    elif do == "add_default":
        java_table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
        java_table.updateSchema().addColumn(
            c["name"], iceberg_type(c["type"]), literal(c["type"], c["default"])).commit()
        spark.sql(f"REFRESH TABLE {table}")
    elif do == "map":
        t = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
        m = json.loads(jvm.org.apache.iceberg.mapping.NameMappingParser.toJson(jvm.org.apache.iceberg.mapping.MappingUtil.create(t.schema())))
        for f in m:
            if f["names"] == ["id"]:
                f["names"] = ["hash"]
        t.updateProperties().set("schema.name-mapping.default", json.dumps(m)).commit()
        spark.sql(f"REFRESH TABLE {table}")
    elif do == "compact":
        spark.sql("CALL rest.system.rewrite_data_files(table => 'fuzz." + c["table"]
                  + "', options => map('rewrite-all', 'true'))").collect()
    elif do == "rewrite":
        began = time.time()
        return dict(rewrite(table, c["paths"]), seconds=round(time.time() - began, 2))
    elif do == "read":
        names = c["columns"]
        return {
            "full": rows(f"SELECT {', '.join(names)} FROM {table}"),
            "project": {n: rows(f"SELECT id, {n} FROM {table}") for n in names if n != "id"},
            "filter": [[r[0] for r in rows(f"SELECT id FROM {table} WHERE {p['sql']}")] for p in c["predicates"]],
        }
    else:
        raise ValueError(do)
    return None


for line in sys.stdin:
    try:
        reply = {"ok": handle(json.loads(line))}
    except Exception as e:
        reply = {"error": str(getattr(e, "java_exception", e)).splitlines()[0][:400]}
    print("@@" + json.dumps(reply), flush=True)
