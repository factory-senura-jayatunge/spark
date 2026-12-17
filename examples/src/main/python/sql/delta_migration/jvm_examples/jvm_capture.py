#!/usr/bin/env python3
"""Read-only capture of every table the JVM Hive examples leave behind.

Run it in the example's working directory (same metastore_db and spark-warehouse) and in the
same /tmp the example saw, because hive_bigints points at /tmp/parquet_data. For each table in
the default database it records the full rows (string columns also as hex of their stored
bytes), the count, the schema, DESCRIBE FORMATTED facts, the partitions and the files. For the
src table it also runs the queries the examples run: COUNT(*), every key count, the
key < 10 filter and the join with records (keys 1..N as INT, N given by --records-max).
Nothing is sampled.

With --delta it reads the Delta versions' tables instead: every table in --schema, each read
from its Delta path (not through the catalog), with its history and the row count at every
version. --setup only creates the schema. Both use the Derby metastore and warehouse given on
the command line and the Delta jars in PILOT_DELTA_JARS.
"""
import argparse
import json
import os
import sys
from urllib.parse import unquote, urlparse

sys.dont_write_bytecode = True
from pyspark.sql import SparkSession  # noqa: E402


def list_dir(path):
    out = []
    for d, dirs, files in os.walk(path):
        dirs.sort()
        for f in sorted(files):
            p = os.path.join(d, f)
            out.append([os.path.relpath(p, path), os.path.getsize(p)])
    return out


def formatted(spark, table):
    info = {}
    for r in spark.sql("DESCRIBE FORMATTED %s" % table).collect():
        name = (r["col_name"] or "").strip()
        if name and name not in info:
            info[name] = (r["data_type"] or "").strip()
    return info


def table_rows(spark, table):
    df = spark.table(table)
    cols = df.schema.fields
    exprs = []
    for f in cols:
        exprs.append("`%s`" % f.name)
        if f.dataType.simpleString() == "string":
            exprs.append("hex(`%s`) AS `%s__hex`" % (f.name, f.name))
    rows = [list(r) for r in df.selectExpr(*exprs).collect()]
    return [f.name for f in cols], df.schema.simpleString(), rows


def src_queries(spark, table, records_max):
    q = lambda s: spark.sql(s.format(t=table)).collect()  # noqa: E731
    freq = [[r["key"], r["n"]] for r in q("SELECT key, COUNT(*) AS n FROM {t} GROUP BY key")]
    filt = q("SELECT key, value FROM {t} WHERE key < 10 ORDER BY key")
    records = spark.createDataFrame(
        [(i, "val_%d" % i) for i in range(1, records_max + 1)], "key INT, value STRING"
    )
    records.createOrReplaceTempView("records")
    jdf = spark.sql("SELECT * FROM records r JOIN {t} s ON r.key = s.key".format(t=table))
    return {
        "count": q("SELECT COUNT(*) AS c FROM {t}")[0]["c"],
        "frequencies": sorted(freq),
        "filtered": [[r["key"], r["value"]] for r in filt],
        "joined": [list(r) for r in jdf.collect()],
        "join_schema": jdf.schema.simpleString(),
        "records_max": records_max,
    }


def capture(a):
    builder = (
        SparkSession.builder.appName("capture-jvm-example")
        .config("spark.sql.warehouse.dir", os.path.abspath("spark-warehouse"))
        .enableHiveSupport()
    )
    spark = builder.getOrCreate()
    res = {"spark_version": spark.version, "databases": [], "tables": {}}
    res["databases"] = sorted(r[0] for r in spark.sql("SHOW DATABASES").collect())
    names = sorted(
        r["tableName"]
        for r in spark.sql("SHOW TABLES IN default").collect()
        if not r["isTemporary"]
    )
    for name in names:
        t = "default.%s" % name
        info = formatted(spark, t)
        loc = info.get("Location", "")
        path = unquote(urlparse(loc).path) if loc else ""
        cols, schema, rows = table_rows(spark, t)
        entry = {
            "columns": cols,
            "schema": schema,
            "rows": rows,
            "count": len(rows),
            "type": info.get("Type"),
            "provider": info.get("Provider"),
            "serde": info.get("Serde Library"),
            "input_format": info.get("InputFormat"),
            "location": loc,
            "files": list_dir(path) if path and os.path.isdir(path) else None,
        }
        part_cols = [col.name for col in spark.catalog.listColumns(t) if col.isPartition]
        if part_cols:
            entry["partition_columns"] = part_cols
            entry["partitions"] = sorted(
                r[0] for r in spark.sql("SHOW PARTITIONS %s" % t).collect()
            )
        if name == "src":
            entry["queries"] = src_queries(spark, t, a.records_max)
        res["tables"][name] = entry
    spark.stop()
    return res


def delta_session(a):
    jars = os.environ.get("PILOT_DELTA_JARS")
    if not jars:
        raise SystemExit("PILOT_DELTA_JARS is not set")
    url = "jdbc:derby:;databaseName=%s;create=true" % os.path.abspath(a.metastore_db)
    return (
        SparkSession.builder.appName("capture-jvm-delta-example")
        .config("spark.jars", jars)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", os.path.abspath(a.warehouse))
        .config("spark.hadoop.javax.jdo.option.ConnectionURL", url)
        .enableHiveSupport()
        .getOrCreate()
    )


def capture_delta(a):
    """Every table in the schema, read from its Delta path rather than through the catalog."""
    spark = delta_session(a)
    res = {"spark_version": spark.version, "schema": a.schema, "tables": {}}
    res["databases"] = sorted(r[0] for r in spark.sql("SHOW DATABASES").collect())
    if a.schema not in res["databases"]:
        spark.stop()
        return res
    names = sorted(
        r["tableName"]
        for r in spark.sql("SHOW TABLES IN spark_catalog.%s" % a.schema).collect()
        if not r["isTemporary"]
    )
    for name in names:
        t = "spark_catalog.%s.%s" % (a.schema, name)
        info = formatted(spark, t)
        detail = spark.sql("DESCRIBE DETAIL %s" % t).collect()[0]
        loc = detail["location"]
        path = unquote(urlparse(loc).path)
        df = spark.read.format("delta").load(path)
        view = "cap_%s" % name
        df.createOrReplaceTempView(view)
        cols, schema, rows = table_rows(spark, view)
        part_cols = list(detail["partitionColumns"] or [])
        hist = spark.sql("DESCRIBE HISTORY delta.`%s`" % path).orderBy("version").collect()
        entry = {
            "columns": cols,
            "schema": schema,
            "catalog_schema": spark.table(t).schema.simpleString(),
            "rows": rows,
            "count": len(rows),
            "type": info.get("Type"),
            "provider": info.get("Provider"),
            "format": detail["format"],
            "location": loc,
            "num_files": detail["numFiles"],
            "files": list_dir(path) if os.path.isdir(path) else None,
            "history": [
                {
                    "version": h["version"],
                    "operation": h["operation"],
                    "operationParameters": dict(h["operationParameters"] or {}),
                    "operationMetrics": dict(h["operationMetrics"] or {}),
                    "rows_at_version": spark.read.format("delta")
                    .option("versionAsOf", h["version"])
                    .load(path)
                    .count(),
                }
                for h in hist
            ],
        }
        if part_cols:
            entry["partition_columns"] = part_cols
            exprs = ", ".join("`%s`" % c for c in part_cols)
            entry["partitions"] = sorted(
                "/".join("%s=%s" % (c, r[c]) for c in part_cols)
                for r in df.selectExpr(exprs).distinct().collect()
            )
        if name == a.src_table:
            entry["queries"] = src_queries(spark, view, a.records_max)
        res["tables"][name] = entry
    spark.stop()
    return res


def setup_delta(a):
    spark = delta_session(a)
    spark.sql("CREATE SCHEMA IF NOT EXISTS spark_catalog.%s" % a.schema)
    res = {
        "schema": a.schema,
        "databases": sorted(r[0] for r in spark.sql("SHOW DATABASES").collect()),
    }
    spark.stop()
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--records-max", type=int, default=100)
    ap.add_argument("--delta", action="store_true", help="read Delta tables in --schema")
    ap.add_argument("--setup", action="store_true", help="only create --schema (Delta session)")
    ap.add_argument("--schema", default="pilot_schema")
    ap.add_argument("--src-table", default="pilot_src")
    ap.add_argument("--warehouse", default="warehouse")
    ap.add_argument("--metastore-db", default="metastore_db")
    a = ap.parse_args()
    res = setup_delta(a) if a.setup else capture_delta(a) if a.delta else capture(a)
    with open(a.out, "w") as f:
        json.dump(res, f, indent=1)
    print("captured %d tables -> %s" % (len(res.get("tables", {})), a.out))


if __name__ == "__main__":
    main()
