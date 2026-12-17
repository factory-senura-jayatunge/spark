#!/usr/bin/env python3
"""Read-only capture of every table the JVM Hive examples leave behind.

Run it in the example's working directory (same metastore_db and spark-warehouse) and in the
same /tmp the example saw, because hive_bigints points at /tmp/parquet_data. For each table in
the default database it records the full rows (string columns also as hex of their stored
bytes), the count, the schema, DESCRIBE FORMATTED facts, the partitions and the files. For the
src table it also runs the queries the examples run: COUNT(*), every key count, the
key < 10 filter and the join with records (keys 1..N as INT, N given by --records-max).
Nothing is sampled.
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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--records-max", type=int, required=True)
    a = ap.parse_args()
    res = capture(a)
    with open(a.out, "w") as f:
        json.dump(res, f, indent=1)
    print("captured %d tables -> %s" % (len(res["tables"]), a.out))


if __name__ == "__main__":
    main()
