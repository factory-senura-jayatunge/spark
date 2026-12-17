#!/usr/bin/env python3
"""Read-only Spark captures for the engine reconciliation.

  hive  --out F            run in the hive.py working directory; reads table src
                           from the same Derby metastore and spark-warehouse
  delta --table T --out F  reads Delta table T through the Hive metastore in the
                           working directory: rows, history and every version
  delta-setup --schema S   creates schema S in that metastore (no table)
  probe --input I --out F  how Spark's text reader, split and INT casts see each line

Every query mirrors hive.py: COUNT(*), WHERE key < 10 ORDER BY key, and the join
with records (Python ints 1..100, so LongType) ON r.key = s.key. Full results are
collected; nothing is sampled. Delta jars come from PILOT_DELTA_JARS when set,
otherwise from configure_spark_with_delta_pip.
"""
import argparse
import json
import os
import sys
from urllib.parse import urlparse, unquote

sys.dont_write_bytecode = True
from pyspark.sql import Row, SparkSession  # noqa: E402


def delta_builder(builder):
    jars = os.environ.get("PILOT_DELTA_JARS")
    builder = builder.config(
        "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
    ).config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    if jars:
        return builder.config("spark.jars", jars)
    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder)


def queries(spark, src_view="src"):
    q = lambda s: spark.sql(s.format(src=src_view)).collect()  # noqa: E731
    rows = [[r["key"], r["value"]] for r in q("SELECT key, value FROM {src}")]
    # Collected strings are decoded, which turns invalid UTF-8 into U+FFFD on both engines.
    # hex(value) shows the stored bytes themselves.
    rows_hex = [[r["key"], r["vh"]] for r in q("SELECT key, hex(value) AS vh FROM {src}")]
    count = q("SELECT COUNT(*) AS c FROM {src}")[0]["c"]
    freq = [
        [r["key"], r["n"]]
        for r in q("SELECT key, COUNT(*) AS n FROM {src} GROUP BY key ORDER BY key")
    ]
    filt = q("SELECT key, value FROM {src} WHERE key < 10 ORDER BY key")
    Record = Row("key", "value")
    records = spark.createDataFrame([Record(i, "val_" + str(i)) for i in range(1, 101)])
    records.createOrReplaceTempView("records")
    jdf = spark.sql("SELECT * FROM records r JOIN {src} s ON r.key = s.key".format(src=src_view))
    joined = [list(r) for r in jdf.collect()]
    return {
        "rows": rows,
        "rows_hex": rows_hex,
        "count": count,
        "frequencies": freq,
        "filtered": [[r["key"], r["value"]] for r in filt],
        "printed": ["Key: %d, Value: %s" % (r["key"], r["value"]) for r in filt],
        "joined": joined,
        "meta": {
            "spark_version": spark.version,
            "src_schema": spark.table(src_view).schema.simpleString(),
            "records_schema": records.schema.simpleString(),
            "join_schema": jdf.schema.simpleString(),
        },
    }


def list_dir(path):
    out = []
    for d, dirs, files in os.walk(path):
        dirs.sort()
        for f in sorted(files):
            p = os.path.join(d, f)
            out.append([os.path.relpath(p, path), os.path.getsize(p)])
    return out


def capture_hive(a):
    spark = (
        SparkSession.builder.appName("capture-hive")
        .config("spark.sql.warehouse.dir", os.path.abspath("spark-warehouse"))
        .enableHiveSupport()
        .getOrCreate()
    )
    res = queries(spark)
    info = {
        r["col_name"].strip(): (r["data_type"] or "").strip()
        for r in spark.sql("DESCRIBE FORMATTED src").collect()
    }
    loc = info.get("Location", "")
    path = unquote(urlparse(loc).path) if loc else ""
    res["meta"].update(
        {
            "location": loc,
            "serde": info.get("Serde Library"),
            "input_format": info.get("InputFormat"),
            "provider": info.get("Provider"),
            "table_files": list_dir(path) if path and os.path.isdir(path) else None,
        }
    )
    spark.stop()
    return res


def delta_session(a, name):
    return delta_builder(
        SparkSession.builder.appName(name)
        .config("spark.sql.warehouse.dir", os.path.abspath(a.warehouse))
        .enableHiveSupport()
    ).getOrCreate()


def delta_setup(a):
    spark = delta_session(a, "delta-setup")
    spark.sql("CREATE SCHEMA IF NOT EXISTS %s" % a.schema)
    res = {"schema": a.schema, "schemas": [r[0] for r in spark.sql("SHOW SCHEMAS").collect()]}
    spark.stop()
    return res


def capture_delta(a):
    spark = delta_session(a, "capture-delta")
    if not spark.catalog.tableExists(a.table):
        spark.stop()
        return {"exists": False, "table": a.table}
    detail = spark.sql("DESCRIBE DETAIL %s" % a.table).collect()[0]
    path = unquote(urlparse(detail["location"]).path)
    spark.read.format("delta").load(path).createOrReplaceTempView("src")
    res = queries(spark)
    res["exists"] = True
    res["meta"]["detail"] = {
        "format": detail["format"],
        "location": detail["location"],
        "numFiles": detail["numFiles"],
    }
    res["meta"]["catalog_schema"] = spark.table(a.table).schema.simpleString()
    hist = spark.sql("DESCRIBE HISTORY delta.`%s`" % path).orderBy("version").collect()
    res["meta"]["history"] = [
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
    ]
    res["meta"]["delta_log_files"] = sorted(os.listdir(os.path.join(path, "_delta_log")))
    res["meta"]["table_path"] = path
    spark.stop()
    return res


def capture_probe(a):
    spark = SparkSession.builder.appName("probe-text").getOrCreate()
    path = os.path.abspath(a.input)
    lines = [r["value"] for r in spark.read.text(path).collect()]
    out = []
    for i, line in enumerate(lines):
        df = spark.createDataFrame([(line,)], "line STRING")
        df = df.selectExpr("line", "split(line, '\\u0001', -1) AS f")
        df = df.selectExpr("line", "size(f) AS nf", "f[0] AS k", "IF(size(f) > 1, f[1], NULL) AS v")
        r = df.selectExpr("nf", "k", "v", "try_cast(k AS INT) AS k_try").collect()[0]
        item = {
            "line_no": i + 1,
            "line": line,
            "n_fields": r["nf"],
            "key_text": r["k"],
            "value_text": r["v"],
            "try_cast_int": r["k_try"],
        }
        spark.conf.set("spark.sql.ansi.enabled", "true")
        try:
            item["ansi_cast_int"] = df.selectExpr("CAST(k AS INT) AS c").collect()[0]["c"]
        except Exception as e:  # noqa: BLE001 - record the engine's own error
            item["ansi_cast_int"] = "ERROR " + (
                getattr(e, "getCondition", lambda: None)() or type(e).__name__
            )
        spark.conf.set("spark.sql.ansi.enabled", "false")
        item["legacy_cast_int"] = df.selectExpr("CAST(k AS INT) AS c").collect()[0]["c"]
        spark.conf.unset("spark.sql.ansi.enabled")
        out.append(item)
    res = {
        "input": path,
        "lines": out,
        "line_count": len(lines),
        "meta": {
            "spark_version": spark.version,
            "ansi_default": spark.conf.get("spark.sql.ansi.enabled"),
        },
    }
    spark.stop()
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["hive", "delta", "delta-setup", "probe"])
    ap.add_argument("--out", required=True)
    ap.add_argument("--table")
    ap.add_argument("--schema")
    ap.add_argument("--input")
    ap.add_argument("--warehouse", default="spark-warehouse")
    a = ap.parse_args()
    res = {
        "hive": capture_hive,
        "delta": capture_delta,
        "delta-setup": delta_setup,
        "probe": capture_probe,
    }[a.mode](a)
    with open(a.out, "w") as f:
        json.dump(res, f, indent=1)
    print("captured %s -> %s" % (a.mode, a.out))


if __name__ == "__main__":
    main()
