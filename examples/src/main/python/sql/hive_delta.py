#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Delta Lake version of hive.py for Azure Databricks (pilot).

Parameters (placeholders are substituted with simple identifiers):
  --input /Volumes/<catalog>/<pilot_schema>/<volume>/kv1.txt
  --table <catalog>.<pilot_schema>.pilot_src
  --output-dir <dir>      optional, writes complete outputs as JSON
  --volumes-root <dir>    optional, default /Volumes, for local test runs only

The input is a full snapshot. Each run replaces pilot_src with exactly the
file's rows, repeated rows included. Count, filter and join results stay in
the session and are not saved as tables.
"""

import argparse
import json
import os
import re
import sys

# $example on:spark_hive_delta$
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
# $example off:spark_hive_delta$

IDENT = r"[A-Za-z_][A-Za-z0-9_]*"
INPUT_RE = re.compile(rf"/Volumes/({IDENT})/({IDENT})/({IDENT})/kv1\.txt")
TABLE_RE = re.compile(rf"({IDENT})\.({IDENT})\.pilot_src")
# $example on:spark_hive_delta$
SEP = "\x01"
# Hive's default text format reads a field of exactly \N as NULL.
HIVE_NULL = "\\N"
# Java regex: optional minus and ASCII digits to the true end of the text. Spark's cast
# would also accept whitespace around the digits, which Hive reads as a NULL key.
KEY_TEXT_RE = r"\A-?[0-9]+\z"
# $example off:spark_hive_delta$
OUTPUT_FILE = "hive_delta_output.json"


def parse_args(argv):
    ap = argparse.ArgumentParser(description="Hive example to Delta, pilot")
    ap.add_argument("--input", required=True)
    ap.add_argument("--table", required=True)
    ap.add_argument("--output-dir", default=None)
    ap.add_argument("--volumes-root", default="/Volumes")
    args = ap.parse_args(argv)
    m_in = INPUT_RE.fullmatch(args.input)
    if not m_in:
        ap.error("--input must be /Volumes/<catalog>/<pilot_schema>/<volume>/kv1.txt "
                 "with simple identifiers")
    m_tb = TABLE_RE.fullmatch(args.table)
    if not m_tb:
        ap.error("--table must be <catalog>.<pilot_schema>.pilot_src "
                 "with simple identifiers")
    if m_in.group(1, 2) != m_tb.group(1, 2):
        ap.error("--input and --table must use the same <catalog>.<pilot_schema>")
    if not os.path.isabs(args.volumes_root):
        ap.error("--volumes-root must be an absolute path")
    catalog, schema = m_tb.group(1, 2)
    read_path = os.path.join(args.volumes_root, *m_in.group(1, 2, 3), "kv1.txt")
    return argparse.Namespace(
        input=read_path,
        table=f"{catalog}.{schema}.pilot_src",
        src=f"`{catalog}`.`{schema}`.`pilot_src`",
        output_dir=args.output_dir,
    )


# $example on:spark_hive_delta$
def load_snapshot(spark, path):
    """Parse the text file as Hive's text format did: LF lines, 0x01 fields."""
    lines = spark.read.option("lineSep", "\n").text(path)
    parts = F.split(F.col("value"), SEP, -1)
    fields = lines.select(
        F.size(parts).alias("n_fields"),
        parts.getItem(0).alias("key_text"),
        F.when(F.size(parts) == 2, parts.getItem(1)).alias("value_text"),
        F.col("value").alias("line"),
    )
    # try_cast gives NULL for an out-of-range key under ANSI mode too, and a key that is
    # not plain digits is NULL here, so the NULL key check below rejects both.
    key = F.when(
        F.col("key_text").rlike(KEY_TEXT_RE), F.expr("try_cast(key_text AS INT)")
    ).alias("key")
    value = F.when(F.col("value_text") != F.lit(HIVE_NULL), F.col("value_text")).alias("value")
    parsed = fields.select("n_fields", key, value, "line")
    stats = parsed.agg(
        F.count(F.lit(1)).alias("rows"),
        F.coalesce(F.sum(F.octet_length("line")), F.lit(0)).alias("line_bytes"),
        F.sum(F.when(F.col("n_fields") != 2, 1).otherwise(0)).alias("bad_sep"),
        F.sum(F.when((F.col("n_fields") == 2) & F.col("key").isNull(), 1).otherwise(0))
        .alias("null_keys"),
        F.sum(F.when(F.instr(F.col("line"), "\r") > 0, 1).otherwise(0)).alias("cr_rows"),
        # The text reader keeps raw bytes, but split() turns each invalid UTF-8 byte into
        # U+FFFD, while Hive stores the raw bytes. Such files are refused.
        F.sum(F.when(~F.is_valid_utf8("line"), 1).otherwise(0)).alias("bad_utf8"),
    ).head()
    # File size from metadata only; the file content is not read by this query. The
    # binaryFile source lists no row for a file of zero bytes.
    size_row = spark.read.format("binaryFile").load(path).select("length").head()
    file_bytes = size_row["length"] if size_row is not None else 0
    rows = stats["rows"]
    if file_bytes == 0 or rows == 0:
        raise ValueError("input file is empty")
    # Every row ends with an LF, except that the last row may have none (Hive reads such
    # a final line too). So the file size is line bytes + rows, or one less than that.
    missing_final_lf = stats["line_bytes"] + rows - file_bytes
    if missing_final_lf not in (0, 1):
        raise ValueError(
            f"row count {rows} does not match the file's lines: {stats['line_bytes']} "
            f"line bytes + {rows} LF - {file_bytes} file bytes = {missing_final_lf}, "
            "expected 0 or 1 (final LF missing)"
        )
    if stats["bad_utf8"]:
        raise ValueError(f"{stats['bad_utf8']} row(s) contain bytes that are not valid UTF-8")
    if stats["cr_rows"]:
        raise ValueError(f"{stats['cr_rows']} row(s) contain a CR byte, line endings are ambiguous")
    if stats["bad_sep"]:
        raise ValueError(f"{stats['bad_sep']} row(s) without exactly one 0x01 separator")
    if stats["null_keys"]:
        raise ValueError(f"{stats['null_keys']} row(s) with a NULL or non-integer key")
    snapshot = parsed.select(
        F.col("key").cast("int").alias("key"),
        F.col("value").cast("string").alias("value"),
    )
    return snapshot, rows
# $example off:spark_hive_delta$


def write_outputs(output_dir, outputs):
    os.makedirs(output_dir, exist_ok=True)
    path = os.path.join(output_dir, OUTPUT_FILE)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(outputs, f, ensure_ascii=False, default=str)
        f.write("\n")
    os.replace(tmp, path)
    print(f"Wrote complete outputs to {path}")


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    src = args.src

    # $example on:spark_hive_delta$
    spark = SparkSession.builder.appName("Python Spark SQL Hive to Delta pilot").getOrCreate()

    snapshot, expected_rows = load_snapshot(spark, args.input)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {src} (key INT, value STRING) USING delta")
    # A Delta overwrite by name accepts a table with extra columns, so check it exactly.
    found = [(f.name, f.dataType.simpleString()) for f in spark.table(args.table).schema.fields]
    if found != [("key", "int"), ("value", "string")]:
        raise ValueError(f"{src} must have exactly (key INT, value STRING), found {found}")
    # Data-only overwrite: replaces every row atomically and keeps the table definition.
    # No append and no key-based upsert.
    snapshot.writeTo(args.table).overwrite(F.lit(True))

    saved = spark.sql(f"SELECT COUNT(*) AS n FROM {src}").head()["n"]
    if saved != expected_rows:
        raise ValueError(f"{src} holds {saved} rows after overwrite, expected {expected_rows}")

    spark.sql(f"SELECT * FROM {src}").show()

    spark.sql(f"SELECT COUNT(*) FROM {src}").show()

    sqlDF = spark.sql(f"SELECT key, value FROM {src} WHERE key < 10 ORDER BY key")
    filtered = sqlDF.collect()
    printed = ["Key: %d, Value: %s" % (row.key, row.value) for row in filtered]
    for line in printed:
        print(line)

    recordsDF = spark.createDataFrame(
        [(i, "val_" + str(i)) for i in range(1, 101)],
        schema="key BIGINT, value STRING",
    )
    recordsDF.createOrReplaceTempView("records")

    joinDF = spark.sql(
        "SELECT r.key AS r_key, r.value AS r_value, s.key AS s_key, s.value AS s_value "
        f"FROM records r JOIN {src} s ON r.key = s.key"
    )
    joinDF.show()
    # $example off:spark_hive_delta$

    if args.output_dir:
        rows = spark.sql(f"SELECT key, value FROM {src}").collect()
        freqs = spark.sql(
            f"SELECT key, COUNT(*) AS n FROM {src} GROUP BY key ORDER BY key"
        ).collect()
        history = spark.sql(f"DESCRIBE HISTORY {src}").collect()
        write_outputs(args.output_dir, {
            "table": args.table,
            "rows": [[r.key, r.value] for r in rows],
            "count": saved,
            "frequencies": [[r.key, r.n] for r in freqs],
            "filtered": [[r.key, r.value] for r in filtered],
            "printed": printed,
            "joined": [[r.r_key, r.r_value, r.s_key, r.s_value] for r in joinDF.collect()],
            "history": [h.asDict(recursive=True) for h in history],
        })


if __name__ == "__main__":
    main()
