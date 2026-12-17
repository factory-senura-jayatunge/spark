# Scala and Java Hive examples: measured baseline

This folder measures the original `SparkHiveExample.scala` and `JavaSparkHiveExample.java` on
Spark with Hive support, twice each, and checks every table they leave behind against a model
derived from the bytes of `kv1.txt`. Nothing is sampled.

## What the examples do beyond hive.py

Both run the same first steps as `hive.py`: `CREATE TABLE IF NOT EXISTS src (key INT, value
STRING) USING hive`, `LOAD DATA LOCAL INPATH` of `kv1.txt`, `SELECT *`, `COUNT(*)`, the
`key < 10` filter mapped to `Key: k, Value: v` strings, and the join with a `records` view.
They print with `show()`, which shows at most 20 rows, while `hive.py` prints every filtered
row with `print`.

| | hive.py | SparkHiveExample.scala | JavaSparkHiveExample.java |
|---|---|---|---|
| `records` keys | 1..100, Python ints (BIGINT) | 1..100, Scala Int (INT) | 1..99, Java int (INT) |
| Extra tables | none | `hive_records`, `hive_bigints`, `hive_part_tbl` | none |
| Writes outside the working directory | no | `/tmp/parquet_data` | no |
| Second run | appends `kv1.txt` again | appends `kv1.txt` again, then fails | appends `kv1.txt` again |

The Scala example also:

- creates `hive_records` with `CREATE TABLE ... STORED AS PARQUET` (no `IF NOT EXISTS`) and
  overwrites it with `src` through `saveAsTable`,
- writes `spark.range(10)` to `/tmp/parquet_data` (default save mode, so it fails if the path
  exists) and creates the external table `hive_bigints` on it (no `IF NOT EXISTS`),
- turns on Hive dynamic partitioning and writes `src` with `partitionBy("key")` and
  `format("hive")` to `hive_part_tbl` (default save mode), which moves `key` to the end.

## Files

- `jvm_examples.py` compiles both sources against the jars that ship with PySpark (scalac from
  the `scala-compiler` jar there, javac from the JDK), runs each jar twice with `spark-submit` in
  a fresh working directory, captures after every run and writes `results.json`.
- `jvm_capture.py` is the read-only capture: every table in `default` with all rows, hex of
  string values, schema, table type, SerDe, location, partitions and files, plus the examples'
  queries on `src`.
- `jvm_model.py` holds the model, the multiset comparison and the `show()` parser.
- `test_jvm_examples.py` tests those without Spark or Java.

## Running

```
python -B jvm_examples.py --workdir DIR --kv1 examples/src/main/resources/kv1.txt \
  --scala-src .../SparkHiveExample.scala --java-src .../JavaSparkHiveExample.java \
  [--python-captures DIR_WITH_hive_capture_run1.json] [--lock FILE] [--private-tmp auto|on|off]
```

`--private-tmp auto` (the default) gives each example its own `/tmp`, a folder in the work
directory, through `unshare -rm` and a bind mount, when the machine allows unprivileged user
and mount namespaces. Otherwise it runs with the real `/tmp` and refuses to start if
`/tmp/parquet_data` already exists. `HADOOP_USER_NAME` is set to the calling user so table
owners stay the same in both modes. With `--lock`, every compile, run and capture holds that
file with `flock`.
