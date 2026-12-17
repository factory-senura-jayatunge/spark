# Scala and Java Hive examples: measured baseline and Delta versions

This folder measures the original `SparkHiveExample.scala` and `JavaSparkHiveExample.java` on
Spark with Hive support, twice each, and checks every table they leave behind against a model
derived from the bytes of `kv1.txt`. When given their Delta versions
(`SparkHiveDeltaExample.scala`, `JavaSparkHiveDeltaExample.java`), it runs those the same way
and checks them against the measured Hive results. Nothing is sampled.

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

## Delta versions

The Delta versions are run as black boxes, through their command line only. Each gets its own
Derby metastore, warehouse and `Volumes` folder holding `kv1.txt`, runs with the Delta session
extension and catalog, and is given `--input /Volumes/spark_catalog/pilot_schema/pilot_vol/kv1.txt
--table spark_catalog.pilot_schema.pilot_src --volumes-root DIR/Volumes --output-dir DIR/outN`.
`jvm_capture.py --setup` creates the schema first. Each version runs twice on the same
metastore, and after each run `jvm_capture.py --delta` reads every table in the schema from its
Delta path, with its history and the row count at every version.

| Check | What must hold |
|---|---|
| xD1 | setup and both runs exit 0, and the schema holds exactly the expected tables, all Delta |
| xD2, xD3 | `pilot_src` after each run equals the measured Hive `src` after one load and the model: rows with value bytes, count, every key count, filter and join (records 1..100 for Scala, 1..99 for Java, as in the originals) |
| xD4 | every version of every table holds no rows or exactly one load, run 2 adds versions and the newest still holds one load |
| xD5 | the job's own output JSON agrees with the capture, extra tables included |
| xD6 | each run prints the same `show()` tables as the original (7 for Scala, 4 for Java), and they agree with the capture |
| SD7 | `pilot_records` equals the measured `hive_records` |
| SD8 | `pilot_bigints` holds ids 0..9 like `hive_bigints`, its data lies inside the run directory, and nothing is written to `/tmp/parquet_data` |
| SD9 | `pilot_part` equals the measured `hive_part_tbl`: rows with value bytes, value first, partitioned by key, the same partitions |
| XD | the two Delta versions end with the same `pilot_src`, and their joins differ only by the key 100 rows |

xDi is INFO: after two runs Delta holds one load where Hive holds two, by design (Hive appends
on rerun, the Delta versions overwrite).

## Edge cases for the Delta versions

`jvm_edge.py` runs the engine edge-case fixtures from `../reconcile/edge_fixture.py` against
both Delta versions, as black boxes, with the same rule as for `hive_delta.py`: for each input
file the job either stores exactly what Hive reads from it (keys and value bytes), or refuses
the whole file with an error and creates or changes no table. Each scenario gets its own
metastore and warehouse.

| Check | Input | What must hold | Python counterpart |
|---|---|---|---|
| xE1 | the full edge fixture, twice | refused with an error, no table | E4 |
| xE2 | kv1.txt, then the edge fixture | kv1.txt loads, the edge fixture is refused and every table is unchanged | none, the rule itself |
| xE3 | each line the job must refuse, alone after E01 | each refused with an error, no table | E5 |
| xE4 | E23 (last line without LF) after E01 | stored as Hive reads it | E6 |
| xE5 | the accepted subset, twice | stored as Hive reads it after each run, one load at every version | VD |
| xE6 | an empty file | refused with no table, or stored with no rows | hive_delta.py with the empty-file fix refuses |

SEi (INFO) shows what the Scala version's extra tables hold on accepted input, next to
`pilot_src`. They have no Python counterpart, so no expectation is set beyond "no table on
refused input". With `--python-delta-src`, PE1 checks that a `hive_delta.py` refuses the empty
file with an error and creates no table. `--python-base-src` runs another one on the same file
(PEi, INFO). For these Python jobs the error line is also looked for on stdout, because
`spark-submit` copies the Python process's stderr, traceback included, to its stdout. xEc
(INFO) lists, for every edge line id, where it was run and what happened to it.

```
python -B jvm_edge.py --workdir DIR --kv1 examples/src/main/resources/kv1.txt \
  [--scala-delta-src FILE] [--java-delta-src FILE] \
  [--python-delta-src hive_delta.py] [--python-base-src hive_delta.py] [--lock FILE]
```

## Files

- `jvm_examples.py` compiles both sources against the jars that ship with PySpark (scalac from
  the `scala-compiler` jar there, javac from the JDK), runs each jar twice with `spark-submit` in
  a fresh working directory, captures after every run and writes `results.json`.
- `jvm_capture.py` is the read-only capture: every table in `default` with all rows, hex of
  string values, schema, table type, SerDe, location, partitions and files, plus the examples'
  queries on `src`. With `--delta` it captures the Delta versions' schema instead.
- `jvm_edge.py` runs the edge-case fixtures against the Delta versions.
- `jvm_model.py` holds the model, the multiset comparison and the `show()` parser.
- `test_jvm_examples.py` tests those without Spark or Java.

## Running

```
python -B jvm_examples.py --workdir DIR --kv1 examples/src/main/resources/kv1.txt \
  --scala-src .../SparkHiveExample.scala --java-src .../JavaSparkHiveExample.java \
  [--scala-delta-src .../SparkHiveDeltaExample.scala] \
  [--java-delta-src .../JavaSparkHiveDeltaExample.java] \
  [--python-captures DIR_WITH_hive_capture_run1.json] [--lock FILE] [--private-tmp auto|on|off]
```

The Delta versions need `PILOT_DELTA_JARS`, a comma-separated list of the Delta jars, which
are used to compile them, to run them and to capture.

`--private-tmp auto` (the default) gives each example its own `/tmp`, a folder in the work
directory, through `unshare -rm` and a bind mount, when the machine allows unprivileged user
and mount namespaces. Otherwise it runs with the real `/tmp` and refuses to start if
`/tmp/parquet_data` already exists. The `/tmp/parquet_data` the Scala example then creates is
copied into the work directory and removed before the Delta versions run. `HADOOP_USER_NAME`
is set to the calling user so table owners stay the same in both modes. With `--lock`, every
compile, run and capture holds that file with `flock`.
