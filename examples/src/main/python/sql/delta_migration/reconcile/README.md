# Engine reconciliation

Measures the original Hive example and the Delta job on open-source Spark and Delta, and
compares both with the Python models. Databricks parity is not covered: anything here that
did not run on Databricks is "Databricks parity unverified".

| File | Purpose |
|---|---|
| `engine_reconcile.py` | Driver (standard library only). Runs every Spark JVM as its own subprocess, optionally under `flock`, then compares complete outputs. |
| `spark_capture.py` | Read-only Spark captures: `hive` (table `src` through the same Derby metastore), `delta-setup` (creates the schema the Delta job expects), `delta` (table, history and every version), `probe` (Spark's text reader, split and INT casts per line). |
| `edge_fixture.py` | Builds the 34-line edge-case fixture, its 13-line subset that the Delta job must accept, and the expected Hive results, derived by hand from Hive 2.3.10 `LazySimpleSerDe` and Hadoop `LineReader`. |
| `hive_model.py` | Python model of `hive.py` and Hive's default text SerDe, with an on-disk warehouse so that a second `LOAD DATA` appends. |
| `../balance/` | Balance check on Spark (`test_spark_balance.py`, Delta case on with `BALANCE_SPARK_DELTA=1`). |

## What it runs

Three fixtures: the pinned `kv1.txt`, the 34-line edge fixture (`edge`) and its 13-line accepted
subset (`edge_valid`). For each fixture:

1. The unmodified `hive.py`, twice, in one working directory with a local Derby metastore and
   `spark-warehouse`. After each run, `spark_capture.py hive` reads `src` back with the same
   queries `hive.py` uses. The `Key: ...` lines `hive.py` prints are also kept.
2. The Delta job `hive_delta.py`, twice, on one Delta table registered in its own Derby
   metastore, run as a black box through `spark-submit`. After each run, `spark_capture.py delta`
   reads the table, `DESCRIBE HISTORY` and every version.
3. The Python model, after one load and after two loads.

Every comparison of table contents also compares the stored value bytes (`hex(value)`), because
collecting a string turns bytes that are not valid UTF-8 into U+FFFD on both engines.

For the edge fixture, every line the Delta job must refuse is also run on its own, after one
valid line, against one Delta schema. E35 (a last line without LF that is not valid UTF-8) cannot
sit in the edge fixture, whose last line is E23, so Hive also reads it from its own small file
(`edge_noeol_bad`). `spark_capture.py probe` also records Spark's per-line text and cast
behavior. The run stops before any Spark run if `hive.py` or `kv1.txt` does not match its
pinned sha256.

## Checks

| ID | Fixture | Check |
|---|---|---|
| C0a, C0b | - | `hive.py` sha256 `612432b3...4e49` and `kv1.txt` sha256 `96e5b36e...99fc4`, before and after |
| H0 | kv1 | Original `hive.py` ran twice and both captures succeeded |
| H1 | kv1 | Hive after run 1 equals the model after one load: 500 rows, all outputs as multisets |
| H2 | kv1 | Hive rerun appends: 1000 rows, all 309 frequencies doubled, table files `kv1.txt` and `kv1_copy_1.txt` |
| H3 | kv1 | Lines printed by `hive.py` equal the model (10, then 20) |
| H4 | kv1 | Table is `LazySimpleSerDe` text with `key INT`, and `records.key` is BIGINT |
| D0 | kv1 | Delta job ran twice on one table and both captures succeeded |
| D1, D2 | kv1 | The table after each run equals the model after one load (500 rows), key INT |
| D3 | kv1 | History is v0 CREATE TABLE, then one WRITE Overwrite per run, each version 500 rows |
| D4 | kv1 | Measured Delta equals measured Hive after one load |
| D4i | kv1 | Information: Delta vs Hive after Hive's second run (differs by design, Hive appended) |
| D5 | kv1 | The job's own output file equals the independent table capture, history included |
| E0 to E3 | edge | Hive equals the hand-derived table and the model, once (34 rows) and after rerun (68 rows), value bytes included, printed lines included |
| E4 | edge | The Delta job rejects the full edge fixture on both runs and creates no table |
| E5 | edge | Each of the 21 lines the Delta job must refuse (every key not matching `-?[0-9]+`, CR, separator and NULL-key lines, and values that are not valid UTF-8), alone after E01, makes it fail with an error, and no table is created |
| E6 | edge | E23 (last line without LF), after E01: the Delta job accepts it and stores the same rows Hive reads, with one overwrite |
| E7 | edge_noeol_bad | Hive on E01 plus E35 (last line without LF holding byte 0xFF) equals the hand-derived rows and the model, value bytes included. The Delta job sees this line in E5 |
| P1 | edge | Information: Spark text and cast behavior per edge line, next to Hive's |
| V0, V1 | edge_valid | Hive equals the hand-derived table and the model (13 rows), and the rerun doubles it |
| VD0 to VD3 | edge_valid | Delta ran twice, each version equals the expected Spark rows, history as in D3 |
| V4 | edge_valid | Measured Delta equals measured Hive on every output, value bytes included: E04 (value `\N` stored as NULL), E32 (UTF-8 `caf\u00e9`) and E34 (U+1F600) |
| V5 | edge_valid | The job's own output file equals the table capture |

## Command

    python -B engine_reconcile.py --workdir <new dir> \
      --hive-py examples/src/main/python/sql/hive.py \
      --kv1 examples/src/main/resources/kv1.txt \
      --hive-delta examples/src/main/python/sql/hive_delta.py [--lock <flock file>]

`PILOT_DELTA_JARS` must hold the comma-separated Delta jars, and `spark-submit` must be on
`PATH` (or pass `--spark-submit`). Exit 0 means every check passed. `<workdir>/results.json`
holds every comparison, and `logs/` holds each JVM's stdout and stderr. The driver never deletes
anything and refuses an existing workdir.

The workflow `.github/workflows/delta-migration-reconcile.yml` runs this driver and the balance
test on every pull request, with PySpark 4.3.0 and delta-spark 4.5.0 on `local[2]`.
