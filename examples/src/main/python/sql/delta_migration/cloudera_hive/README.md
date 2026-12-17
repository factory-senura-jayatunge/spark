# Cloudera-like Hive 3 baseline for hive.py

Cloudera-like, not Cloudera. This measures the SQL of `examples/src/main/python/sql/hive.py` on
Apache Hive 3.1.3, the Hive line Cloudera CDP 7 is based on, with CDP 7's default table settings.
Cloudera's own patches, Ranger and Tez/LLAP are not covered. Hive runs with local MapReduce, a
local Derby metastore and the local filesystem.

## What runs

`hive3_baseline.py` runs the SQL of `hive.py` twice through HiveServer2 and beeline, once per run
of `hive.py`, in three variants. Each variant gets a fresh metastore, warehouse and HiveServer2,
which is stopped after the variant.

| Variant | Settings | CREATE TABLE used |
|---|---|---|
| `cdp_literal` | CDP 7 defaults | `CREATE TABLE IF NOT EXISTS src (key INT, value STRING)` |
| `cdp_textfile` | CDP 7 defaults | the same, plus `STORED AS TEXTFILE` |
| `apache_literal` | Apache Hive 3.1.3 defaults | `CREATE TABLE IF NOT EXISTS src (key INT, value STRING)` |

HiveQL does not accept `USING hive` (a probe checks this), so it is dropped. `STORED AS TEXTFILE`
is the table format Spark creates for `USING hive`. The `records` temp view of `hive.py` is
built inline with `posexplode`, so no extra table is written.

Measured per run: every row with its value bytes (`hex(value)`), the count, all key counts, the
`key < 10` rows and the join with `records`. They are compared with the Python model in
`../reconcile/hive_model.py`, and, when given, with the Spark built-in Hive and Delta captures
written by `../reconcile/engine_reconcile.py`.

## CDP 7 defaults used

| Property | Value | Cloudera source |
|---|---|---|
| `hive.support.concurrency` | `true` | [Hive on Tez properties, Runtime 7.1.8][tez] |
| `hive.txn.manager` | `org.apache.hadoop.hive.ql.lockmgr.DbTxnManager` | [Hive on Tez properties][tez], [Hive configuration property changes][changes] |
| `hive.create.as.insert.only` | `true` | [Hive on Tez properties][tez] |
| `metastore.create.as.acid` | `true` | [Hive on Tez properties][tez] lists it as `hive.create.as.acid`, the Hive name of the same metastore setting |
| `hive.default.fileformat.managed` | `ORC` | [Hive on Tez properties][tez], [Hive configuration property changes][changes] |
| `hive.strict.managed.tables` | `true` | No Cloudera property page found that lists it. The CDP upgrade runs the strict managed migration with `--hiveconf hive.strict.managed.tables=true` ([HSMM][hsmm]) |

What these defaults do to `CREATE TABLE` is described in [Understanding CREATE TABLE
behavior][create] and [Apache Hive 3 tables][tables]: a managed table with no storage clause is
full ACID ORC, and any other format gives an insert-only ACID table.

[tez]: https://docs.cloudera.com/cdp-private-cloud-base/7.1.8/configuration-properties/topics/cm_props_cdh710_hiveontez.html
[changes]: https://docs.cloudera.com/cdp-private-cloud-upgrade/latest/migrate-hive-workloads/topics/ug_hive_configuration_changes.html
[hsmm]: https://docs.cloudera.com/cdp-private-cloud-upgrade/latest/upgrade-hdp/topics/hive-sre-hdp-1.html
[create]: https://docs.cloudera.com/cdp-private-cloud-base/7.1.8/configuring-apache-hive/topics/cdp-data-migration-table-create.html
[tables]: https://docs-archive.cloudera.com/cdp-private-cloud-base/7.1.6/using-hiveql/topics/hive_hive_3_tables.html

## Recorded result

`hive3_kv1_recorded.json` holds the measured result for `kv1.txt`: the table facts, exit codes and
errors of each run, and for each successful run the counts, every key count and a sha256 of each
output as a sorted multiset.

- `cdp_literal`: the table is managed, `transactional=true`, `transactional_properties=default`,
  ORC. `LOAD DATA` of `kv1.txt` fails on both runs with "The file that you are trying to load does
  not match the file format of the destination table", so `hive.py` would stop at its LOAD DATA
  line. The table stays empty.
- `cdp_textfile`: the table is managed, `transactional=true`,
  `transactional_properties=insert_only`, text. Run 1 stores `kv1.txt` unchanged under
  `delta_0000001_0000001_0000/`, run 2 adds `delta_0000002_0000002_0000/`. Run 1 equals the model
  after one load (500 rows), and run 2 equals the model after two loads (1000 rows, every key
  count doubled).
- `apache_literal`: a plain managed text table, files `kv1.txt` then `kv1_copy_1.txt`, the same
  rows as `cdp_textfile`.

## How to run

The machine needs Java 8, Hadoop 3.1.4 and Hive 3.1.3 in one folder as `jdk/`, `hadoop/` and
`hive/`. Hive 3.1.3 ships Guava 19, which fails on Hadoop 3.1.4 with `NoSuchMethodError` in
`Preconditions.checkArgument`, so `hive/lib/guava-19.0.jar` is replaced by Hadoop's
`guava-27.0-jre.jar`.

Hive 3.1.3 HiveServer2 listens on every interface even when `hive.server2.thrift.bind.host` is
set. The script therefore refuses to start unless loopback is the only network interface, as in a
private network namespace:

    flock "$PILOT_SPARK_LOCK" unshare -rn python3 -B hive3_baseline.py \
      --engine <folder> --workdir <new folder> \
      --kv1 examples/src/main/resources/kv1.txt \
      --hive-py examples/src/main/python/sql/hive.py \
      --spark-hive-captures <reconcile>/kv1/hive_capture_run1.json \
        <reconcile>/kv1/hive_capture_run2.json \
      --delta-capture <reconcile>/kv1/delta_capture_run2.json \
      --record hive3_kv1_recorded.json

## In CI

CI does not install Java 8, Hadoop or Hive 3. It runs `test_hive3_baseline.py`, and
`compare_recorded.py`, which compares the Spark built-in Hive and Delta captures of the same CI
run with the recorded Hive 3 result.
