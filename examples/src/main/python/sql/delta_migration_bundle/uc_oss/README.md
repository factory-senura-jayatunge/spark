# hive_delta.py on open-source Unity Catalog

Open-source Unity Catalog, not Databricks. Databricks parity unverified.

These scripts run `../../hive_delta.py`, unchanged, against a local open-source Unity Catalog
server. The table name is a real `catalog.schema.table`, and the input file is in a Unity
Catalog volume. Then they test the grants that `../README.md` proposes for the job's service
principal. The names stand in for the bundle variables:

| Bundle variable | Test value |
| --- | --- |
| `catalog` | `uc_test_catalog` |
| `pilot_schema` | `uc_test_pilot` |
| `volume` | `uc_test_volume` (managed) |
| `pilot_sp_application_id` | test user `pilot-sp@uc-test.invalid` |

## Versions

- Unity Catalog v0.8.0 (commit 9b024ca1ec65aaedbc49d3d6df4db7e57d1c00d7), built from source
  with its own `build/sbt` and JDK 17. Its code is not changed.
- Spark 4.3.0, local[2], with `io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0` and
  `io.delta:delta-spark_4.3_2.13:4.5.0` from Maven.
- `hive_delta.py` sha256 1e04d2a4118043ab2180d344eaaff004d7adf35505f27f3cbe3936ccffa4b072 and
  `kv1.txt` sha256 96e5b36ea409132ce366fc459df1644480c57c8979845ea773f39db172499fc4. The
  scripts check both hashes and the Unity Catalog commit before they start the server.

## How to run

```sh
. "$PILOT_ENGINE/env.sh"                       # JAVA_HOME, PATH with spark-submit, Spark conf
flock "$PILOT_SPARK_LOCK" bash setup.sh        # once: clone, build, resolve jars, compile
flock "$PILOT_SPARK_LOCK" unshare -rn bash run_phase_a.sh <new run dir>
flock "$PILOT_SPARK_LOCK" unshare -rn bash run_phase_b.sh <new run dir>
```

`PILOT_ENGINE` (default `/home/factory-user/pilot/engine`) holds the Unity Catalog checkout,
the JDK and `env.sh`. `UC_OSS_WORK` (default `/home/factory-user/pilot/work/uc`) holds the
resolved jar list and the compiled token helper. The server's HTTP listener has no bind address
setting, so both phases run in a private network namespace (`unshare -rn`) whose only interface
is loopback. The server and Spark talk over 127.0.0.1 inside it, and nothing outside can reach
the server. Each phase stops the server when it ends. The server's config, signing key, H2
database and logs stay in the run directory.

| File | What it does |
| --- | --- |
| `setup.sh` | Clones and builds Unity Catalog v0.8.0, resolves the jars, compiles the token helper |
| `run_phase_a.sh` | Authorization off. Two runs of the job, both checked |
| `run_phase_b.sh` | Authorization on. The grants test, one row per case in `results.tsv` |
| `uc_lib.sh` | Server start and stop, REST calls, the job run |
| `check_output.py` | Checks a run's output against `kv1.txt`, parsed in Python without Spark |
| `PilotUserToken.java` | Prints a test-user access token signed with the server's key |
| `resolve_jars.py` | Resolves the connector and Delta from Maven |
| `results/` | The logs of the recorded runs |

`check_output.py` passes a run when the table holds 500 rows, those rows are the rows of
`kv1.txt` (same multiset), the history has CREATE TABLE only at version 0, and every later
version is a WRITE in Overwrite mode, one per run so far.

## Results

Recorded runs, logs in `results/`. Spark 4.3.0 local[2], driver memory 1500m.

### Phase A, authorization off: PASS

The catalog has a local storage root, and the volume is a managed volume under it. Both runs
of the job exited 0. After each run, `check_output.py` passed every check:

| Run | Rows | Rows match `kv1.txt` | History |
| --- | --- | --- | --- |
| 1 | 500 | yes | v0 CREATE TABLE, v1 WRITE (Overwrite) |
| 2 | 500 | yes | v0 CREATE TABLE, v1 and v2 WRITE (Overwrite) |

Unity Catalog lists `uc_test_catalog.uc_test_pilot.pilot_src` as a MANAGED table in DELTA
format.

### Phase B, authorization on: 9 of 11 cases as expected

The test user had the four proposed grants and nothing else. A run counts as failed when
`spark-submit` exits non-zero. Every failed run stopped on HTTP 403 from Unity Catalog.

| Case | Expected | Result | Detail |
| --- | --- | --- | --- |
| Volume API with READ VOLUME | works | works | GET volume and READ_VOLUME credentials: HTTP 200 |
| Volume API without READ VOLUME | fails | fails | both HTTP 403 |
| All four grants, first run | works | works | 500 rows, v0 CREATE TABLE, v1 WRITE (Overwrite) |
| All four grants, second run | works | works | 500 rows, v2 WRITE (Overwrite) |
| Existing table, without CREATE TABLE | fails | **works** | 500 rows, v3 WRITE (Overwrite) |
| Existing table, without USE CATALOG | fails | fails | load table: HTTP 403 |
| Existing table, without USE SCHEMA | fails | fails | load table: HTTP 403 |
| New table, without USE CATALOG | fails | fails | create staging table: HTTP 403 |
| New table, without USE SCHEMA | fails | fails | create staging table: HTTP 403 |
| New table, without CREATE TABLE | fails | fails | create staging table: HTTP 403 |
| New table, without READ VOLUME | fails | **works** | 500 rows, v0 CREATE TABLE, v1 WRITE (Overwrite) |

`run_phase_b.sh` exits 1 because of these two cases. What they mean:

- CREATE TABLE is needed only on the run that creates `pilot_src`. Once the table exists, the
  job runs without it.
- READ VOLUME was not enforced on the job's file read. The open-source Spark connector has no
  `/Volumes` path handling and asks Unity Catalog for no volume credentials, so Spark reads
  `kv1.txt` as a plain local file. Unity Catalog does enforce READ VOLUME on its volume API (the
  first two rows). On Databricks the `/Volumes` path goes through Unity Catalog, which this test
  cannot show.

## What open-source Unity Catalog could not do here

- With authorization on, a catalog or schema storage root must lie under an external location,
  and every storage credential type is for cloud storage (AWS, S3-compatible, GCP). So phase B
  stores managed tables under the server's `storage-root.tables` setting (deprecated, still
  supported). That setting does not cover volumes, so in phase B the volume is EXTERNAL, on a
  local path under no external location. Phase A, with authorization off, uses a managed volume.
- Without an identity provider there is no login for a non-admin user. `PilotUserToken.java`
  signs the test user's access token with the server's own key, as the server does after a
  login. The admin token comes from Unity Catalog's own `AdminTokenCommand`.
- The Spark connector needs the `token` setting even when authorization is off. Phase A sets an
  empty one, as the connector documents.
- `/Volumes/...` paths are mapped to the volume's storage directory with `--volumes-root`, an
  option `hive_delta.py` has for local test runs. The bundle does not pass it.

Databricks parity unverified.
