# Free Edition demo run of the pilot job

**Databricks Free Edition, not the bank's Azure workspace.** This folder runs the reviewed pilot job from `../databricks.yml` once on a Databricks Free Edition workspace, to see how `hive_delta.py` behaves on Databricks and to retest two grants that open-source Unity Catalog could not settle. Nothing here is evidence about the bank's Azure workspace, its runtime, its networking or its grants.

Free Edition costs nothing and has serverless compute only. The run used no trial, no paid feature and no payment method. The job has no schedule, trigger or continuous setting, so it runs only when started by hand.

## What differs from the reviewed bundle

`databricks.yml` here is a separate bundle. The reviewed `../databricks.yml` is not changed. The Free Edition job has the same name pattern, script, arguments, `run_as` service principal, retries, timeouts and concurrency as the reviewed job. These are the only differences:

| Field | Reviewed bundle | Free Edition bundle |
|---|---|---|
| Compute | job cluster with a pinned runtime and node type | serverless environment version 4, no packages, no base environment |
| Targets | `dev` and `prod` with placeholders | one target, `free`, with catalog `workspace`, schema `hive_delta_pilot`, volume `pilot_input` |
| Service principal | placeholder per target | placeholder in the file, passed at deploy time with `--var` |
| Permissions | none in the bundle | `admins` group CAN_MANAGE, the service principal CAN_VIEW |
| Description and `tags.status` | pilot draft | Free Edition demo |

`check_free_bundle.py` fails if anything else drifts, and `test_check_free_bundle.py` plants faults to show that it catches them.

```
python3 -I -B check_free_bundle.py
python3 -I -B test_check_free_bundle.py
```

The serverless environment downloads nothing at run time. `hive_delta.py` uses only PySpark and Delta, which the serverless runtime already has.

## Setup used

All of this was done through the workspace REST API and the Databricks CLI as a workspace admin. No compute was used.

1. Create a service principal for the pilot only, with the `workspace-access` entitlement and no other entitlement. Give the deploying user the Service Principal User role on it, which `run_as` requires.
2. Create schema `workspace.hive_delta_pilot` and managed volume `workspace.hive_delta_pilot.pilot_input`. Upload `examples/src/main/resources/kv1.txt` to the volume and check its sha256 after the upload.
3. Grant the service principal the four grants proposed in `../README.md`, and nothing else:

```
databricks grants update catalog workspace --json '{"changes": [{"principal": "<sp_application_id>", "add": ["USE_CATALOG"]}]}'
databricks grants update schema workspace.hive_delta_pilot --json '{"changes": [{"principal": "<sp_application_id>", "add": ["USE_SCHEMA", "CREATE_TABLE"]}]}'
databricks grants update volume workspace.hive_delta_pilot.pilot_input --json '{"changes": [{"principal": "<sp_application_id>", "add": ["READ_VOLUME"]}]}'
```

4. Deploy the bundle with the service principal passed on the command line, so its id is never committed:

```
databricks bundle validate --profile <profile> --var="pilot_sp_application_id=<sp_application_id>"
databricks bundle deploy --profile <profile> --var="pilot_sp_application_id=<sp_application_id>"
```

The bundle deploys to the deploying user's home folder. Validation gave one warning: the deploying user's own CAN_MANAGE on that folder is not listed in the bundle. The first deploy failed with HTTP 403 until the deploying user had the Service Principal User role from step 1. `results/bundle_validate.log` and `results/bundle_deploy.log` hold the output of the validation, both first attempts and the later redeploy with the current `hive_delta.py`. The user, host, service principal id and display name, and deployment id are replaced with placeholders.

5. Run the job twice by hand: `databricks jobs run-now <job_id> --profile <profile>`.
6. After run 1, grant the reviewer `SELECT` on `workspace.hive_delta_pilot.pilot_src`. The service principal created the table, so it owns it, and the deploying admin could not read it before this grant.
7. Capture the table read-only with `capture_sql.py`, through the workspace's default serverless SQL warehouse, then stop the warehouse:

```
python3 -I -B capture_sql.py --cli "databricks --profile <profile>" --warehouse-id <id> --table workspace.hive_delta_pilot.pilot_src --out results/run1/capture.json
```

`capture_sql.py` sends only `SELECT`, `DESCRIBE HISTORY` and `DESCRIBE DETAIL`. The CLI reads the host and token from its own profile, so the script never sees the token.

## Results

Job and run ids are replaced in this folder with placeholders such as `<job_id>` and `<run_1_id>`.

The job ran twice with the current `hive_delta.py` (sha256 bd49e566cf2d538ce3cb67b9b01843de6d9beaa93ab2533c70ce1abd244886bd), both times as the service principal on serverless compute. The table already held versions 0 to 2 from two earlier runs of the same job with the previous `hive_delta.py` (sha256 1e04d2a4118043ab2180d344eaaff004d7adf35505f27f3cbe3936ccffa4b072), so these runs added versions 3 and 4. `results/before_run1/capture.json` is the read-only capture taken just before run 1.

| Run | Run id | Started (UTC) | Result | Duration |
|---|---|---|---|---|
| 1 | `<run_1_id>` | 2026-12-17T17:34:43Z | SUCCESS | 35.5 s |
| 2 | `<run_2_id>` | 2026-12-17T17:35:43Z | SUCCESS | 16.7 s |

Table history after run 2: version 0 `CREATE TABLE` with 0 rows, then versions 1 to 4, each a `WRITE` with mode Overwrite and 500 rows. Engine `Databricks-Runtime/19.18.x-aarch64-photon-scala2.13`. The table is a managed Delta table owned by the service principal.

`reconcile_databricks.py` compares the captures with the Hive model of one load of `kv1.txt` and with the measured Hive captures in `results/hive/` (from `hive.py` on Spark with Hive support). It reads the versions already in the table from the capture taken before run 1, and requires each run to add exactly one overwrite. Replay it offline, with no credentials:

```
python3 -I -B reconcile_databricks.py --kv1 ../../../../resources/kv1.txt --hive-delta ../../hive_delta.py --deployed-sha256 results/deployed_python_file.sha256 --hive-run1 results/hive/hive_capture_run1.json --hive-run2 results/hive/hive_capture_run2.json --before-run1 results/before_run1/capture.json --run results/run1 --run results/run2 --run1-version-after-run2 results/run2/capture_run1_version.json --out /tmp/reconcile.json
```

Result: `8/8 checks passed, overall=PASS failed=[]`. The table after each run equals one load of `kv1.txt` (500 rows, value bytes included), stdout prints the same `COUNT(*)` and `Key` lines as `hive.py`, and version 3, written by run 1, still reads back after run 2. Hive appends on its second run and the Delta job overwrites, which is by design and reported as information only. `test_reconcile_databricks.py` plants faults in copies of `results/` to show that each check can fail.

## Grant retest

This retest ran with the earlier `hive_delta.py` (sha256 1e04d2a4118043ab2180d344eaaff004d7adf35505f27f3cbe3936ccffa4b072), before the empty-file check and the documentation markers were added. Neither change touches the grants the job needs. `run_permission_cases.sh` reran the deployed job against a second schema, `workspace.hive_delta_perm`, with its own volume `perm_input`, so the demo table kept its own history. The service principal started with the four grants, one grant was removed per case, and a trap restored it.

```
DBX="databricks --profile <profile>" ./run_permission_cases.sh <job_id> <sp_application_id> <out_dir>
```

| Case | Run id | Expected | Result |
|---|---|---|---|
| All four grants, first run | `<perm_run_1_id>` | succeeds | SUCCESS |
| Table exists, no `CREATE TABLE` | `<perm_run_2_id>` | fails | SUCCESS |
| Table exists, no `READ VOLUME` | `<perm_run_3_id>` | fails | FAILED: does not have READ VOLUME on the volume |
| No table, no `CREATE TABLE` | `<perm_run_4_id>` | fails | FAILED: does not have CREATE TABLE on the schema |

What this shows on Databricks:

- `CREATE TABLE` on the schema is needed for the first run only. Once `pilot_src` exists, the job's `CREATE TABLE IF NOT EXISTS`, schema check and overwrite ran without it. The open-source Unity Catalog test found the same.
- `READ VOLUME` is enforced on the job's read of `kv1.txt`. The open-source test could not show this, because its connector reads the file as a plain path.
- A reviewer who did not create the table needs `SELECT` on it, as `../README.md` already proposes for `<pilot_reviewers_group>`.

The script's exit code was 1 because the second case did not fail as expected. Earlier attempts of the same script, stopped while the script was being fixed, ran the job four more times: three succeeded and one failed for missing `READ VOLUME`. Their results agree with the table above. The run record of the `READ VOLUME` case lists two attempts of the task, both FAILED, although the job sets `max_retries` to 0. The cause was not investigated. `results/permissions/` holds the per-case records.

## Not covered

- The edge-case fixtures from `../../delta_migration/reconcile/edge_fixture.py` were not run on Databricks. Only `kv1.txt` was.
- The job's `--output-dir` option was not used. The service principal has no `WRITE VOLUME`, and the reviewed job does not pass it either.
- In Free Edition, the default workspace users group already holds `USE CATALOG` on `workspace`, so removing the direct grant alone would not show whether `USE CATALOG` is needed. That case was not run.
- Runtime, networking, cluster policies and grants in the bank's Azure workspace.

## Files

- `databricks.yml`: the Free Edition bundle.
- `check_free_bundle.py`, `test_check_free_bundle.py`: offline check of the bundle against `../databricks.yml`, and its mutation test.
- `capture_sql.py`: read-only table capture through the SQL Statement Execution API.
- `reconcile_databricks.py`, `test_reconcile_databricks.py`: offline reconciliation and its planted-fault test.
- `run_permission_cases.sh`: the grant retest.
- `results/`: run records, captures and logs, with the workspace host, user and token removed.
