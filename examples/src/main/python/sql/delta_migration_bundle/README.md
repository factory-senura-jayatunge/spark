# Databricks Asset Bundle draft: Hive example to Delta

This folder deploys `../hive_delta.py`, the Delta Lake version of `../hive.py`, as one Databricks job. It is a **draft for review. Nothing here has been deployed, and no Databricks workspace was used to validate it. Databricks parity unverified.**

| File | What it is |
|---|---|
| `databricks.yml` | The bundle: one job with one Spark Python task, and `dev` and `prod` targets |
| `check_bundle.py` | Offline checker for the bundle, this README and the script's arguments. Standard library only |
| `test_check_bundle.py` | Plants faults in copies of these files and confirms the checker catches each one |

## What the job does

The job runs `hive_delta.py` with two arguments:

```
--input /Volumes/${var.catalog}/${var.pilot_schema}/${var.volume}/kv1.txt
--table ${var.catalog}.${var.pilot_schema}.pilot_src
```

The script validates `kv1.txt`, creates `pilot_src` as `(key INT, value STRING)` if it does not exist, and stops if an existing `pilot_src` has any other columns. It then replaces every row of `pilot_src` with exactly the file's rows, repeated rows included, using a data-only Delta overwrite that keeps the table definition. The count, the `key < 10` filter and the `records` join run in the Spark session and are not saved as tables. The script refuses an input and table that are not in the same catalog and schema, and it refuses any table name other than `pilot_src`.

The script has two optional flags that the job does not pass. `--output-dir` writes complete outputs as JSON for local tests. On Databricks it would need a writable location, which is not proposed here. `--volumes-root` changes where `/Volumes` is read from and is for local test runs only. Without it the job reads exactly the `--input` path.

Settings carried over from the reviewed job draft:

- One task, no schedule, trigger or notifications. It runs only when started by hand.
- `max_concurrent_runs: 1` and `max_retries: 0`, so two runs never write `pilot_src` at once and a failure is not retried over.
- A job cluster in standard access mode (`USER_ISOLATION`).
- Runs as the pilot service principal, not as a person.

## Variables

Every target value is a placeholder in angle brackets. Deploying with a placeholder left in place fails before any data is read, because the script only accepts simple identifiers.

| Variable | Placeholder in the SQL below | `dev` value | `prod` value | Rule |
|---|---|---|---|---|
| `catalog` | `<catalog>` | `<dev_catalog>` | `<prod_catalog>` | Simple identifier matching `^[a-z][a-z0-9_]{0,62}$`. A new pilot catalog, or an existing non-production catalog with a new, isolated pilot schema. Never `hive_metastore`, `system`, `samples` or a production catalog |
| `pilot_schema` | `<pilot_schema>` | `<dev_pilot_schema>` | `<prod_pilot_schema>` | Simple identifier. A new schema used only by this pilot |
| `volume` | `<volume>` | `<dev_volume>` | `<prod_volume>` | Simple identifier. A new managed volume that holds only `kv1.txt` |
| `pilot_sp_application_id` | `<pilot_sp_application_id>` | `<dev_pilot_sp_application_id>` | `<prod_pilot_sp_application_id>` | A new service principal used only by this pilot |
| `runtime` | none | `<runtime>` | `<runtime>` | Databricks Runtime version with standard access mode |
| `node_type` | none | `<node_type>` | `<node_type>` | Azure VM type |

The `workspace.root_path` of each target also holds a placeholder folder (`<dev_pilot_folder>`, `<prod_pilot_folder>`). The workspace host is not set in the file. It comes from the deployer's Databricks profile.

**`prod` is not a production cutover.** It is the bank's controlled deployment of the same pilot, with the same rules: a non-production catalog and a new, isolated pilot schema. No name may point at an existing bank schema, volume, table, folder or principal.

## Input assumptions

- `kv1.txt` must not change during a run. The script scans the text once to validate it, reads the file size from metadata, and scans the text again when it writes. After the write it only rechecks the row count. Only the admin group writes to the volume, and nobody writes to it while the job runs.
- Line endings are LF. The script fails the run if any line contains a CR byte.
- The admin checks the file's SHA-256 is `96e5b36ea409132ce366fc459df1644480c57c8979845ea773f39db172499fc4` after upload and before each run.

## Proposed Unity Catalog setup and grants

**Proposed SQL only. Not executed.** None of these objects or grants exists. Replace each placeholder with the target's value before a separately authorized setup. The job's service principal gets read access to one volume and the right to create tables in one isolated schema, and nothing else.

```sql
-- PROPOSED, NOT EXECUTED. Run by <pilot_admin_group> after the grants it needs.
CREATE SCHEMA <catalog>.<pilot_schema>;
CREATE VOLUME <catalog>.<pilot_schema>.<volume>;

-- Job service principal
GRANT USE CATALOG ON CATALOG <catalog> TO `<pilot_sp_application_id>`;
GRANT USE SCHEMA ON SCHEMA <catalog>.<pilot_schema> TO `<pilot_sp_application_id>`;
GRANT READ VOLUME ON VOLUME <catalog>.<pilot_schema>.<volume> TO `<pilot_sp_application_id>`;
GRANT CREATE TABLE ON SCHEMA <catalog>.<pilot_schema> TO `<pilot_sp_application_id>`;

-- Admin group that creates the schema and volume and uploads kv1.txt
GRANT USE CATALOG ON CATALOG <catalog> TO `<pilot_admin_group>`;
GRANT CREATE SCHEMA ON CATALOG <catalog> TO `<pilot_admin_group>`;

-- Reviewers, after the first run has created pilot_src
GRANT USE CATALOG ON CATALOG <catalog> TO `<pilot_reviewers_group>`;
GRANT USE SCHEMA ON SCHEMA <catalog>.<pilot_schema> TO `<pilot_reviewers_group>`;
GRANT SELECT ON TABLE <catalog>.<pilot_schema>.pilot_src TO `<pilot_reviewers_group>`;
```

The script runs `CREATE TABLE IF NOT EXISTS` on every run, so the service principal needs `CREATE TABLE` on the pilot schema. The first run creates `pilot_src`, so the service principal owns it. Ownership is expected to cover reading the table's schema and the data-only overwrite on later runs. It did on Databricks Free Edition (see below), but that is not tested in the target workspace. A tighter option is for the admin to create `pilot_src` and grant the service principal only `SELECT` and `MODIFY` on it. On Databricks Free Edition, `CREATE TABLE IF NOT EXISTS` did not need `CREATE TABLE` on the schema once the table existed. That is untested in the target workspace, so that option keeps the schema grant too.

Tested on open-source Unity Catalog v0.8.0, not Databricks (see `uc_oss/README.md`). With the four service principal grants above and nothing else, a test user ran the job twice: 500 rows and one overwrite per run. Without `USE CATALOG`, `USE SCHEMA` or `CREATE TABLE`, the run that has to create `pilot_src` failed with HTTP 403. Without `USE CATALOG` or `USE SCHEMA`, a later run failed too. Once `pilot_src` existed, the job ran without `CREATE TABLE`. `READ VOLUME` was enforced on the volume API but not on the job's read of `kv1.txt`, because the open-source Spark connector reads the file as a plain path. Databricks parity unverified.

Also run on Databricks Free Edition, not the bank's Azure workspace (see `free_edition/README.md`), on serverless compute instead of the job cluster above. With the four service principal grants above and nothing else, the job ran twice as the service principal: 500 rows and one overwrite per run, matching Hive after one load. Once `pilot_src` existed, the job ran without `CREATE TABLE`. Without `CREATE TABLE`, the run that has to create `pilot_src` failed. Without `READ VOLUME`, the job failed on its read of `kv1.txt`, so Databricks enforces that grant where open-source Unity Catalog did not. The deploying admin could not read the table the service principal created until granted `SELECT`, as proposed for `<pilot_reviewers_group>` above.

Workspace and job permissions, also proposed and not granted: the service principal gets `CAN READ` on the target's `root_path` folder. `<pilot_admin_group>` gets `CAN MANAGE` on the job and the Service Principal User role on the service principal, which setting `run_as` requires. `<pilot_reviewers_group>` gets `CAN VIEW` on the job. The bundle has no `permissions` block, so deploying it grants nothing.

Not proposed for the service principal: `ALL PRIVILEGES`, `MANAGE`, `CREATE CATALOG`, `CREATE SCHEMA`, `WRITE VOLUME`, any privilege on external locations, storage credentials or `hive_metastore`, or on anything outside the pilot schema.

## Validation

```
python3 -I -B check_bundle.py
python3 -I -B test_check_bundle.py
```

`check_bundle.py` parses `databricks.yml` with its own small YAML reader and, when PyYAML is installed, confirms PyYAML reads the same structure. It checks the job settings above, resolves every `${var.*}` for both targets, and runs the argument check from `hive_delta.py` on the resolved arguments. It reads that check out of the script with `ast` and runs only that part, so Spark is not imported. It also checks that the grants above stay within the pilot schema.

The workflow `.github/workflows/delta-migration-bundle.yml` runs both commands on every pull request in this fork, with PyYAML 6.0.1 installed. The two checks that compare the bundle with the pilot's reviewed job draft and grant mapping (`--reviewed-job`, `--reviewed-mapping`) need files that are not in this repository, so they run only where those files exist.

`databricks bundle validate` was not run. The Databricks CLI is not installed here, and that command needs a configured workspace.

## Not verified

- That Databricks accepts this bundle: field names, `sync.paths` with `..`, variables inside `run_as`, and the cluster settings.
- That the proposed grants are enough, and no more than needed, on Databricks, for the script's `CREATE TABLE IF NOT EXISTS`, schema check and data-only overwrite. The open-source Unity Catalog test in `uc_oss/` is not Databricks, and the Free Edition run in `free_edition/` is not the target workspace.
- Any behavior on Databricks, Databricks Unity Catalog or Photon. Databricks parity unverified.
