#!/usr/bin/env bash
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

# Retests the two grants open-source Unity Catalog could not settle, on Databricks:
# CREATE TABLE once pilot_src exists, and READ VOLUME on the job's read of kv1.txt.
#
# Runs the deployed job with its --input and --table pointed at a separate schema, so the
# demo table keeps its own history. The service principal starts with the four proposed
# grants, and one grant is removed per case and restored after it.
#
# Usage: run_permission_cases.sh <job id> <service principal application id> <out dir>
# DBX holds the CLI command with its profile, for example "databricks --profile p".
# The schema <catalog>.<schema> and volume <volume> with kv1.txt must exist, and the
# service principal must hold the four grants on them (see README.md).

set -euo pipefail

JOB=$1
SP=$2
OUT=$3
CATALOG=${CATALOG:-workspace}
SCHEMA=${SCHEMA:-hive_delta_perm}
VOLUME=${VOLUME:-perm_input}
export DBX=${DBX:-databricks}
read -r -a CLI <<< "$DBX"
TABLE="$CATALOG.$SCHEMA.pilot_src"
INPUT="/Volumes/$CATALOG/$SCHEMA/$VOLUME/kv1.txt"

mkdir "$OUT"
printf 'case\texpected\tresult\trun_id\tresult_state\terror\n' > "$OUT/results.tsv"

grant() { # grant add|remove <securable type> <full name> <privilege>
  local body
  body=$(printf '{"changes":[{"principal":"%s","%s":["%s"]}]}' "$SP" "$1" "$4")
  "${CLI[@]}" grants update "$2" "$3" --json "$body" -o json > /dev/null
  echo "$1 $4 on $2 $3"
}

table_exists() {
  "${CLI[@]}" tables exists "$TABLE" -o json | python3 -c \
    'import json,sys; print(str(json.load(sys.stdin).get("table_exists")).lower())'
}

run_case() { # run_case <name> <expected pass|fail>
  local name=$1 expected=$2 body
  body=$(printf '{"job_id":%s,"python_params":["--input","%s","--table","%s"]}' \
    "$JOB" "$INPUT" "$TABLE")
  echo "--- case $name (expected: $expected), table exists before: $(table_exists)"
  "${CLI[@]}" jobs run-now --json "$body" --no-wait -o json > "$OUT/$name.start.json"
  python3 - "$OUT" "$name" "$expected" <<'PY'
import json, os, subprocess, sys, time
out, name, expected = sys.argv[1:4]
cli = os.environ["DBX"].split()


def call(*args):
    o = subprocess.run(cli + list(args) + ["-o", "json"], capture_output=True, text=True)
    if o.returncode != 0:
        raise RuntimeError(f"{args[:2]} failed: {o.stderr.strip()[:300]}")
    return json.loads(o.stdout)


run_id = json.load(open(f"{out}/{name}.start.json"))["run_id"]
while True:
    r = call("jobs", "get-run", str(run_id))
    if r["state"]["life_cycle_state"] in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
        break
    time.sleep(10)
json.dump(r, open(f"{out}/{name}.run.json", "w"), indent=1)
task = r["tasks"][0]
outp = call("jobs", "get-run-output", str(task["run_id"]))
json.dump(outp, open(f"{out}/{name}.output.json", "w"), indent=1)
res = r["state"].get("result_state", "")
err = " ".join((outp.get("error") or r["state"].get("state_message") or "").split())[:300]
result = "pass" if res == "SUCCESS" else "fail"
print(f"run {run_id} {res}, result {result}" + (f": {err}" if err else ""))
with open(f"{out}/results.tsv", "a") as f:
    f.write(f"{name}\t{expected}\t{result}\t{run_id}\t{res}\t{err or '-'}\n")
PY
}

restore_grants() {
  grant add schema "$CATALOG.$SCHEMA" USE_SCHEMA > /dev/null
  grant add schema "$CATALOG.$SCHEMA" CREATE_TABLE > /dev/null
  grant add volume "$CATALOG.$SCHEMA.$VOLUME" READ_VOLUME > /dev/null
  echo "restored the proposed grants on $CATALOG.$SCHEMA"
}
trap restore_grants EXIT
echo "=== all four grants, first run creates the table"
run_case all_grants_first_run pass

echo "=== existing table, without CREATE TABLE"
grant remove schema "$CATALOG.$SCHEMA" CREATE_TABLE
run_case existing_table_without_CREATE_TABLE fail
grant add schema "$CATALOG.$SCHEMA" CREATE_TABLE

echo "=== existing table, without READ VOLUME"
grant remove volume "$CATALOG.$SCHEMA.$VOLUME" READ_VOLUME
run_case existing_table_without_READ_VOLUME fail
grant add volume "$CATALOG.$SCHEMA.$VOLUME" READ_VOLUME

echo "=== new table, without CREATE TABLE"
"${CLI[@]}" tables delete "$TABLE"
echo "dropped $TABLE"
grant remove schema "$CATALOG.$SCHEMA" CREATE_TABLE
run_case new_table_without_CREATE_TABLE fail
grant add schema "$CATALOG.$SCHEMA" CREATE_TABLE

echo "=== results"
cat "$OUT/results.tsv"
bad=$(awk -F'\t' 'NR > 1 && $2 != $3' "$OUT/results.tsv" | wc -l)
echo "$bad case(s) did not end as expected"
[ "$bad" -eq 0 ]
