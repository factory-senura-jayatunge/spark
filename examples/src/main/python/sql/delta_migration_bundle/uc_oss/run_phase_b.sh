#!/bin/bash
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
# Phase B: open-source Unity Catalog with authorization on. A test user stands in for the
# pilot service principal and gets the four proposed grants:
#   USE CATALOG on the catalog, USE SCHEMA and CREATE TABLE on the schema,
#   READ VOLUME on the volume.
# The job runs twice with all four, then on the existing table once without CREATE TABLE,
# USE CATALOG and USE SCHEMA each, then once without each grant with pilot_src dropped first,
# so that run has to create it.
# READ VOLUME is also checked on the volume API. Each case is a row of results.tsv. Exits 0
# when every case ends as expected.
# Run as: flock "$PILOT_SPARK_LOCK" unshare -rn bash run_phase_b.sh <new run dir>
set -u
if [ -f "${PILOT_ENGINE:-/home/factory-user/pilot/engine}/env.sh" ]; then
  . "${PILOT_ENGINE:-/home/factory-user/pilot/engine}/env.sh"
fi
. "$(dirname "${BASH_SOURCE[0]}")/uc_lib.sh"
RUN=$1
TABLE=$UC_CAT.$UC_SCH.pilot_src
PRINCIPAL=pilot-sp@uc-test.invalid
RESULTS=$RUN/results.tsv
rm -rf "$RUN"; mkdir -p "$RUN/data/managed" "$RUN/Volumes"
uc_check_inputs || exit 1
uc_private_net || exit 1
trap uc_server_stop EXIT
# With authorization on, a catalog or schema storage_root must lie under an external location,
# and every storage credential type an external location takes is for cloud storage. So managed
# tables use the server's storage root setting here instead (deprecated, still supported). That
# setting does not cover managed volumes, so the volume is EXTERNAL, on a local path that is
# under no external location.
uc_server_start "$RUN/srv" enable "storage-root.tables=file://$RUN/data/managed" || exit 1
uc_listeners
ADMIN_TOKEN=$(uc_admin_token "$RUN/srv") || exit 1

as_admin() { UC_TOKEN=$ADMIN_TOKEN uc_call "$@"; }
as_user() { UC_TOKEN=$USER_TOKEN uc_call "$@"; }
securable_of() {
  case "$1" in
    "USE CATALOG") echo "catalog $UC_CAT" ;;
    "USE SCHEMA"|"CREATE TABLE") echo "schema $UC_CAT.$UC_SCH" ;;
    "READ VOLUME") echo "volume $UC_CAT.$UC_SCH.$UC_VOL" ;;
  esac
}
# change <add|remove> <privilege>
change() {
  local add='[]' remove='[]' target
  if [ "$1" = add ]; then add="[\"$2\"]"; else remove="[\"$2\"]"; fi
  target=$(securable_of "$2")
  echo "$1 $2 on ${target#* }"
  as_admin PATCH "$UC_API/permissions/${target% *}/${target#* }" \
    "{\"changes\":[{\"principal\":\"$PRINCIPAL\",\"add\":$add,\"remove\":$remove}]}"
}
drop_table() { echo "drop $TABLE"; as_admin DELETE "$UC_API/tables/$TABLE" || true; }
record() { printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$@" >> "$RESULTS"; }

# run_case <name> <expected pass|fail> <overwrites expected in history when it passes>
run_case() {
  local name=$1 expect=$2 ow=$3 wd="$RUN/$1" rc got check="-" err="-"
  echo "--- case $name (expected: $expect)"
  uc_run_job "$wd" "$RUN/Volumes" "$USER_TOKEN"
  rc=$(cat "$wd/exit_code")
  if [ "$rc" = 0 ]; then
    if python -B "$UC_OSS_DIR/check_output.py" "$wd/out/hive_delta_output.json" "$UC_KV1" \
        "$ow" > "$wd/check.json"; then got=pass; check=ok; else got=fail; check=mismatch; fi
    cat "$wd/check.json"
  else
    got=fail; err=$(uc_job_error "$wd")
    echo "error: $err"
  fi
  echo "exit code $rc, result $got"
  record "$name" "$expect" "$got" "exit=$rc" "$check" "$err"
}

set -e
echo "--- setup as admin"
as_admin POST "$UC_API/catalogs" "{\"name\":\"$UC_CAT\"}"
as_admin POST "$UC_API/schemas" "{\"name\":\"$UC_SCH\",\"catalog_name\":\"$UC_CAT\"}"
mkdir -p "$RUN/data/volume"
VOLJSON=$(as_admin POST "$UC_API/volumes" "{\"catalog_name\":\"$UC_CAT\",\
\"schema_name\":\"$UC_SCH\",\"name\":\"$UC_VOL\",\"volume_type\":\"EXTERNAL\",\
\"storage_location\":\"file://$RUN/data/volume\"}") \
  || { echo "$VOLJSON"; exit 1; }
echo "$VOLJSON"
VOLID=$(echo "$VOLJSON" | uc_json_field volume_id)
uc_put_kv1 "$(echo "$VOLJSON" | uc_json_field storage_location)" "$RUN/Volumes"
as_admin POST "$UC_CTRL/scim2/Users" \
  "{\"displayName\":\"pilot-sp\",\"emails\":[{\"value\":\"$PRINCIPAL\",\"primary\":true}]}"
USER_TOKEN=$(uc_user_token "$RUN/srv" "$PRINCIPAL")
set +e
echo "--- the test user before any grant"
as_user GET "$UC_API/catalogs/$UC_CAT"
for p in "USE CATALOG" "USE SCHEMA" "CREATE TABLE" "READ VOLUME"; do change add "$p"; done
for t in "catalog $UC_CAT" "schema $UC_CAT.$UC_SCH" "volume $UC_CAT.$UC_SCH.$UC_VOL"; do
  as_admin GET "$UC_API/permissions/${t% *}/${t#* }"
done
printf 'case\texpected\tresult\texit\toutput_check\terror\n' > "$RESULTS"

echo "=== READ VOLUME on the volume API"
for state in with without; do
  if [ $state = without ]; then change remove "READ VOLUME"; fi
  as_user GET "$UC_API/volumes/$UC_CAT.$UC_SCH.$UC_VOL"; a=$?
  as_user POST "$UC_API/temporary-volume-credentials" \
    "{\"volume_id\":\"$VOLID\",\"operation\":\"READ_VOLUME\"}"; b=$?
  record "volume_api_${state}_READ_VOLUME" "$([ $state = with ] && echo pass || echo fail)" \
    "$([ $a = 0 ] && [ $b = 0 ] && echo pass || echo fail)" "get=$a creds=$b" - -
  if [ $state = without ]; then change add "READ VOLUME"; fi
done

echo "=== job with all four grants"
run_case all_grants_first_run pass 1
run_case all_grants_second_run pass 2
as_admin GET "$UC_API/tables/$TABLE"

for p in "CREATE TABLE" "USE CATALOG" "USE SCHEMA"; do
  echo "=== existing table, without $p"
  change remove "$p"
  # Two overwrites so far, one more if this run succeeds.
  run_case "existing_table_without_${p// /_}" fail 3
  change add "$p"
done

for p in "USE CATALOG" "USE SCHEMA" "CREATE TABLE" "READ VOLUME"; do
  echo "=== new table, without $p"
  drop_table
  change remove "$p"
  run_case "new_table_without_${p// /_}" fail 1
  change add "$p"
done

echo "=== results"
cat "$RESULTS"
unexpected=$(awk -F'\t' 'NR > 1 && $2 != $3' "$RESULTS" | wc -l)
echo "phase B: $unexpected case(s) did not end as expected"
[ "$unexpected" = 0 ]
