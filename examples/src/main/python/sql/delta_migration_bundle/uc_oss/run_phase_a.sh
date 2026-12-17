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
# Phase A: open-source Unity Catalog with authorization off, its default. Creates the test
# catalog, schema and managed volume, puts kv1.txt in the volume, then runs hive_delta.py twice
# against <catalog>.<pilot_schema>.pilot_src. Exits 0 only when both runs pass every check.
# Run as: flock "$PILOT_SPARK_LOCK" unshare -rn bash run_phase_a.sh <new run dir>
set -u
if [ -f "${PILOT_ENGINE:-/home/factory-user/pilot/engine}/env.sh" ]; then
  . "${PILOT_ENGINE:-/home/factory-user/pilot/engine}/env.sh"
fi
. "$(dirname "${BASH_SOURCE[0]}")/uc_lib.sh"
RUN=$1
rm -rf "$RUN"; mkdir -p "$RUN/data/managed" "$RUN/Volumes"
uc_check_inputs || exit 1
uc_private_net || exit 1
trap uc_server_stop EXIT
uc_server_start "$RUN/srv" disable || exit 1
uc_listeners
set -e
uc_call POST "$UC_API/catalogs" \
  "{\"name\":\"$UC_CAT\",\"storage_root\":\"file://$RUN/data/managed\"}"
uc_call POST "$UC_API/schemas" "{\"name\":\"$UC_SCH\",\"catalog_name\":\"$UC_CAT\"}"
VOLJSON=$(uc_call POST "$UC_API/volumes" "{\"catalog_name\":\"$UC_CAT\",\
\"schema_name\":\"$UC_SCH\",\"name\":\"$UC_VOL\",\"volume_type\":\"MANAGED\"}") \
  || { echo "$VOLJSON"; exit 1; }
echo "$VOLJSON"
uc_put_kv1 "$(echo "$VOLJSON" | uc_json_field storage_location)" "$RUN/Volumes"
ls -l "$RUN/Volumes/$UC_CAT/$UC_SCH/"
set +e
fail=0
for n in 1 2; do
  echo "--- run $n"
  uc_run_job "$RUN/run$n" "$RUN/Volumes"
  rc=$(cat "$RUN/run$n/exit_code")
  echo "exit code $rc"
  if [ "$rc" = 0 ]; then
    python -B "$UC_OSS_DIR/check_output.py" "$RUN/run$n/out/hive_delta_output.json" "$UC_KV1" \
      "$n" > "$RUN/run$n/check.json" || fail=1
    cat "$RUN/run$n/check.json"
  else
    echo "error: $(uc_job_error "$RUN/run$n")"; fail=1
  fi
done
echo "--- the table in Unity Catalog"
uc_call GET "$UC_API/tables/$UC_CAT.$UC_SCH.pilot_src"
echo "phase A result: $([ $fail = 0 ] && echo PASS || echo FAIL)"
exit $fail
