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
# shellcheck shell=bash

# Shared functions for the open-source Unity Catalog test of hive_delta.py.
# Source it from bash scripts that run inside a private network namespace (unshare -rn).
# The server keeps its config, signing key, H2 database and logs in the run directory, so the
# Unity Catalog checkout is only read.
#
# Settings (environment, with the defaults used on the pilot machine):
#   PILOT_ENGINE  holds unitycatalog/ (the v0.8.0 checkout and build), jdk/ and env.sh
#   UC_OSS_WORK   holds uc_jars.txt and the compiled token helper (written by setup.sh)

UC_OSS_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
PILOT_ENGINE=${PILOT_ENGINE:-/home/factory-user/pilot/engine}
UC_OSS_WORK=${UC_OSS_WORK:-/home/factory-user/pilot/work/uc}
UC_HOME=${UC_HOME:-$PILOT_ENGINE/unitycatalog}
UC_TAG=v0.8.0
UC_TAG_SHA=9b024ca1ec65aaedbc49d3d6df4db7e57d1c00d7
UC_PORT=8080
UC_URL="http://127.0.0.1:$UC_PORT"
UC_API="$UC_URL/api/2.1/unity-catalog"
export UC_CTRL="$UC_URL/api/1.0/unity-control"
export JAVA_HOME=${JAVA_HOME:-$PILOT_ENGINE/jdk}
export PATH="$JAVA_HOME/bin:$PATH"

# The job and its input, from this repository, pinned by hash.
UC_JOB="$UC_OSS_DIR/../../hive_delta.py"
UC_JOB_SHA256=1e04d2a4118043ab2180d344eaaff004d7adf35505f27f3cbe3936ccffa4b072
UC_KV1="$UC_OSS_DIR/../../../../resources/kv1.txt"
UC_KV1_SHA256=96e5b36ea409132ce366fc459df1644480c57c8979845ea773f39db172499fc4

# The test names stand in for the bundle variables catalog, pilot_schema and volume.
UC_CAT=uc_test_catalog
UC_SCH=uc_test_pilot
UC_VOL=uc_test_volume

uc_check_inputs() {
  echo "$UC_JOB_SHA256  $UC_JOB" | sha256sum -c --quiet - || return 1
  echo "$UC_KV1_SHA256  $UC_KV1" | sha256sum -c --quiet - || return 1
  test "$(git -C "$UC_HOME" rev-parse HEAD)" = "$UC_TAG_SHA" || return 1
  echo "hive_delta.py sha256 $UC_JOB_SHA256"
  echo "kv1.txt sha256 $UC_KV1_SHA256"
  echo "Unity Catalog $UC_TAG at $UC_TAG_SHA"
}

# The server's HTTP listener takes no bind address, so it runs in a network namespace whose
# only interface is loopback: nothing outside this process tree can reach it.
uc_private_net() {
  ip link set lo up
  local ifs
  ifs=$(ip -o link show | awk -F': ' '{print $2}' | tr '\n' ' ')
  if [ "$ifs" != "lo " ]; then
    echo "network namespace has interfaces other than lo: $ifs" >&2
    return 1
  fi
  echo "network namespace interfaces: $ifs"
}

# uc_server_start <server dir> <enable|disable> [extra server.properties line]
uc_server_start() {
  local srv=$1 auth=$2 extra=${3:-} cp
  cp=$(cat "$UC_HOME/server/target/classpath")
  mkdir -p "$srv/etc/conf" "$srv/etc/db" "$srv/etc/logs"
  cp "$UC_HOME/etc/conf/hibernate.properties" "$UC_HOME/etc/conf/server.log4j2.properties" \
    "$UC_HOME/etc/conf/cli.log4j2.properties" "$srv/etc/conf/"
  if [ ! -f "$srv/signing_key.pem" ]; then
    (umask 077 && openssl genrsa -out "$srv/signing_key.pem" 2048 2>/dev/null)
  fi
  cat > "$srv/etc/conf/server.properties" <<PROPS
server.env=dev
server.authorization=$auth
# Only the server's own tokens are used here. The server accepts no other issuer on its API,
# so these two values are placeholders that startup requires when authorization is enabled.
server.allowed-issuers=https://idp.invalid
server.audiences=pilot-uc-test
server.token-signing-private-key-file=$srv/signing_key.pem
$extra
PROPS
  if [ ! -f "$srv/etc/db/h2db.mv.db" ]; then
    # A new, empty metadata database, without the quickstart's sample data.
    (cd "$srv" && java -Xmx512m -cp "$cp" io.unitycatalog.server.UnityCatalogServer \
      --upgrade-schema > "$srv/upgrade-schema.out" 2>&1) \
      || { echo "upgrade-schema failed" >&2; tail -20 "$srv/upgrade-schema.out" >&2; return 1; }
  fi
  (cd "$srv" && exec java -Xmx512m -Dlog4j2.shutdownHookEnabled=false -cp "$cp" \
    io.unitycatalog.server.UnityCatalogServer -p "$UC_PORT" > "$srv/server.out" 2>&1) &
  UC_SERVER_PID=$!
  local i code
  for i in $(seq 1 120); do
    code=$(curl -s -o /dev/null -w '%{http_code}' "$UC_API/catalogs" || true)
    if [ "$code" != "000" ]; then
      echo "server up after ${i}s, authorization=$auth (GET /catalogs without a token: HTTP $code)"
      return 0
    fi
    if ! kill -0 "$UC_SERVER_PID" 2>/dev/null; then
      echo "server exited during startup" >&2
      tail -40 "$srv/server.out" >&2
      return 1
    fi
    sleep 1
  done
  echo "server did not answer within 120s" >&2
  return 1
}

uc_server_stop() {
  if [ -n "${UC_SERVER_PID:-}" ] && kill -0 "$UC_SERVER_PID" 2>/dev/null; then
    kill "$UC_SERVER_PID"
    wait "$UC_SERVER_PID" 2>/dev/null || true
    echo "server stopped"
  fi
  UC_SERVER_PID=
}

# Prints the listening TCP sockets in this namespace.
uc_listeners() {
  if command -v ss >/dev/null; then ss -ltn; else cat /proc/net/tcp /proc/net/tcp6; fi
}

# uc_admin_token <server dir>: prints an admin token signed with the server's key.
uc_admin_token() {
  (cd "$1" && java -cp "$(cat "$UC_HOME/server/target/classpath")" \
    io.unitycatalog.server.security.AdminTokenCommand)
}

# uc_user_token <server dir> <email>: prints a one-hour access token for that user.
uc_user_token() {
  (cd "$1" && java -cp "$UC_OSS_WORK/token-classes:$(cat "$UC_HOME/server/target/classpath")" \
    io.unitycatalog.server.security.PilotUserToken "$2")
}

# uc_call <METHOD> <url> [json body]: sends $UC_TOKEN when set. Prints "HTTP <code> <body>"
# and returns 0 for a 2xx status, 1 otherwise.
uc_call() {
  local method=$1 url=$2 body=${3:-} out code
  out=$(mktemp)
  local args=(-s -o "$out" -w '%{http_code}' -X "$method" -H 'Content-Type: application/json')
  if [ -n "${UC_TOKEN:-}" ]; then args+=(-H "Authorization: Bearer $UC_TOKEN"); fi
  if [ -n "$body" ]; then args+=(--data "$body"); fi
  code=$(curl "${args[@]}" "$url")
  echo "HTTP $code $(head -c 600 "$out")"
  rm -f "$out"
  case "$code" in 2*) return 0 ;; *) return 1 ;; esac
}

# uc_json_field <field>: reads "HTTP 200 {json}" on stdin and prints one top-level field.
uc_json_field() {
  python -c 'import json, sys
print(json.loads(sys.stdin.read().split(" ", 2)[2])[sys.argv[1]])' "$1"
}

# uc_put_kv1 <volume storage_location URL> <volumes root>
# Copies kv1.txt into the volume's storage directory and links
# <volumes root>/<catalog>/<schema>/<volume> to it, the layout of a /Volumes path.
uc_put_kv1() {
  local dir=${1#file://} root=$2
  mkdir -p "$dir" "$root/$UC_CAT/$UC_SCH"
  cp "$UC_KV1" "$dir/kv1.txt"
  ln -sfn "$dir" "$root/$UC_CAT/$UC_SCH/$UC_VOL"
}

# uc_run_job <work dir> <volumes root> [token]
# Runs hive_delta.py unchanged through spark-submit with the Unity Catalog Spark connector.
uc_run_job() {
  local wd=$1 vroot=$2 tok=${3:-} rc
  mkdir -p "$wd"
  local conf=(--jars "$(cat "$UC_OSS_WORK/uc_jars.txt")"
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
    --conf "spark.sql.catalog.$UC_CAT=io.unitycatalog.spark.UCSingleCatalog"
    --conf "spark.sql.catalog.$UC_CAT.uri=$UC_URL"
    # A present token key selects static auth. The connector documents an empty one as the
    # way to reach a server with server.authorization=disable.
    --conf "spark.sql.catalog.$UC_CAT.token=$tok"
    --conf "spark.sql.defaultCatalog=$UC_CAT")
  (cd "$wd" && spark-submit "${conf[@]}" "$UC_JOB" \
    --input "/Volumes/$UC_CAT/$UC_SCH/$UC_VOL/kv1.txt" --table "$UC_CAT.$UC_SCH.pilot_src" \
    --output-dir "$wd/out" --volumes-root "$vroot" > "$wd/job.log" 2>&1)
  rc=$?
  if [ -n "$tok" ] && grep -qF "$tok" "$wd/job.log"; then
    sed -i "s|$tok|<token redacted>|g" "$wd/job.log"
  fi
  echo "$rc" > "$wd/exit_code"
  return "$rc"
}

# uc_job_error <work dir>: the log line that names why the job failed.
uc_job_error() {
  local line
  line=$(grep -m1 -E 'PERMISSION_DENIED|PermissionDenied|UNAUTHENTICATED|HTTP 40[13]' \
    "$1/job.log")
  if [ -z "$line" ]; then
    line=$(grep -E '^[A-Za-z0-9_.$]+(Exception|Error): ' "$1/job.log" | tail -1)
  fi
  echo "${line:0:400}"
}
