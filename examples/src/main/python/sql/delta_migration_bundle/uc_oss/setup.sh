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
# One-time setup for the open-source Unity Catalog test, on a machine with network access:
#   1. clones Unity Catalog v0.8.0 into $PILOT_ENGINE/unitycatalog if it is not there
#   2. builds its server and CLI from source with its own build/sbt (JDK 17)
#   3. resolves the Unity Catalog Spark connector and Delta from Maven into the Ivy cache
#   4. compiles the test-user token helper against the server's classpath
# Run as: flock "$PILOT_SPARK_LOCK" bash setup.sh   (after . "$PILOT_ENGINE/env.sh")
set -eu
. "$(dirname "${BASH_SOURCE[0]}")/uc_lib.sh"
mkdir -p "$UC_OSS_WORK"
if [ ! -d "$UC_HOME/.git" ]; then
  git clone --branch "$UC_TAG" --depth 1 https://github.com/unitycatalog/unitycatalog.git "$UC_HOME"
fi
test "$(git -C "$UC_HOME" rev-parse HEAD)" = "$UC_TAG_SHA"

# sbt, Coursier and Ivy caches stay under $PILOT_ENGINE/uc-home.
H="$PILOT_ENGINE/uc-home"
mkdir -p "$H"
(
  export HOME="$H" COURSIER_CACHE="$H/coursier"
  export SBT_OPTS="-Duser.home=$H -Dsbt.global.base=$H/.sbt -Dsbt.boot.directory=$H/.sbt/boot
    -Dsbt.ivy.home=$H/.ivy2 -Dsbt.coursier.home=$H/coursier"
  cd "$UC_HOME"
  java -version 2>&1 | head -1
  build/sbt -J-Xmx2G -J-Duser.home="$H" server/package cli/package
)
ls -l "$UC_HOME/server/target/classpath" "$UC_HOME"/server/target/unitycatalog-server-*.jar

python -B "$UC_OSS_DIR/resolve_jars.py" "$UC_OSS_WORK/uc_jars.txt"

rm -rf "$UC_OSS_WORK/token-classes"
javac -d "$UC_OSS_WORK/token-classes" -cp "$(cat "$UC_HOME/server/target/classpath")" \
  "$UC_OSS_DIR/PilotUserToken.java"
echo "setup done"
