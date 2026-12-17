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
"""Checks one hive_delta.py output file against kv1.txt, parsed here without Spark.

Usage: check_output.py <hive_delta_output.json> <kv1.txt> <expected overwrite count>
Prints a JSON summary and exits 1 when a check fails.
"""
import collections
import json
import sys


def expected_rows(path):
    rows = []
    with open(path, "rb") as f:
        data = f.read()
    for line in data.split(b"\n"):
        if line == b"" and data.endswith(b"\n"):
            continue
        key, value = line.split(b"\x01")
        rows.append((int(key), None if value == b"\\N" else value.decode("utf-8")))
    return rows


def main(out_path, kv1_path, overwrites):
    with open(out_path, encoding="utf-8") as f:
        out = json.load(f)
    want = expected_rows(kv1_path)
    got = [tuple(r) for r in out["rows"]]
    history = sorted(out["history"], key=lambda h: h["version"])
    hist = [
        {"version": h["version"], "operation": h["operation"],
         "mode": (h.get("operationParameters") or {}).get("mode")}
        for h in history
    ]
    writes = [h for h in hist if h["operation"] != "CREATE TABLE"]
    checks = {
        "count_500": out["count"] == 500 and len(got) == 500,
        "rows_match_kv1": collections.Counter(got) == collections.Counter(want),
        "create_once_at_v0":
            [h["version"] for h in hist if h["operation"] == "CREATE TABLE"] == [0],
        "every_write_is_overwrite": all(
            h["operation"] == "WRITE" and h["mode"] == "Overwrite" for h in writes),
        "overwrite_count": len(writes) == overwrites,
    }
    summary = {"table": out["table"], "count": out["count"], "kv1_rows": len(want),
               "history": hist, "checks": checks, "ok": all(checks.values())}
    print(json.dumps(summary))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2], int(sys.argv[3])))
