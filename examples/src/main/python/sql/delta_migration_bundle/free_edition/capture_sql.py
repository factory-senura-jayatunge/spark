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

"""Read-only capture of pilot_src on Databricks through the SQL Statement Execution API.

Writes the same fields as ../../delta_migration/reconcile/spark_capture.py delta (rows,
rows_hex, count, frequencies, filtered, joined, history), so the reconciliation can compare
them with Hive. Standard library only. Every call goes through the Databricks CLI
(`databricks api post`), which reads the workspace and token from its own profile, so this
script never sees the token. Only SELECT, DESCRIBE HISTORY and DESCRIBE DETAIL are sent.
"""

import argparse
import json
import re
import shlex
import subprocess
import sys
import time

IDENT = r"[A-Za-z_][A-Za-z0-9_]*"
TABLE_RE = re.compile(rf"({IDENT})\.({IDENT})\.pilot_src")
ALLOWED = re.compile(r"^(SELECT|DESCRIBE HISTORY|DESCRIBE DETAIL) ")


class Sql:
    def __init__(self, cli, warehouse_id):
        self.cli = cli
        self.warehouse_id = warehouse_id

    def api(self, method, path, body=None):
        cmd = [*self.cli, "api", method, path]
        if body is not None:
            cmd += ["--json", json.dumps(body)]
        out = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if out.returncode != 0:
            raise RuntimeError(f"{method} {path} failed: {out.stderr.strip()[:500]}")
        return json.loads(out.stdout)

    def query(self, statement):
        if not ALLOWED.match(statement):
            raise ValueError(f"refusing a statement that is not read-only: {statement!r}")
        r = self.api("post", "/api/2.0/sql/statements", {
            "warehouse_id": self.warehouse_id, "statement": statement,
            "wait_timeout": "50s", "on_wait_timeout": "CONTINUE",
            "format": "JSON_ARRAY", "disposition": "INLINE",
        })
        while r["status"]["state"] in ("PENDING", "RUNNING"):
            time.sleep(2)
            r = self.api("get", f"/api/2.0/sql/statements/{r['statement_id']}")
        if r["status"]["state"] != "SUCCEEDED":
            raise RuntimeError(f"{statement!r}: {json.dumps(r['status'])[:500]}")
        cols = [c["name"] for c in r["manifest"]["schema"]["columns"]]
        rows = list((r.get("result") or {}).get("data_array") or [])
        chunk = (r.get("result") or {}).get("next_chunk_internal_link")
        while chunk:
            nxt = self.api("get", chunk)
            rows += nxt.get("data_array") or []
            chunk = nxt.get("next_chunk_internal_link")
        types = [c["type_name"] for c in r["manifest"]["schema"]["columns"]]
        return cols, types, rows


def as_int(v):
    return None if v is None else int(v)


def capture(sql, table, version=None):
    m = TABLE_RE.fullmatch(table)
    if not m:
        raise ValueError("--table must be <catalog>.<schema>.pilot_src with simple identifiers")
    src = "`{}`.`{}`.`pilot_src`".format(*m.group(1, 2))
    at = f"{src} VERSION AS OF {int(version)}" if version is not None else src
    out = {"table": table, "version": version}
    _, types, rows = sql.query(f"SELECT key, value FROM {at}")
    out["column_types"] = types
    out["rows"] = [[as_int(k), v] for k, v in rows]
    _, _, rows = sql.query(f"SELECT key, hex(value) FROM {at}")
    out["rows_hex"] = [[as_int(k), h] for k, h in rows]
    _, _, rows = sql.query(f"SELECT COUNT(*) FROM {at}")
    out["count"] = int(rows[0][0])
    _, _, rows = sql.query(f"SELECT key, COUNT(*) AS n FROM {at} GROUP BY key ORDER BY key")
    out["frequencies"] = [[as_int(k), int(n)] for k, n in rows]
    _, _, rows = sql.query(f"SELECT key, value FROM {at} WHERE key < 10 ORDER BY key")
    out["filtered"] = [[as_int(k), v] for k, v in rows]
    out["printed"] = ["Key: %d, Value: %s" % (k, v) for k, v in out["filtered"]]
    # The same records view hive.py builds: keys 1 to 100 as BIGINT, value val_<key>.
    _, jtypes, rows = sql.query(
        "SELECT r.key AS r_key, r.value AS r_value, s.key AS s_key, s.value AS s_value FROM "
        "(SELECT id AS key, concat('val_', id) AS value FROM range(1, 101)) r "
        f"JOIN {at} s ON r.key = s.key")
    out["joined"] = [[as_int(a), b, as_int(c), d] for a, b, c, d in rows]
    out["join_types"] = jtypes
    cols, _, rows = sql.query(f"DESCRIBE HISTORY {src}")
    keep = ("version", "operation", "operationParameters", "operationMetrics",
            "isBlindAppend", "readVersion", "engineInfo")
    out["history"] = [{c: v for c, v in zip(cols, r) if c in keep} for r in rows]
    for h in out["history"]:
        for k in ("operationParameters", "operationMetrics"):
            if isinstance(h.get(k), str) and h[k].startswith("{"):
                h[k] = json.loads(h[k])
    out["version_counts"] = {}
    for h in out["history"]:
        v = int(h["version"])
        _, _, rows = sql.query(f"SELECT COUNT(*) FROM {src} VERSION AS OF {v}")
        out["version_counts"][str(v)] = int(rows[0][0])
    cols, _, rows = sql.query(f"DESCRIBE DETAIL {src}")
    detail = dict(zip(cols, rows[0])) if rows else {}
    out["detail"] = {k: detail.get(k) for k in ("format", "numFiles", "partitionColumns")}
    _, _, rows = sql.query("SELECT version()")
    out["sql_engine_version"] = rows[0][0]
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--warehouse-id", required=True)
    ap.add_argument("--table", required=True)
    ap.add_argument("--version", type=int, default=None)
    ap.add_argument("--out", required=True)
    ap.add_argument("--cli", default="databricks",
                    help='CLI command as one string, for example "databricks --profile <profile>"')
    a = ap.parse_args()
    data = capture(Sql(shlex.split(a.cli), a.warehouse_id), a.table, a.version)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
        f.write("\n")
    print(f"captured {a.table}: {data['count']} rows, {len(data['history'])} versions")


if __name__ == "__main__":
    sys.exit(main())
