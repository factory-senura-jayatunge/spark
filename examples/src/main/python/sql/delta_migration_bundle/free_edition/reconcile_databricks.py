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

"""Reconciles two Databricks runs of hive_delta.py with Hive, offline.

Inputs are files recorded from the workspace: each run's Jobs API result and stdout, and
the read-only table captures made by capture_sql.py. They are compared with the Python
Hive model and with measured Hive captures from ../../delta_migration/reconcile, using that
reconciliation's own comparison functions. Standard library only, no workspace access.
"""

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "delta_migration", "reconcile"))
import engine_reconcile as er  # noqa: E402
import hive_model  # noqa: E402

HIVE_DELTA_SHA256 = "bd49e566cf2d538ce3cb67b9b01843de6d9beaa93ab2533c70ce1abd244886bd"
EXPECTED_ROWS = 500
results = []


def check(cid, desc, ok, **details):
    results.append({"id": cid, "check": desc, "result": "PASS" if ok else "FAIL",
                    "details": details})


def info(cid, desc, **details):
    results.append({"id": cid, "check": desc, "result": "INFO", "details": details})


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def read_sha(path):
    with open(path, encoding="utf-8") as f:
        return f.read().split()[0]


def printed_lines(stdout):
    return [x for x in stdout.splitlines() if x.startswith("Key: ")]


def shown_count(stdout):
    m = re.search(r"\|COUNT\(\*\)\|\n\+-+\+\n\|\s*(\d+)\|", stdout)
    return int(m.group(1)) if m else None


def history(cap):
    """The capture's history, oldest first, in the shape engine_reconcile.history_check reads."""
    out = []
    for h in sorted(cap["history"], key=lambda x: int(x["version"])):
        v = int(h["version"])
        out.append({"version": v, "operation": h["operation"],
                    "operationParameters": h.get("operationParameters") or {},
                    "rows_at_version": cap["version_counts"][str(v)]})
    return out


def load_run(run_dir):
    run = er.load(os.path.join(run_dir, "run.json"))
    with open(os.path.join(run_dir, "stdout.txt"), encoding="utf-8") as f:
        stdout = f.read()
    cap = er.load(os.path.join(run_dir, "capture.json"))
    # The capture holds the table. The lines the job printed come from its own stdout.
    table = dict(cap, printed=printed_lines(stdout))
    return {"run": run, "stdout": stdout, "capture": cap, "table": table}


def model_one_load(kv1):
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, "model.json")
        hive_model.main(["--input", kv1, "--warehouse", os.path.join(tmp, "wh"),
                         "--runs", "1", "--out", out])
        return er.load(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--kv1", required=True)
    ap.add_argument("--hive-delta", required=True, help="hive_delta.py from this branch")
    ap.add_argument("--deployed-sha256", required=True,
                    help="file holding the sha256 of the python_file the job ran, as exported "
                    "from the workspace")
    ap.add_argument("--hive-run1", required=True, help="measured Hive capture after run 1")
    ap.add_argument("--hive-run2", required=True, help="measured Hive capture after run 2")
    ap.add_argument("--before-run1", required=True,
                    help="capture of the table made just before run 1. The table may already "
                    "hold versions from earlier runs")
    ap.add_argument("--run", action="append", required=True,
                    help="recorded run folder, once per run, in run order")
    ap.add_argument("--run1-version-after-run2", required=True,
                    help="capture of the version run 1 wrote, made after run 2")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()

    shas = {"kv1.txt": sha256(a.kv1), "hive_delta.py": sha256(a.hive_delta),
            "deployed python_file": read_sha(a.deployed_sha256)}
    check("F0", "kv1.txt and hive_delta.py match their pinned sha256, and the job ran that "
          "same hive_delta.py", shas["kv1.txt"] == er.PINNED["kv1.txt"]
          and shas["hive_delta.py"] == HIVE_DELTA_SHA256
          and shas["deployed python_file"] == HIVE_DELTA_SHA256, sha256=shas)

    model = model_one_load(a.kv1)
    hive1, hive2 = er.load(a.hive_run1), er.load(a.hive_run2)
    runs = [load_run(d) for d in a.run]
    states = [(r["run"]["run_id"], r["run"]["job_id"], r["run"]["state"].get("result_state"))
              for r in runs]
    tables = {r["capture"]["table"] for r in runs}
    check("DB0", "the job ran twice on one table, both runs succeeded and both captures exist",
          len(runs) == 2 and all(s[2] == "SUCCESS" for s in states)
          and len({s[1] for s in states}) == 1 and len(tables) == 1,
          runs=states, tables=sorted(tables))

    for n, r in enumerate(runs, 1):
        c = r["table"]
        cmp = er.compare_outputs(model, c)
        types_ok = (c["column_types"] == ["INT", "STRING"]
                    and c["join_types"] == ["LONG", "STRING", "INT", "STRING"])
        check(f"DB{n}", f"table after run {n} equals the Hive model after one load "
              f"({EXPECTED_ROWS} rows, value bytes included), key INT, records.key BIGINT",
              cmp["all_equal"] and c["count"] == EXPECTED_ROWS
              and er.non_decreasing(c["filtered"]) and types_ok,
              compare=cmp, column_types=c["column_types"], join_types=c["join_types"])

    # Versions written before run 1 (earlier runs of the same job) must follow the same
    # pattern, so the whole history is checked with the version offset they set.
    before = er.load(a.before_run1)
    base = max(int(v) for v in before["version_counts"])
    ok_b, ops_b, want_b = er.history_check(history(before), base, EXPECTED_ROWS)
    hist = [{"before_run1": True, "ok": ok_b, "measured": ops_b, "expected": want_b}]
    for n, r in enumerate(runs, 1):
        ok_n, ops, want = er.history_check(history(r["capture"]), base + n, EXPECTED_ROWS)
        hist.append({"after_run": n, "ok": ok_n, "measured": ops, "expected": want})
    check("DB3", "history: v0 CREATE TABLE (0 rows), then only WRITE Overwrite versions of "
          f"{EXPECTED_ROWS} rows, and each run adds exactly one", all(x["ok"] for x in hist),
          versions_before_run1=base, history=hist,
          engine=sorted({h.get("engineInfo") for h in runs[-1]["capture"]["history"]}))

    cmp = er.compare_outputs(hive1, runs[-1]["table"])
    check("DB4", "Databricks after run 2 equals measured Hive after one load, value bytes "
          "and printed lines included", cmp["all_equal"], compare=cmp)
    cmp2 = er.compare_outputs(hive2, runs[-1]["table"])
    info("DB4i", "Databricks after run 2 vs measured Hive after its second run (differs by "
         "design: Hive appends on rerun, the Delta job overwrites)",
         all_equal=cmp2["all_equal"], hive_count=hive2["count"],
         databricks_count=runs[-1]["table"]["count"])

    shown = [shown_count(r["stdout"]) for r in runs]
    printed = [r["table"]["printed"] for r in runs]
    check("DB5", "each run's stdout prints COUNT(*) 500 and the same Key lines as hive.py "
          "after one load, in the same order",
          shown == [EXPECTED_ROWS] * 2 and all(p == hive1["printed"] for p in printed),
          shown_counts=shown, printed_counts=[len(p) for p in printed])

    v1 = er.load(a.run1_version_after_run2)
    v1_table = dict(v1, printed=model["printed"])
    cmp = er.compare_outputs(model, v1_table)
    check("DB6", f"time travel after run 2: version {base + 1}, written by run 1, still "
          "equals the one-load result", cmp["all_equal"] and v1["version"] == base + 1,
          compare=cmp, version=v1["version"])

    failed = [r["id"] for r in results if r["result"] == "FAIL"]
    report = {"overall": "PASS" if not failed else "FAIL", "failed": failed,
              "label": "Databricks Free Edition, not the bank's Azure workspace",
              "results": results}
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=1, default=str)
        f.write("\n")
    for r in results:
        print(f"{r['result']} {r['id']} {r['check']}")
    passed = sum(r["result"] == "PASS" for r in results)
    total = sum(r["result"] != "INFO" for r in results)
    print(f"{passed}/{total} checks passed, overall={report['overall']} failed={failed}. "
          "Databricks Free Edition, not the bank's Azure workspace.")
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
