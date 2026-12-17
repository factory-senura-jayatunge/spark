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

"""Plants faults in copies of the recorded Databricks results and requires
reconcile_databricks.py to fail the expected checks. Standard library only."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
SQL = os.path.normpath(os.path.join(HERE, "..", ".."))
KV1 = os.path.normpath(os.path.join(SQL, "..", "..", "resources", "kv1.txt"))


def edit_json(path, fn):
    with open(path, encoding="utf-8") as f:
        d = json.load(f)
    fn(d)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(d, f)


def change_value(d):
    d["rows"][0][1] = "val_X"


def change_bytes(d):
    d["rows_hex"][0][1] = "00"


def drop_row(d):
    d["rows"].pop()
    d["rows_hex"].pop()
    d["count"] -= 1


def append_history(d):
    d["history"][0]["operationParameters"]["mode"] = "Append"


def double_last_version(d):
    d["version_counts"][str(max(int(v) for v in d["version_counts"]))] = 1000


def string_key(d):
    d["column_types"] = ["STRING", "STRING"]


def failed_run(d):
    d["state"]["result_state"] = "FAILED"


def other_job(d):
    d["job_id"] = 1


def stdout_missing_line(p):
    with open(p, encoding="utf-8") as f:
        lines = f.read().splitlines()
    lines.remove(next(x for x in lines if x.startswith("Key: 5")))
    with open(p, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def other_sha(p):
    with open(p, "w") as f:
        f.write("0" * 64 + "\n")


def v1_join_drop(d):
    d["joined"].pop()


def earlier_version(d):
    d["version"] -= 1


CASES = {
    "baseline_no_change": ([], []),
    "run2_value_changed": ([("run2/capture.json", change_value)], ["DB2", "DB4"]),
    "run1_value_bytes_changed": ([("run1/capture.json", change_bytes)], ["DB1"]),
    "run2_row_dropped": ([("run2/capture.json", drop_row)], ["DB2", "DB4"]),
    "run2_history_appends": ([("run2/capture.json", append_history)], ["DB3"]),
    "last_version_holds_1000_rows": ([("run2/capture.json", double_last_version)], ["DB3"]),
    "earlier_history_appends": ([("before_run1/capture.json", append_history)], ["DB3"]),
    "key_column_is_string": ([("run1/capture.json", string_key)], ["DB1"]),
    "run1_failed": ([("run1/run.json", failed_run)], ["DB0"]),
    "runs_on_two_jobs": ([("run2/run.json", other_job)], ["DB0"]),
    "stdout_misses_a_key_line": ([("run2/stdout.txt", stdout_missing_line)], ["DB2", "DB4", "DB5"]),
    "deployed_script_differs": ([("deployed_python_file.sha256", other_sha)], ["F0"]),
    "time_travel_join_differs": ([("run2/capture_run1_version.json", v1_join_drop)], ["DB6"]),
    "time_travel_reads_wrong_version": ([("run2/capture_run1_version.json", earlier_version)],
                                        ["DB6"]),
}


def run(results_dir, out):
    cmd = [sys.executable, "-I", "-B", os.path.join(HERE, "reconcile_databricks.py"),
           "--kv1", KV1, "--hive-delta", os.path.join(SQL, "hive_delta.py"),
           "--deployed-sha256", os.path.join(results_dir, "deployed_python_file.sha256"),
           "--hive-run1", os.path.join(results_dir, "hive", "hive_capture_run1.json"),
           "--hive-run2", os.path.join(results_dir, "hive", "hive_capture_run2.json"),
           "--before-run1", os.path.join(results_dir, "before_run1", "capture.json"),
           "--run", os.path.join(results_dir, "run1"), "--run", os.path.join(results_dir, "run2"),
           "--run1-version-after-run2",
           os.path.join(results_dir, "run2", "capture_run1_version.json"),
           "--out", out]
    p = subprocess.run(cmd, capture_output=True, text=True)
    with open(out, encoding="utf-8") as f:
        return p.returncode, json.load(f)["failed"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=os.path.join(HERE, "results"))
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    report, ok_cases = {}, 0
    with tempfile.TemporaryDirectory() as tmp:
        for name, (edits, want) in CASES.items():
            d = os.path.join(tmp, name)
            shutil.copytree(a.results, d)
            for rel, fn in edits:
                p = os.path.join(d, rel)
                if rel.endswith(".json"):
                    edit_json(p, fn)
                else:
                    fn(p)
            code, failed = run(d, os.path.join(tmp, name + ".json"))
            ok = sorted(failed) == sorted(want) and (code == 0) == (not want)
            ok_cases += ok
            report[name] = {"expected_failures": want, "failed": failed, "exit": code,
                            "as_expected": ok}
            print(f"{'OK  ' if ok else 'BAD '} {name}: expected {want}, got {failed}")
    if a.out:
        with open(a.out, "w") as f:
            json.dump(report, f, indent=1)
    n = len(CASES)
    print(f"{ok_cases}/{n} cases as expected ({n - 1} planted faults plus the unchanged "
          "baseline).")
    return 0 if ok_cases == n else 1


if __name__ == "__main__":
    sys.exit(main())
