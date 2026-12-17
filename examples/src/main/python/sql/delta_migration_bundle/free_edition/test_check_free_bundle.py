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

"""Mutation test for check_free_bundle.py: each planted fault must fail the named checks.

Copies both bundles and ../../hive_delta.py into a scratch folder, changes one thing, and
runs the checker on the copy. The real files are never changed.

  python3 -I -B test_check_free_bundle.py [--workdir DIR] [--out JSON]
"""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
YML = (HERE / "databricks.yml").read_text()
README = (HERE / "README.md").read_text()
REVIEWED = (HERE.parent / "databricks.yml").read_text()
REVIEWED_README = (HERE.parent / "README.md").read_text()
SCRIPT = (HERE.parent.parent / "hive_delta.py").read_text()

ITEM = "              - "
TABLE_LINE = ITEM + '"${var.catalog}.${var.pilot_schema}.pilot_src"\n'
MAX_RUNS = "      max_concurrent_runs: 1\n"
ENV_SPEC = '            environment_version: "4"\n'
TASK_ENV = '          environment_key: "serverless_no_packages"\n'
RETRIES = "          max_retries: 0\n"
SP_VALUE = '      pilot_sp_application_id: "<free_pilot_sp_application_id>"\n'
SCHEDULE = ('      schedule:\n        quartz_cron_expression: "0 0 * * * ?"\n'
            '        timezone_id: "UTC"\n')
TRIGGER = ('      trigger:\n        file_arrival:\n'
           '          url: "/Volumes/${var.catalog}/${var.pilot_schema}/${var.volume}/"\n')
CLUSTER = ('      job_clusters:\n        - job_cluster_key: "c"\n          new_cluster:\n'
           '            spark_version: "16.4.x-scala2.12"\n            num_workers: 1\n')


def edit(text, old, new):
    if old not in text:
        raise AssertionError(f"mutation anchor not found: {old!r}")
    return text.replace(old, new, 1)


def yml(old, new):
    return {"yml": edit(YML, old, new)}


MUTANTS = [
    ("baseline, no change", {}, set()),
    ("job gets a schedule", yml(MAX_RUNS, MAX_RUNS + SCHEDULE), {"FB5"}),
    ("job gets a file arrival trigger", yml(MAX_RUNS, MAX_RUNS + TRIGGER), {"FB5"}),
    ("job gets a job cluster", yml(MAX_RUNS, MAX_RUNS + CLUSTER), {"FB5"}),
    ("task runs on an existing cluster",
     yml(TASK_ENV, TASK_ENV + '          existing_cluster_id: "0000-000000-abcdefgh"\n'),
     {"FB6"}),
    ("environment installs a package",
     yml(ENV_SPEC, ENV_SPEC + '            dependencies:\n              - "delta-spark"\n'),
     {"FB6"}),
    ("environment uses a base environment",
     yml(ENV_SPEC, '            base_environment: "/Workspace/env.yaml"\n'), {"FB6"}),
    ("task retries twice", yml(RETRIES, "          max_retries: 2\n"), {"FB7"}),
    ("job passes --output-dir",
     yml(TABLE_LINE, TABLE_LINE + f'{ITEM}"--output-dir"\n{ITEM}"/tmp/out"\n'),
     {"FB7", "FB10"}),
    ("table name src",
     yml(TABLE_LINE, ITEM + '"${var.catalog}.${var.pilot_schema}.src"\n'), {"FB7", "FB10"}),
    ("python_file points at hive.py",
     yml('python_file: "../../hive_delta.py"', 'python_file: "../../hive.py"'), {"FB7"}),
    ("runs as a person",
     yml('run_as:\n  service_principal_name: "${var.pilot_sp_application_id}"',
         'run_as:\n  user_name: "someone@example.com"'), {"FB3"}),
    ("service principal gets CAN_MANAGE",
     yml('  - level: "CAN_VIEW"', '  - level: "CAN_MANAGE"'), {"FB4"}),
    ("workspace host hard-coded",
     yml("    default: true\n",
         '    default: true\n    workspace:\n      host: "https://workspace.example.invalid"\n'),
     {"FB9"}),
    ("target in development mode",
     yml("    default: true\n", '    default: true\n    mode: "development"\n'), {"FB9"}),
    ("service principal id committed",
     yml(SP_VALUE, '      pilot_sp_application_id: "00000000-1111-2222-3333-444444444444"\n'),
     {"FB9"}),
    ("reviewed job gains a retry the free job lacks",
     {"reviewed": edit(REVIEWED, RETRIES, "          max_retries: 1\n")}, {"FB7"}),
    ("README drops the Free Edition label",
     {"readme": edit(README, "Databricks Free Edition, not the bank's Azure workspace",
                     "Databricks")}, {"FB11"}),
]


def run(work, name, files):
    root = work / name.replace(" ", "_").replace(",", "")
    rdir = root / "sql" / "delta_migration_bundle"
    fdir = rdir / "free_edition"
    fdir.mkdir(parents=True)
    (fdir / "databricks.yml").write_text(files.get("yml", YML))
    (fdir / "README.md").write_text(files.get("readme", README))
    (rdir / "databricks.yml").write_text(files.get("reviewed", REVIEWED))
    (rdir / "README.md").write_text(REVIEWED_README)
    (root / "sql" / "hive_delta.py").write_text(SCRIPT)
    (root / "sql" / "hive.py").write_text("# stand-in for the original example\n")
    out = root / "result.json"
    cmd = [sys.executable, "-I", "-B", str(HERE / "check_free_bundle.py"),
           "--bundle-dir", str(fdir), "--reviewed-dir", str(rdir), "--out", str(out)]
    p = subprocess.run(cmd, capture_output=True, text=True)
    if not out.exists():
        return p.returncode, {"CRASH: " + (p.stderr.strip().splitlines() or ["no output"])[-1]}
    rep = json.loads(out.read_text())
    return p.returncode, {r["id"] for r in rep["results"] if not r["pass"]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    work = Path(a.workdir) if a.workdir else Path(tempfile.mkdtemp(prefix="free-mutants-"))
    if work.exists() and any(work.iterdir()):
        raise SystemExit(f"--workdir {work} must be empty")
    work.mkdir(parents=True, exist_ok=True)
    rows, ok_all = [], True
    for name, files, expect in MUTANTS:
        code, failed = run(work, name, files)
        ok = (code == 1 and expect <= failed) if expect else (code == 0 and not failed)
        ok_all &= ok
        rows.append({"mutant": name, "exit": code, "expected_failures": sorted(expect),
                     "actual_failures": sorted(failed), "ok": ok})
        print(f"{'OK    ' if ok else 'WRONG '} {name}: exit={code} "
              f"expected {sorted(expect)} got {sorted(failed)}")
    n_ok = sum(r["ok"] for r in rows)
    print(f"{n_ok}/{len(rows)} cases as expected "
          f"({len(rows) - 1} planted faults plus the unchanged baseline).")
    if a.out:
        Path(a.out).write_text(json.dumps({"all_ok": ok_all, "cases": rows}, indent=2) + "\n")
    return 0 if ok_all else 1


if __name__ == "__main__":
    sys.exit(main())
