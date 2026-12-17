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

"""Mutation test for check_bundle.py: each planted fault must fail the named checks.

Copies the bundle and ../hive_delta.py into a scratch folder, changes one thing,
and runs the checker on the copy. The real files are never changed.

  python3 -I -B test_check_bundle.py [--workdir DIR] [--out JSON]
"""

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
YML = (HERE / "databricks.yml").read_text()
README = (HERE / "README.md").read_text()
SCRIPT = (HERE.parent / "hive_delta.py").read_text()

ITEM = "              - "
TABLE_LINE = ITEM + '"${var.catalog}.${var.pilot_schema}.pilot_src"\n'
TABLE_VALUE = '"${var.catalog}.${var.pilot_schema}.pilot_src"'
DEV_ROOT = '    workspace:\n      root_path: "/Workspace/<dev_pilot_folder>'
PROD_SP = '      pilot_sp_application_id: "<prod_pilot_sp_application_id>"\n'
SELECT_GRANT = "GRANT SELECT ON TABLE <catalog>.<pilot_schema>.pilot_src"
VOLUME_SQL = "CREATE VOLUME <catalog>.<pilot_schema>.<volume>;\n"


def edit(text, old, new):
    if old not in text:
        raise AssertionError(f"mutation anchor not found: {old!r}")
    return text.replace(old, new, 1)


def yml(old, new):
    return {"yml": edit(YML, old, new)}


def readme(old, new):
    return {"readme": edit(README, old, new)}


def script(old, new):
    return {"script": edit(SCRIPT, old, new)}


def extra_params(*values):
    return yml(TABLE_LINE, TABLE_LINE + "".join(f'{ITEM}"{v}"\n' for v in values))


SCHEDULE = ('      schedule:\n        quartz_cron_expression: "0 0 * * * ?"\n'
            '        timezone_id: "UTC"\n')

MUTANTS = [
    ("baseline, no change", {}, set()),
    ("job gets a schedule",
     yml("      max_concurrent_runs: 1\n", "      max_concurrent_runs: 1\n" + SCHEDULE), {"B6"}),
    ("task retries", yml("max_retries: 0", "max_retries: 1"), {"B8"}),
    ("cluster without access mode isolation", yml('"USER_ISOLATION"', '"NONE"'), {"B8"}),
    ("extra --mode parameter", extra_params("--mode", "append"), {"P1", "V1"}),
    ("job passes --volumes-root", extra_params("--volumes-root", "/dbfs/mnt/other"),
     {"P1", "V1"}),
    ("job passes --output-dir", extra_params("--output-dir", "/tmp/out"), {"P1", "V1"}),
    ("table name src",
     yml(TABLE_VALUE, '"${var.catalog}.${var.pilot_schema}.src"'), {"P2", "V1"}),
    ("prod catalog set to a real name",
     yml('catalog: "<prod_catalog>"', 'catalog: "main"'), {"B3"}),
    ("dev workspace host hard-coded",
     yml(DEV_ROOT, DEV_ROOT.replace(
         "    workspace:\n",
         '    workspace:\n      host: "https://adb-1.azuredatabricks.net"\n')), {"B3"}),
    ("prod drops the service principal variable", yml(PROD_SP, ""), {"B3", "V3"}),
    ("runs as a person",
     yml('service_principal_name: "${var.pilot_sp_application_id}"',
         'user_name: "someone@example.com"'), {"B4"}),
    ("python_file points at hive.py", yml('"../hive_delta.py"', '"../hive.py"'),
     {"B9", "P1"}),
    ("variable gets a default",
     yml("  volume:\n    description:", '  volume:\n    default: "kv"\n    description:'),
     {"B2"}),
    ("unsupported YAML flow list", yml("  paths:\n    - ..\n", '  paths: [".."]\n'), {"Y1"}),
    ("unquoted yes",
     yml('pilot: "bank-hive-delta"\n        status:', "pilot: yes\n        status:"), {"Y1"}),
    ("SQL no longer marked not executed",
     readme("-- PROPOSED, NOT EXECUTED.", "-- Setup."), {"R1"}),
    ("SQL gains a DROP",
     readme(VOLUME_SQL, VOLUME_SQL + "DROP SCHEMA <catalog>.other CASCADE;\n"), {"R2"}),
    ("service principal gets WRITE VOLUME",
     readme("GRANT READ VOLUME ON VOLUME", "GRANT WRITE VOLUME ON VOLUME"), {"R3"}),
    ("reviewers get ALL PRIVILEGES",
     readme(SELECT_GRANT, SELECT_GRANT.replace("SELECT", "ALL PRIVILEGES")), {"R4"}),
    ("grant outside the pilot schema",
     readme(SELECT_GRANT, "GRANT SELECT ON TABLE prod.core.accounts"), {"R4"}),
    ("README drops a variable row",
     readme("| `volume` | `<volume>` |", "| volume | `<volume>` |"), {"R5"}),
    ("script drops its absolute --volumes-root check",
     script("    if not os.path.isabs(args.volumes_root):\n", "    if False:\n"), {"V2"}),
    ("script drops its namespace check",
     script("    if m_in.group(1, 2) != m_tb.group(1, 2):\n", "    if False:\n"), {"V2"}),
]


def run(work, name, files):
    root = work / name.replace(" ", "_").replace(",", "")
    bdir = root / "sql" / "delta_migration_bundle"
    bdir.mkdir(parents=True)
    (bdir / "databricks.yml").write_text(files.get("yml", YML))
    (bdir / "README.md").write_text(files.get("readme", README))
    (root / "sql" / "hive_delta.py").write_text(files.get("script", SCRIPT))
    if (HERE.parent / "hive.py").exists():
        shutil.copy(HERE.parent / "hive.py", root / "sql" / "hive.py")
    out = root / "result.json"
    cmd = [sys.executable, "-I", "-B", str(HERE / "check_bundle.py"),
           "--bundle-dir", str(bdir), "--out", str(out)]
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
    work = Path(a.workdir) if a.workdir else Path(tempfile.mkdtemp(prefix="bundle-mutants-"))
    if work.exists() and any(work.iterdir()):
        raise SystemExit(f"--workdir {work} must be empty")
    work.mkdir(parents=True, exist_ok=True)
    rows, ok_all = [], True
    for name, files, expect in MUTANTS:
        code, failed = run(work, name, files)
        if expect:
            ok = code == 1 and expect <= failed
        else:
            ok = code == 0 and not failed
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
