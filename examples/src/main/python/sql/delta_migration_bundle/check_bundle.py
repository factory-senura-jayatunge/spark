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

"""Offline checker for the Databricks Asset Bundle draft in this folder.

Standard library only (PyYAML is used for a cross-check when it is installed).
Contacts nothing and imports no Spark. The only code it runs from
../hive_delta.py is the argument validator, extracted with ast.
Passing says nothing about Databricks behavior: Databricks parity unverified.

  python3 -I -B check_bundle.py [--bundle-dir DIR] [--script FILE]
                                [--reviewed-job JSON] [--reviewed-mapping MD] [--out JSON]
"""

import argparse
import ast
import contextlib
import io
import json
import os
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
VARS = {"catalog", "pilot_schema", "volume", "pilot_sp_application_id", "runtime", "node_type"}
TARGETS = {"dev", "prod"}
TOP_KEYS = {"bundle", "variables", "run_as", "sync", "resources", "targets"}
TARGET_KEYS = {"default", "workspace", "variables"}
JOB_KEYS = {
    "name", "description", "tags", "max_concurrent_runs", "timeout_seconds", "job_clusters",
    "tasks",
}
FORBIDDEN_JOB = {
    "schedule", "trigger", "continuous", "email_notifications", "webhook_notifications",
    "notification_settings", "permissions", "git_source", "environments", "run_as", "queue",
}
TASK_TYPES = {
    "spark_python_task", "notebook_task", "sql_task", "python_wheel_task", "spark_jar_task",
    "spark_submit_task", "pipeline_task", "run_job_task", "dbt_task", "for_each_task",
    "condition_task",
}
NEVER = {
    "ALL PRIVILEGES", "MANAGE", "CREATE CATALOG", "WRITE FILES", "READ FILES",
    "CREATE EXTERNAL LOCATION", "CREATE STORAGE CREDENTIAL", "CREATE EXTERNAL TABLE",
    "CREATE EXTERNAL VOLUME",
}
VALIDATOR_NAMES = {"IDENT", "INPUT_RE", "TABLE_RE"}
PLACEHOLDER = re.compile(r"<[a-z_]+>")
# Sample values that stand in for placeholders when running the script's validator.
SAMPLE = {"catalog": "pilot_cat", "pilot_schema": "hive_delta_pilot", "volume": "pilot_input"}
SAMPLE_TABLE = "pilot_cat.hive_delta_pilot.pilot_src"
# Variables mapped to the placeholder names used in the README SQL and a reviewed job JSON.
REVIEWED = {v: f"<{v}>" for v in VARS}
INPUT_PARAM = "/Volumes/${var.catalog}/${var.pilot_schema}/${var.volume}/kv1.txt"
TABLE_PARAM = "${var.catalog}.${var.pilot_schema}.pilot_src"
SP = "<pilot_sp_application_id>"
SP_NEEDS = {
    ("USE CATALOG", "<catalog>"),
    ("USE SCHEMA", "<catalog>.<pilot_schema>"),
    ("READ VOLUME", "<catalog>.<pilot_schema>.<volume>"),
    ("CREATE TABLE", "<catalog>.<pilot_schema>"),
}
SETUP_SQL = [
    "CREATE SCHEMA <catalog>.<pilot_schema>;",
    "CREATE VOLUME <catalog>.<pilot_schema>.<volume>;",
]

results = []


def check(cid, desc, ok, details=None):
    results.append({"id": cid, "check": desc, "pass": bool(ok), "details": details})


class YamlSubsetError(ValueError):
    pass


class YamlSubset:
    """Block mappings, block sequences and scalars, 2-space style. Anything else is refused."""

    KEY = re.compile(r"^([A-Za-z0-9_.-]+):(?: (.*))?$")

    def __init__(self, text):
        self.lines = []
        for no, raw in enumerate(text.splitlines(), 1):
            if "\t" in raw:
                raise YamlSubsetError(f"line {no}: tab")
            s = self._strip_comment(raw, no).rstrip()
            if s.strip():
                self.lines.append([no, len(s) - len(s.lstrip(" ")), s.strip()])
        self.pos = 0

    @staticmethod
    def _strip_comment(raw, no):
        quote = None
        for i, ch in enumerate(raw):
            if quote:
                if ch == quote:
                    quote = None
            elif ch in "\"'" and (i == 0 or raw[i - 1] in " -:"):
                quote = ch
            elif ch == "#" and (i == 0 or raw[i - 1] == " "):
                return raw[:i]
        if quote:
            raise YamlSubsetError(f"line {no}: unterminated quote")
        return raw

    def parse(self):
        if not self.lines:
            return None
        doc = self._block(self.lines[0][1])
        if self.pos != len(self.lines):
            raise YamlSubsetError(f"line {self.lines[self.pos][0]}: unexpected indentation")
        return doc

    def _block(self, ind):
        return self._seq(ind) if self._is_item(self.lines[self.pos][2]) else self._map(ind)

    @staticmethod
    def _is_item(s):
        return s == "-" or s.startswith("- ")

    def _at(self, ind):
        return self.pos < len(self.lines) and self.lines[self.pos][1] == ind

    def _map(self, ind):
        out = {}
        while self._at(ind) and not self._is_item(self.lines[self.pos][2]):
            no, _, s = self.lines[self.pos]
            m = self.KEY.match(s)
            if not m:
                raise YamlSubsetError(f"line {no}: expected 'key: value'")
            key, rest = m.group(1), (m.group(2) or "").strip()
            if key in out:
                raise YamlSubsetError(f"line {no}: duplicate key {key}")
            self.pos += 1
            if rest:
                out[key] = self._scalar(rest, no)
            elif self.pos < len(self.lines) and self.lines[self.pos][1] > ind:
                out[key] = self._block(self.lines[self.pos][1])
            elif self._at(ind) and self._is_item(self.lines[self.pos][2]):
                out[key] = self._seq(ind)
            else:
                out[key] = None
        if self.pos < len(self.lines) and self.lines[self.pos][1] > ind:
            raise YamlSubsetError(f"line {self.lines[self.pos][0]}: unexpected indentation")
        return out

    def _seq(self, ind):
        out = []
        while self._at(ind) and self._is_item(self.lines[self.pos][2]):
            no, _, s = self.lines[self.pos]
            body = s[1:].lstrip(" ")
            if not body:
                raise YamlSubsetError(f"line {no}: empty sequence item")
            if self.KEY.match(body):
                child = ind + (len(s) - len(body))
                self.lines[self.pos] = [no, child, body]
                out.append(self._map(child))
            else:
                self.pos += 1
                out.append(self._scalar(body, no))
        return out

    @staticmethod
    def _scalar(s, no):
        if s[0] == '"':
            if not s.endswith('"') or len(s) < 2:
                raise YamlSubsetError(f"line {no}: bad double-quoted scalar")
            inner = s[1:-1]
            if "\\" in inner or '"' in inner:
                raise YamlSubsetError(f"line {no}: escapes are outside the supported subset")
            return inner
        if s[0] == "'":
            if not s.endswith("'") or len(s) < 2:
                raise YamlSubsetError(f"line {no}: bad single-quoted scalar")
            return s[1:-1].replace("''", "'")
        if s[0] in "[]{}&*!|>%@`," or ": " in s or s.endswith(":"):
            raise YamlSubsetError(f"line {no}: unsupported plain scalar {s!r}")
        if re.fullmatch(r"-?[0-9]+", s):
            return int(s)
        if s in ("true", "false"):
            return s == "true"
        if s.lower() in ("yes", "no", "on", "off", "null", "~", "y", "n"):
            raise YamlSubsetError(f"line {no}: ambiguous plain scalar {s!r}, quote it")
        return s


def resolve(value, variables, bundle_name, target):
    def sub(m):
        ref = m.group(1)
        if ref.startswith("var."):
            name = ref[4:]
            if name not in variables:
                raise KeyError(ref)
            return variables[name]
        if ref == "bundle.name":
            return bundle_name
        if ref == "bundle.target":
            return target
        raise KeyError(ref)

    if isinstance(value, str):
        return re.sub(r"\$\{([^}]+)\}", sub, value)
    if isinstance(value, list):
        return [resolve(v, variables, bundle_name, target) for v in value]
    if isinstance(value, dict):
        return {k: resolve(v, variables, bundle_name, target) for k, v in value.items()}
    return value


def is_validator_node(n):
    if isinstance(n, ast.Assign):
        return any(isinstance(t, ast.Name) and t.id in VALIDATOR_NAMES for t in n.targets)
    return isinstance(n, ast.FunctionDef) and n.name == "parse_args"


def load_validator(tree):
    keep = [n for n in tree.body if is_validator_node(n)]
    ns = {"re": re, "argparse": argparse, "os": os}
    code = compile(ast.Module(body=keep, type_ignores=[]), "hive_delta.py:validator", "exec")
    exec(code, ns)
    return ns.get("parse_args"), len(keep)


def call_parse(parse_args, argv):
    err = io.StringIO()
    try:
        with contextlib.redirect_stderr(err):
            return "accepted", parse_args(argv)
    except SystemExit:
        lines = err.getvalue().strip().splitlines()
        return "rejected", lines[-1] if lines else ""


def script_options(tree):
    opts = {}
    for n in ast.walk(tree):
        is_add = (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                  and n.func.attr == "add_argument")
        if not is_add:
            continue
        names = [a.value for a in n.args
                 if isinstance(a, ast.Constant) and isinstance(a.value, str)]
        req = any(k.arg == "required" and isinstance(k.value, ast.Constant)
                  and k.value.value is True for k in n.keywords)
        for nm in names:
            opts[nm] = req
    return opts


GRANT_RE = re.compile(
    r"^GRANT\s+(.+?)\s+ON\s+(CATALOG|SCHEMA|VOLUME|TABLE)\s+(\S+)\s+TO\s+`([^`]+)`\s*;$", re.I)


def readme_sql(md):
    blocks = re.findall(r"```sql\n(.*?)```", md, re.S)
    stmts, other = [], []
    for b in blocks:
        for line in b.splitlines():
            line = line.strip()
            if not line or line.startswith("--"):
                continue
            m = GRANT_RE.match(line)
            if m:
                stmts.append((m.group(4), m.group(1).upper(), m.group(2).upper(), m.group(3)))
            else:
                other.append(line)
    return blocks, stmts, other


def ticks(cell):
    return re.findall(r"`([^`]+)`", cell)


def mapping_grants(md):
    lines = md.splitlines()
    start = lines.index("## Proposed grants (not granted)")
    rows, header = [], None
    for line in lines[start + 1:]:
        if not line.startswith("|"):
            if header is not None:
                break
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if header is None:
            header = cells
        elif not set("".join(cells)) <= set("-: "):
            r = dict(zip(header, cells))
            rows.append((ticks(r["Principal"])[0], " ".join(ticks(r["Privilege"])),
                         ticks(r["Securable"])[0]))
    return rows


def target_issues(t):
    t = t or {}
    issues = []
    if set(t) - TARGET_KEYS:
        issues.append(f"extra keys {sorted(set(t) - TARGET_KEYS)}")
    ws = t.get("workspace") or {}
    if set(ws) != {"root_path"}:
        issues.append(f"workspace keys {sorted(ws)}")
    root = str(ws.get("root_path", ""))
    if not PLACEHOLDER.search(root) or not root.startswith("/Workspace/"):
        issues.append("root_path is not a /Workspace placeholder path")
    tv = t.get("variables") or {}
    if set(tv) != VARS:
        issues.append(f"variables {sorted(tv)}")
    nonph = {k: v for k, v in tv.items()
             if not (isinstance(v, str) and PLACEHOLDER.fullmatch(v))}
    if nonph:
        issues.append(f"non-placeholder values {nonph}")
    return issues


def check_targets_and_job(doc, bdir, script_arg):
    variables = doc.get("variables") or {}
    bad_vars = {k: v for k, v in variables.items()
                if not isinstance(v, dict) or set(v) != {"description"}}
    check("B2", "variables are exactly catalog, pilot_schema, volume, pilot_sp_application_id, "
          "runtime, node_type, each with a description and no default",
          set(variables) == VARS and not bad_vars,
          {"variables": sorted(variables), "bad": bad_vars})
    targets = doc.get("targets") or {}
    tissues = {n: i for n, i in ((n, target_issues(t)) for n, t in targets.items()) if i}
    defaults = [n for n, t in targets.items() if (t or {}).get("default") is True]
    check("B3", "targets are dev and prod, each sets every variable to a placeholder and a "
          "placeholder root_path, no host, no mode, dev is default",
          set(targets) == TARGETS and not tissues and defaults == ["dev"],
          {"targets": sorted(targets), "issues": tissues, "default": defaults})
    check("B4", "job runs as the pilot service principal variable",
          doc.get("run_as") == {"service_principal_name": "${var.pilot_sp_application_id}"},
          doc.get("run_as"))
    resources = doc.get("resources") or {}
    jobs = resources.get("jobs") or {}
    check("B5", "resources hold exactly one job and nothing else",
          set(resources) == {"jobs"} and len(jobs) == 1, sorted(jobs))
    job = next(iter(jobs.values()), {}) or {}
    jk = set(job)
    check("B6", "job has only reviewed keys and no schedule, trigger, notifications or "
          "permissions", jk <= JOB_KEYS and not (jk & FORBIDDEN_JOB),
          {"unexpected": sorted(jk - JOB_KEYS), "forbidden": sorted(jk & FORBIDDEN_JOB)})
    tasks = job.get("tasks") or []
    types = [sorted(set(t) & TASK_TYPES) for t in tasks]
    check("B7", "exactly one task, and it is a spark_python_task",
          len(tasks) == 1 and types == [["spark_python_task"]], types)
    task = tasks[0] if tasks else {}
    clusters = {c.get("job_cluster_key"): c.get("new_cluster") or {}
                for c in job.get("job_clusters") or []}
    cl = clusters.get(task.get("job_cluster_key"), {})
    safety = {
        "max_concurrent_runs": job.get("max_concurrent_runs"),
        "max_retries": task.get("max_retries"),
        "existing_cluster_id": task.get("existing_cluster_id"),
        "cluster_found": bool(cl),
        "data_security_mode": cl.get("data_security_mode"),
        "spark_version": cl.get("spark_version"),
        "node_type_id": cl.get("node_type_id"),
    }
    expected = {
        "max_concurrent_runs": 1, "max_retries": 0, "existing_cluster_id": None,
        "cluster_found": True, "data_security_mode": "USER_ISOLATION",
        "spark_version": "${var.runtime}", "node_type_id": "${var.node_type}",
    }
    check("B8", "one run at a time, no retries, job cluster in standard access mode on "
          "${var.runtime} and ${var.node_type}", safety == expected, safety)
    spt = task.get("spark_python_task") or {}
    pf = spt.get("python_file", "")
    script_path = Path(script_arg).resolve() if script_arg else (bdir / pf).resolve()
    sync_paths = [(bdir / p).resolve() for p in ((doc.get("sync") or {}).get("paths") or [])]
    in_sync = any(script_path == p or p in script_path.parents for p in sync_paths)
    check("B9", "python_file is ../hive_delta.py, exists, and lies inside a sync path",
          pf == "../hive_delta.py" and script_path.is_file() and in_sync and "source" not in spt,
          {"python_file": pf, "resolved": str(script_path),
           "sync_paths": [str(p) for p in sync_paths]})
    return targets, job, spt, script_path


def check_script_interface(doc, targets, spt, script_path):
    tree = ast.parse(script_path.read_text())
    opts = script_options(tree)
    params = spt.get("parameters") or []
    pairs = dict(zip(params[0::2], params[1::2])) if len(params) % 2 == 0 else {}
    required = {k for k, v in opts.items() if v}
    optional = {k for k, v in opts.items() if not v and k.startswith("--")}
    check("P1", "job passes exactly the script's required options --input and --table, each "
          "once, and none of the optional local-test flags",
          required == {"--input", "--table"} and set(pairs) == required
          and len(pairs) * 2 == len(params) and optional <= {"--output-dir", "--volumes-root"},
          {"script_options": opts, "parameters": params, "optional_not_passed": sorted(optional)})
    check("P2", "job parameters reference the catalog, schema and volume variables and the "
          "fixed table pilot_src",
          pairs.get("--input") == INPUT_PARAM and pairs.get("--table") == TABLE_PARAM, pairs)

    parse_args, kept = load_validator(tree)
    name_ = doc["bundle"]["name"]
    per_target = {}
    ok_v = kept == 4 and parse_args is not None
    for name, t in targets.items():
        if not ok_v:
            per_target[name] = ("no argument validator (IDENT, INPUT_RE, TABLE_RE, parse_args) "
                                "found in the script")
            continue
        tv = (t or {}).get("variables") or {}
        argv = resolve(params, dict(tv, **SAMPLE), name_, name)
        st, out = call_parse(parse_args, argv)
        raw_st, raw_msg = call_parse(parse_args, resolve(params, tv, name_, name))
        got = vars(out) if st == "accepted" else {}
        per_target[name] = {"sample_argv": argv, "sample": st, "returned": got,
                            "unfilled_placeholders": raw_st, "unfilled_message": raw_msg}
        ok_v &= (st == "accepted" and got.get("table") == SAMPLE_TABLE
                 and got.get("input") == argv[argv.index("--input") + 1]
                 and got.get("output_dir") is None and raw_st == "rejected")
    check("V1", "for each target, the script's own validator accepts the resolved arguments "
          "with sample identifiers, reads exactly the --input path, writes no output files, "
          "and rejects the arguments with placeholders left unfilled",
          ok_v and set(per_target) == TARGETS, per_target)

    cat, sch, vol = SAMPLE["catalog"], SAMPLE["pilot_schema"], SAMPLE["volume"]
    good_in = f"/Volumes/{cat}/{sch}/{vol}/kv1.txt"
    good_tb = f"{cat}.{sch}.pilot_src"
    neg = {
        "namespace mismatch": ["--input", f"/Volumes/{cat}/other/{vol}/kv1.txt",
                               "--table", good_tb],
        "Hive name src": ["--input", good_in, "--table", f"{cat}.{sch}.src"],
        "unsafe identifier": ["--input", good_in, "--table", f"{cat};drop.{sch}.pilot_src"],
        "other file": ["--input", f"/Volumes/{cat}/{sch}/{vol}/other.txt", "--table", good_tb],
        "missing --table": ["--input", good_in],
        "relative --volumes-root": ["--input", good_in, "--table", good_tb,
                                    "--volumes-root", "data"],
    }
    neg_res = {k: list(call_parse(parse_args, v)) for k, v in neg.items()} if parse_args else {}
    check("V2", "the script's validator rejects mismatched or unsafe arguments",
          bool(neg_res) and all(v[0] == "rejected" for v in neg_res.values()), neg_res)

    unresolved = []
    body = {k: v for k, v in doc.items() if k != "targets"}
    for name, t in targets.items():
        tv = (t or {}).get("variables") or {}
        try:
            resolve(body, tv, name_, name)
            resolve(t, tv, name_, name)
        except KeyError as e:
            unresolved.append(f"{name}: {e}")
    check("V3", "every ${...} reference resolves for every target (var.*, bundle.name, "
          "bundle.target only)", not unresolved, unresolved)


def check_readme(readme, targets):
    blocks, grants, other_sql = readme_sql(readme)
    sp_privs = {(p, s) for who, p, _, s in grants if who == SP}
    marked = (bool(blocks) and "Proposed SQL only. Not executed." in readme
              and all("PROPOSED, NOT EXECUTED" in b for b in blocks))
    check("R1", "README marks the SQL as proposed and not executed, and says Databricks parity "
          "unverified", marked and "Databricks parity unverified" in readme)
    check("R2", "README SQL holds only GRANT, CREATE SCHEMA and CREATE VOLUME statements for "
          "the pilot schema", bool(grants) and other_sql == SETUP_SQL,
          {"other_sql": other_sql, "grants": len(grants)})
    check("R3", "service principal grants are exactly USE CATALOG, USE SCHEMA, READ VOLUME and "
          "CREATE TABLE on the job's catalog, schema and volume", sp_privs == SP_NEEDS,
          {"sp_grants": sorted(sp_privs), "needed": sorted(SP_NEEDS)})
    in_pilot = all(s == "<catalog>" or s.startswith("<catalog>.<pilot_schema>")
                   for _, _, _, s in grants)
    check("R4", "no grant uses a never-list privilege, and every securable is in <catalog> or "
          "<catalog>.<pilot_schema>", not ({p for _, p, _, _ in grants} & NEVER) and in_pilot,
          sorted({s for _, _, _, s in grants}))
    var_rows = set(re.findall(r"^\| `([a-z_]+)` \|", readme, re.M))
    ph_in_sql = set(PLACEHOLDER.findall("".join(blocks)))
    documented = {f"<{v}>" for v in var_rows} | {"<pilot_admin_group>", "<pilot_reviewers_group>"}
    check("R5", "README variable table lists every bundle variable, and every placeholder in "
          "the SQL is a documented variable or group",
          var_rows == VARS and ph_in_sql <= documented,
          {"rows": sorted(var_rows), "sql_placeholders": sorted(ph_in_sql)})
    tvals = set()
    for t in targets.values():
        t = t or {}
        tvals |= set((t.get("variables") or {}).values())
        tvals |= set(PLACEHOLDER.findall(str((t.get("workspace") or {}).get("root_path", ""))))
    missing_doc = [v for v in sorted(tvals, key=str) if f"`{v}`" not in readme]
    check("R6", "every target placeholder value is documented in the README",
          not missing_doc, missing_doc)
    return grants


def check_reviewed(doc, job, grants, reviewed_job, reviewed_mapping):
    if reviewed_job:
        reviewed = json.loads(Path(reviewed_job).read_text())
        mine = json.loads(json.dumps(resolve(job, REVIEWED, doc["bundle"]["name"], "reviewed")))
        mine["run_as"] = resolve(doc["run_as"], REVIEWED, doc["bundle"]["name"], "reviewed")
        ignored = ["description", "tasks[0].spark_python_task.python_file",
                   "tasks[0].spark_python_task.source"]
        for d in (mine, reviewed):
            d.pop("description", None)
            for k in ("python_file", "source"):
                d["tasks"][0]["spark_python_task"].pop(k, None)
        diffs = sorted(k for k in set(mine) | set(reviewed) if mine.get(k) != reviewed.get(k))
        check("C1", "resolved bundle job equals the reviewed job JSON, apart from description "
              "and python_file/source", not diffs, {"differing_keys": diffs, "ignored": ignored})
    if reviewed_mapping:
        mg = set(mapping_grants(Path(reviewed_mapping).read_text()))
        rg = {(who, p, s) for who, p, _, s in grants}
        check("C2", "README grant SQL equals the reviewed mapping's proposed grants, row for row",
              mg == rg and len(grants) == len(rg),
              {"only_in_mapping": sorted(mg - rg), "only_in_readme": sorted(rg - mg)})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bundle-dir", default=str(HERE))
    ap.add_argument("--script", default=None)
    ap.add_argument("--reviewed-job", default=None)
    ap.add_argument("--reviewed-mapping", default=None)
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    bdir = Path(a.bundle_dir).resolve()
    yml_text = (bdir / "databricks.yml").read_text()
    readme = (bdir / "README.md").read_text()

    y1 = "databricks.yml parses with the checker's YAML subset reader"
    try:
        doc = YamlSubset(yml_text).parse()
        check("Y1", y1, isinstance(doc, dict))
    except YamlSubsetError as e:
        check("Y1", y1, False, str(e))
        return finish(a.out)
    y2 = "PyYAML safe_load gives the same structure"
    try:
        import yaml
        check("Y2", y2, yaml.safe_load(yml_text) == doc, {"pyyaml": yaml.__version__})
    except ImportError:
        check("Y2", y2, True, "PyYAML not installed, cross-check skipped")

    top = set(doc)
    check("B1", "top-level keys are bundle, variables, run_as, sync, resources, targets",
          top == TOP_KEYS and isinstance(doc.get("bundle"), dict)
          and bool(doc["bundle"].get("name")), sorted(top))
    targets, job, spt, script_path = check_targets_and_job(doc, bdir, a.script)
    check_script_interface(doc, targets, spt, script_path)
    grants = check_readme(readme, targets)
    check_reviewed(doc, job, grants, a.reviewed_job, a.reviewed_mapping)
    return finish(a.out)


def finish(out):
    ok = all(r["pass"] for r in results)
    passed = sum(r["pass"] for r in results)
    for r in results:
        print(f"{'PASS' if r['pass'] else 'FAIL'} {r['id']} {r['check']}")
        if not r["pass"]:
            print(f"     details: {json.dumps(r['details'], default=str)}")
    print(f"{passed}/{len(results)} passed. Databricks parity unverified.")
    if out:
        report = {"all_pass": ok, "passed": passed, "total": len(results),
                  "databricks_parity": "unverified", "results": results}
        Path(out).write_text(json.dumps(report, indent=2, default=str) + "\n")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
