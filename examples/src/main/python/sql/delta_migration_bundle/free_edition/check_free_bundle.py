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

"""Offline checker for the Free Edition bundle (free_edition/databricks.yml).

The Free Edition bundle must run the same job as the reviewed bundle (../databricks.yml)
and may differ only where Free Edition requires it: serverless compute instead of a job
cluster, a concrete Free Edition catalog, schema and volume, and the permissions that
running as a service principal needs. It must cost nothing to keep: no schedule, trigger
or continuous run, and no packages to download. Standard library only (PyYAML optional).
"""

import argparse
import copy
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import check_bundle as cb  # noqa: E402

TOP_KEYS = {"bundle", "variables", "run_as", "permissions", "sync", "resources", "targets"}
VARS = cb.VARS - {"runtime", "node_type"}
FORBIDDEN = {"schedule", "trigger", "continuous", "email_notifications", "webhook_notifications",
             "notification_settings", "permissions", "git_source", "run_as", "queue",
             "job_clusters", "health"}
SP_VAR = "${var.pilot_sp_application_id}"
PERMISSIONS = [
    {"level": "CAN_MANAGE", "group_name": "admins"},
    {"level": "CAN_VIEW", "service_principal_name": SP_VAR},
]
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
SP_PLACEHOLDER = "<free_pilot_sp_application_id>"
LABEL = "Databricks Free Edition, not the bank's Azure workspace"

results = []


def check(cid, desc, ok, details=None):
    results.append({"id": cid, "check": desc, "pass": bool(ok), "details": details})


def parse(path, cid):
    text = path.read_text()
    try:
        doc = cb.YamlSubset(text).parse()
    except cb.YamlSubsetError as e:
        check(cid, f"{path.name} parses with the checker's YAML subset reader", False, str(e))
        return None
    try:
        import yaml
        same = yaml.safe_load(text) == doc
        detail = {"pyyaml": yaml.__version__}
    except ImportError:
        same, detail = True, "PyYAML not installed, cross-check skipped"
    check(cid, f"{path.parent.name}/{path.name} parses with the subset reader, and PyYAML "
          "agrees", isinstance(doc, dict) and same, detail)
    return doc


def only_job(doc):
    jobs = ((doc or {}).get("resources") or {}).get("jobs") or {}
    return (next(iter(jobs.items())) if len(jobs) == 1 else (None, {})), jobs


def comparable(job, script_dir):
    """The job with the fields Free Edition may change taken out, and python_file resolved."""
    j = copy.deepcopy(job)
    for k in ("description", "job_clusters", "environments"):
        j.pop(k, None)
    (j.get("tags") or {}).pop("status", None)
    for t in j.get("tasks") or []:
        t.pop("job_cluster_key", None)
        t.pop("environment_key", None)
        spt = t.get("spark_python_task") or {}
        if "python_file" in spt:
            spt["python_file"] = str((script_dir / spt["python_file"]).resolve())
    return j


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bundle-dir", default=str(HERE))
    ap.add_argument("--reviewed-dir", default=str(HERE.parent))
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    fdir, rdir = Path(a.bundle_dir).resolve(), Path(a.reviewed_dir).resolve()
    free = parse(fdir / "databricks.yml", "FB1")
    reviewed = parse(rdir / "databricks.yml", "FB1r")
    if free is None or reviewed is None:
        return finish(a.out)

    variables = free.get("variables") or {}
    bad_vars = {k: v for k, v in variables.items()
                if not isinstance(v, dict) or set(v) != {"description"}}
    check("FB2", "top-level keys are bundle, variables, run_as, permissions, sync, resources, "
          "targets, and the variables are the reviewed ones without runtime and node_type, "
          "each with a description and no default",
          set(free) == TOP_KEYS and set(variables) == VARS and not bad_vars,
          {"top": sorted(free), "variables": sorted(variables), "bad": bad_vars})
    check("FB3", "runs as the same service principal variable as the reviewed bundle",
          free.get("run_as") == reviewed.get("run_as") == {"service_principal_name": SP_VAR},
          free.get("run_as"))
    check("FB4", "permissions are exactly CAN_MANAGE for admins and CAN_VIEW for the service "
          "principal", free.get("permissions") == PERMISSIONS, free.get("permissions"))

    (fname, fjob), fjobs = only_job(free)
    (rname, rjob), _ = only_job(reviewed)
    fjob, rjob = fjob or {}, rjob or {}
    resources = free.get("resources") or {}
    forbidden = sorted(set(fjob) & FORBIDDEN)
    check("FB5", "exactly one job, same key as the reviewed one, with no schedule, trigger, "
          "continuous run, notifications, job-level permissions, queue or job cluster",
          set(resources) == {"jobs"} and len(fjobs) == 1 and fname == rname and not forbidden,
          {"jobs": sorted(fjobs), "forbidden": forbidden})

    tasks = fjob.get("tasks") or []
    task = tasks[0] if len(tasks) == 1 else {}
    envs = fjob.get("environments") or []
    env = envs[0] if len(envs) == 1 else {}
    spec = env.get("spec") or {}
    compute = {k: task.get(k) for k in ("job_cluster_key", "existing_cluster_id", "new_cluster")}
    serverless_ok = (len(tasks) == 1 and len(envs) == 1
                     and task.get("environment_key") == env.get("environment_key")
                     and set(spec) == {"environment_version"}
                     and re.fullmatch(r"[0-9]+", str(spec.get("environment_version")))
                     and not any(compute.values()))
    check("FB6", "one task on one serverless environment that sets only environment_version: "
          "no cluster, no dependencies, no base environment", serverless_ok,
          {"environments": envs, "task_compute": compute})

    mine, theirs = comparable(fjob, fdir), comparable(rjob, rdir)
    diffs = sorted(k for k in set(mine) | set(theirs) if mine.get(k) != theirs.get(k))
    check("FB7", "apart from description, tags.status and compute, the job equals the reviewed "
          "job field for field, and python_file is the same hive_delta.py", not diffs,
          {"differing_keys": diffs})

    spt = task.get("spark_python_task") or {}
    script = (fdir / spt.get("python_file", "")).resolve()
    syncs = [(fdir / p).resolve() for p in ((free.get("sync") or {}).get("paths") or [])]
    check("FB8", "python_file exists and lies inside a sync path",
          script.is_file() and any(p == script or p in script.parents for p in syncs),
          {"python_file": str(script), "sync": [str(p) for p in syncs]})

    targets = free.get("targets") or {}
    t = targets.get("free") or {}
    tv = t.get("variables") or {}
    idents = {k: tv.get(k) for k in ("catalog", "pilot_schema", "volume")}
    check("FB9", "one target, free, the default, setting only variables: simple identifiers "
          "for catalog, schema and volume, and a placeholder for the service principal, "
          "which is passed at deploy time. No host, root_path, mode or overrides",
          set(targets) == {"free"} and set(t) == {"default", "variables"}
          and t.get("default") is True and set(tv) == VARS
          and all(isinstance(v, str) and IDENT.fullmatch(v) for v in idents.values())
          and tv.get("pilot_sp_application_id") == SP_PLACEHOLDER,
          {"targets": sorted(targets), "keys": sorted(t), "variables": tv})

    verdict, got = "not run", {}
    if script.is_file():
        parse_args, kept = cb.load_validator(cb.ast.parse(script.read_text()))
        argv = cb.resolve(spt.get("parameters") or [], tv, free["bundle"]["name"], "free")
        if parse_args and kept == 4:
            verdict, out = cb.call_parse(parse_args, argv)
            got = vars(out) if verdict == "accepted" else {"message": out}
    want_table = "{catalog}.{pilot_schema}.pilot_src".format(**idents)
    want_input = "/Volumes/{catalog}/{pilot_schema}/{volume}/kv1.txt".format(**idents)
    check("FB10", "the script's own validator accepts the resolved free arguments, reads "
          "exactly the volume's kv1.txt and writes no output files",
          verdict == "accepted" and got.get("table") == want_table
          and got.get("input") == want_input and got.get("output_dir") is None,
          {"result": verdict, "returned": got})

    readme = (fdir / "README.md").read_text() if (fdir / "README.md").is_file() else ""
    check("FB11", "README says it is Databricks Free Edition, not the bank's Azure workspace, "
          "and shows the service principal passed with --var",
          LABEL in readme and "--var=\"pilot_sp_application_id=" in readme)
    return finish(a.out)


def finish(out):
    ok = all(r["pass"] for r in results)
    passed = sum(r["pass"] for r in results)
    for r in results:
        print(f"{'PASS' if r['pass'] else 'FAIL'} {r['id']} {r['check']}")
        if not r["pass"]:
            print(f"     details: {json.dumps(r['details'], default=str)}")
    print(f"{passed}/{len(results)} passed. {LABEL}.")
    if out:
        Path(out).write_text(json.dumps({"all_pass": ok, "passed": passed,
                                         "total": len(results), "results": results},
                                        indent=2, default=str) + "\n")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
