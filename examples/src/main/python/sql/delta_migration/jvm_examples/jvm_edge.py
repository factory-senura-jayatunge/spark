#!/usr/bin/env python3
"""Edge-case fixtures for the Scala and Java Delta versions, run as black boxes.

The fixtures and the expected Hive rows come from ../reconcile/edge_fixture.py, the set the
engine reconciliation uses for hive_delta.py. The expected rows are what Hive 2.3's text SerDe
reads from the same bytes, and that reconciliation checks them against hive.py measured on
Spark 4.3.0. The rule is the same as for the Python job: for each input file the Delta version
either stores exactly what Hive reads (keys and value bytes), or refuses the whole file with an
error and creates or changes no table.

Each scenario gets its own Derby metastore and warehouse, and the schema is created first with
jvm_capture.py --setup. After the runs, jvm_capture.py --delta reads every table in the schema
from its Delta path.

Scenarios per Delta version (Python counterpart in brackets):
  edge    the full edge fixture twice: refused, no table [E4]. Then kv1.txt once (accepted),
          then the edge fixture again: refused, every table unchanged [none, the rule itself].
  single  each line the job must refuse, alone after E01, in turn: refused, no table [E5].
  noeol   E23 (last line without LF) after E01: stored as Hive reads it [E6].
  valid   the accepted subset twice: stored as Hive reads it, one load after each run [VD].
  empty   an empty file: refused with no table, or a table holding no rows [hive_delta.py
          refuses it with a clear message after the empty-file fix].
The Scala version's extra tables have no Python counterpart. Their contents on accepted input
are reported as INFO, and on refused input they must not exist, like every other table.

With --python-delta-src, a hive_delta.py is run on the empty file too. It must refuse with an
error and create no table. --python-base-src runs another hive_delta.py on the same file for
comparison (INFO).
"""
import argparse
import getpass
import hashlib
import json
import os
import sys

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "reconcile"))
import edge_fixture as E  # noqa: E402
import jvm_examples as J  # noqa: E402
import jvm_model as M  # noqa: E402

PREFIX = {"scala_delta": "SE", "java_delta": "JE"}


def hex_rows(expected):
    """[key, value] pairs (value text, bytes or None) as [key, HEX] pairs."""
    return [[k, E.as_hex(v)] for k, v in expected]


def scenario_inputs():
    single = {cid: E.single_case_bytes(cid) for cid in E.rejected_ids()}
    return {
        "edge": E.fixture_bytes(),
        "valid": E.valid_fixture_bytes(),
        "noeol": E.single_case_bytes(E.NO_FINAL_LF),
        "empty": b"",
        "single": single,
    }


def expected_hive():
    """What Hive reads from each accepted input, as [key, value HEX]."""
    return {
        "valid": E.valid_hive_rows_hex(),
        "noeol": E.single_case_hive_rows_hex(E.NO_FINAL_LF),
        "empty": [],
    }


class Scenario:
    """One Derby metastore and warehouse with the schema created, and runs against it."""

    def __init__(self, r, variant, label, tmp_mode, capture, records_max):
        self.r, self.variant, self.label = r, variant, label
        self.d = os.path.join(r.w, variant, label)
        self.tmp = os.path.join(r.w, variant, "tmp")
        os.makedirs(self.d)
        os.makedirs(self.tmp, exist_ok=True)
        self.mode, self.capture, self.records_max = tmp_mode, capture, records_max
        self.env = {"HADOOP_USER_NAME": getpass.getuser()}
        self.common = ["--warehouse", os.path.join(self.d, "warehouse")]
        self.common += ["--metastore-db", os.path.join(self.d, "metastore_db")]
        self.common += ["--schema", J.DELTA_SCHEMA]
        out = os.path.join(self.d, "setup.json")
        rec, _ = self.run("setup", [sys.executable, "-B", capture, "--setup", "--out", out])
        self.setup_exit_code = rec["exit_code"]

    def run(self, step, argv):
        name = "%s-%s-%s" % (self.variant, self.label, step)
        return self.r.run(name, J.wrap(self.mode, self.tmp, argv), self.d, env_extra=self.env)

    def submit(self, step, app, data):
        """Write data as the volume file for this step and run the job on it."""
        root = os.path.join(self.d, step, "Volumes")
        vol = os.path.join(root, "spark_catalog", J.DELTA_SCHEMA, "pilot_vol")
        os.makedirs(vol)
        with open(os.path.join(vol, "kv1.txt"), "wb") as f:
            f.write(data)
        outdir = os.path.join(self.d, step, "out")
        argv = [self.r.a.spark_submit, *J.delta_submit_conf(self.d), *app]
        argv += ["--input", J.VOLUME_INPUT, "--table", J.DELTA_TABLE]
        argv += ["--volumes-root", root, "--output-dir", outdir]
        rec, stdout = self.run(step, argv)
        errors = rec["errors"]
        if app[0].endswith(".py"):
            errors = errors + stdout_errors(stdout)
        outs = sorted(os.listdir(outdir)) if os.path.isdir(outdir) else []
        job = None
        if len(outs) == 1 and outs[0].endswith(".json"):
            job = J.load(os.path.join(outdir, outs[0]))
        return {
            "exit_code": rec["exit_code"],
            "errors": errors,
            "seconds": rec["seconds"],
            "input_bytes": len(data),
            "output_files": outs,
            "job_output": job,
        }

    def snap(self, step):
        cpath = os.path.join(self.d, "capture_%s.json" % step)
        argv = [sys.executable, "-B", self.capture, "--delta", "--out", cpath]
        argv += ["--records-max", str(self.records_max)] + self.common
        rec, _ = self.run("capture-" + step, argv)
        return J.load(cpath) if rec["exit_code"] == 0 else None


def stdout_errors(stdout):
    """Error lines of a Python job. spark-submit's PythonRunner copies the Python process's
    stderr to the JVM's stdout, so the traceback of a Python job is only found there."""
    return [ln for ln in (stdout or "").splitlines() if J.ERROR_LINE.match(ln)][:5]


def tables(cap):
    return None if cap is None else cap.get("tables")


def refused(run, cap):
    """The run failed with an error line and the schema holds no table."""
    return run["exit_code"] != 0 and bool(run["errors"]) and tables(cap) == {}


def src_hex(cap):
    t = (tables(cap) or {}).get("pilot_src") or {}
    return [[k, h] for k, _, h in t.get("rows", [])]


def stored_as_hive(run, cap, want, spec):
    """Accepted: exit 0, pilot_src holds exactly want (key, value bytes), history holds no
    pile-up, and the job's own output agrees with the capture."""
    t = (tables(cap) or {}).get("pilot_src")
    if run["exit_code"] != 0 or not t:
        return False, {"exit_code": run["exit_code"], "errors": run["errors"], "table": bool(t)}
    a, b = M.multiset_diff(src_hex(cap), want)
    hok, hist = J.history_ok(t, len(want))
    jok, jd = J.job_output_ok(run["job_output"], cap, spec)
    ok = not a and not b and t["count"] == len(want) and hok and jok
    ok = ok and sorted(tables(cap)) == spec["tables"]
    return ok, {
        "exit_code": run["exit_code"],
        "rows": [t["count"], len(want)],
        "only_delta": a,
        "only_hive": b,
        "history": hist,
        "job_output": jd,
        "tables": sorted(tables(cap)),
    }


def unchanged(before, after):
    out = {}
    for name in sorted(set(before) | set(after)):
        x, y = before.get(name), after.get(name)
        same = bool(x) and bool(y)
        if same:
            a, b = M.multiset_diff(x["rows"], y["rows"])
            same = not a and not b
            same = same and x["history"] == y["history"] and x["files"] == y["files"]
        out[name] = same
    return all(out.values()) and bool(out), out


def extras_info(cap):
    """What the Scala version's extra tables hold, next to pilot_src (no Python counterpart)."""
    t = tables(cap) or {}
    src = sorted(map(tuple, src_hex(cap)), key=repr)
    rec = t.get("pilot_records") or {}
    part = t.get("pilot_part") or {}
    big = t.get("pilot_bigints") or {}
    return {
        "pilot_records_equals_pilot_src": sorted(
            ((k, h) for k, _, h in rec.get("rows", [])), key=repr
        )
        == src,
        "pilot_part_equals_pilot_src": sorted(
            ((k, h) for _, h, k in part.get("rows", [])), key=repr
        )
        == src,
        "pilot_part_partitions": len(part.get("partitions") or []),
        "pilot_bigints_ids": sorted(r[0] for r in big.get("rows", [])),
    }


def run_variant(r, variant, spec, jar, kv1_bytes, tmp_mode, capture):
    app = ["--class", spec["class"], jar]
    rm = spec["records_max"]
    ins = scenario_inputs()
    out = {}

    s = Scenario(r, variant, "edge", tmp_mode, capture, rm)
    e = {"setup_exit_code": s.setup_exit_code}
    for n in (1, 2):
        e["run%d" % n] = s.submit("run%d" % n, app, ins["edge"])
        e["cap%d" % n] = s.snap("run%d" % n)
    e["kv1"] = s.submit("kv1", app, kv1_bytes)
    e["cap_kv1"] = s.snap("kv1")
    e["run3"] = s.submit("run3", app, ins["edge"])
    e["cap3"] = s.snap("run3")
    out["edge"] = e

    s = Scenario(r, variant, "single", tmp_mode, capture, rm)
    g = {"setup_exit_code": s.setup_exit_code, "cases": {}}
    for cid, data in ins["single"].items():
        g["cases"][cid] = s.submit(cid, app, data)
    g["cap"] = s.snap("end")
    out["single"] = g

    for label, runs in (("noeol", 1), ("valid", 2), ("empty", 1)):
        s = Scenario(r, variant, label, tmp_mode, capture, rm)
        o = {"setup_exit_code": s.setup_exit_code}
        for n in range(1, runs + 1):
            o["run%d" % n] = s.submit("run%d" % n, app, ins[label])
            o["cap%d" % n] = s.snap("run%d" % n)
        out[label] = o
    return out


def variant_checks(res, variant, spec, o, kv1_rows):
    p, v = PREFIX[variant], variant
    want = expected_hive()

    e = o["edge"]
    ok = e["setup_exit_code"] == 0 and all(refused(e["run%d" % n], e["cap%d" % n]) for n in (1, 2))
    J.check(
        res,
        p + "1",
        v,
        "[Python E4] the full edge fixture (%d lines) is refused on both runs with an error, "
        "and no table is created" % len(E.CASES),
        ok,
        exit_codes=[e["run%d" % n]["exit_code"] for n in (1, 2)],
        errors=[e["run%d" % n]["errors"] for n in (1, 2)],
        tables_after=[sorted(tables(e["cap%d" % n]) or {}) for n in (1, 2)],
    )
    m1 = M.expected_src(kv1_rows, 1, spec["records_max"])
    kok, kd = J.src_matches((tables(e["cap_kv1"]) or {}).get("pilot_src"), m1)
    kok = kok and e["kv1"]["exit_code"] == 0
    after = tables(e["cap3"]) or {}
    uok, ud = unchanged(tables(e["cap_kv1"]) or {}, after)
    J.check(
        res,
        p + "2",
        v,
        "[no Python counterpart, the rule itself] after kv1.txt is loaded, the edge fixture is "
        "refused again with an error and every table is unchanged (rows, history, files)",
        kok and e["run3"]["exit_code"] != 0 and bool(e["run3"]["errors"]) and uok,
        kv1_exit_code=e["kv1"]["exit_code"],
        kv1_rows=kd.get("rows"),
        run3_exit_code=e["run3"]["exit_code"],
        run3_errors=e["run3"]["errors"],
        unchanged=ud,
    )

    g = o["single"]
    cases = {
        cid: {"exit_code": c["exit_code"], "errors": c["errors"], "input_bytes": c["input_bytes"]}
        for cid, c in g["cases"].items()
    }
    ok = (
        g["setup_exit_code"] == 0
        and len(cases) == len(E.rejected_ids())
        and all(c["exit_code"] != 0 and c["errors"] for c in cases.values())
        and tables(g["cap"]) == {}
    )
    J.check(
        res,
        p + "3",
        v,
        "[Python E5] each of the %d lines the job must refuse, alone after E01, is refused "
        "with an error, and no table is created" % len(E.rejected_ids()),
        ok,
        refused=sum(1 for c in cases.values() if c["exit_code"] != 0 and c["errors"]),
        cases=cases,
        tables_after=sorted(tables(g["cap"]) or {}),
    )

    n = o["noeol"]
    ok, d = stored_as_hive(n["run1"], n["cap1"], want["noeol"], spec)
    J.check(
        res,
        p + "4",
        v,
        "[Python E6] E23 after E01 (last line without LF) is accepted and stored as Hive reads "
        "it (%d rows, value bytes)" % len(want["noeol"]),
        n["setup_exit_code"] == 0 and ok,
        **d,
    )

    a = o["valid"]
    oks, ds = [], {}
    for k in (1, 2):
        ok, ds["run%d" % k] = stored_as_hive(a["run%d" % k], a["cap%d" % k], want["valid"], spec)
        oks.append(ok)
    J.check(
        res,
        p + "5",
        v,
        "[Python VD] the accepted subset (%d lines) is stored as Hive reads it after each of "
        "two runs (value bytes), one load at every version" % len(want["valid"]),
        a["setup_exit_code"] == 0 and all(oks),
        **ds,
    )

    m = o["empty"]
    ref = refused(m["run1"], m["cap1"])
    stored, sd = stored_as_hive(m["run1"], m["cap1"], [], spec)
    J.check(
        res,
        p + "6",
        v,
        "[Python: hive_delta.py with the empty-file fix refuses] an empty file is refused with "
        "an error and no table, or stored as Hive reads it (no rows)",
        m["setup_exit_code"] == 0 and (ref or stored),
        outcome="refused" if ref else ("stored no rows" if stored else "neither"),
        exit_code=m["run1"]["exit_code"],
        errors=m["run1"]["errors"],
        tables_after=sorted(tables(m["cap1"]) or {}),
        stored=sd,
    )

    J.info(
        res,
        p + "c",
        v,
        "where each edge line was run and what happened to it",
        **coverage(res, p),
    )

    if variant == "scala_delta":
        J.info(
            res,
            p + "i",
            v,
            "[no Python counterpart] the extra tables on accepted input, next to pilot_src",
            kv1=extras_info(e["cap_kv1"]),
            noeol=extras_info(n["cap1"]),
            valid_run2=extras_info(a["cap2"]),
        )


def coverage(res, p):
    """Each edge line id with the scenarios it ran in and the outcome there."""
    by = {c["id"]: c for c in res}
    cases = by[p + "3"]["details"].get("cases", {})
    out = {}
    for cid in [c[0] for c in E.CASES + E.SINGLE_ONLY]:
        where = []
        if cid in E.rejected_ids():
            c = cases.get(cid, {})
            ok = c.get("exit_code") not in (0, None) and bool(c.get("errors"))
            where.append("alone after E01: " + ("refused" if ok else "NOT refused"))
        if cid in E.SPARK_VALID:
            ok = by[p + "5"]["result"] == "PASS"
            where.append("accepted subset: " + ("stored as Hive reads it" if ok else "FAIL"))
        if cid == E.NO_FINAL_LF:
            ok = by[p + "4"]["result"] == "PASS"
            where.append("after E01: " + ("stored as Hive reads it" if ok else "FAIL"))
        if any(c[0] == cid for c in E.CASES):
            ok = by[p + "1"]["result"] == "PASS"
            where.append("in the full fixture: " + ("refused" if ok else "FAIL"))
        out[cid] = where
    return out


def python_empty(r, label, src, tmp_mode, capture):
    s = Scenario(r, label, "empty", tmp_mode, capture, 100)
    run = s.submit("run1", [os.path.abspath(src)], b"")
    cap = s.snap("run1")
    return {"setup_exit_code": s.setup_exit_code, "run1": run, "cap1": cap, "source": src}


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--kv1", required=True)
    ap.add_argument("--scala-delta-src")
    ap.add_argument("--java-delta-src")
    ap.add_argument("--python-delta-src", help="hive_delta.py expected to refuse an empty file")
    ap.add_argument("--python-base-src", help="another hive_delta.py, empty file only (INFO)")
    ap.add_argument("--spark-submit", default="spark-submit")
    ap.add_argument("--lock", default=os.environ.get("PILOT_SPARK_LOCK"))
    ap.add_argument("--private-tmp", choices=["auto", "on", "off"], default="auto")
    ap.add_argument("--timeout", type=int, default=900)
    a = ap.parse_args()
    if "PILOT_DELTA_JARS" not in os.environ:
        raise SystemExit("PILOT_DELTA_JARS is not set")
    w = os.path.abspath(a.workdir)
    if os.path.exists(w):
        raise SystemExit("workdir exists: %s" % w)
    os.makedirs(w)
    a.lock = os.path.abspath(a.lock) if a.lock else None
    r = J.Runner(a, w)
    res = []
    started = J.now()
    kv1 = os.path.abspath(a.kv1)
    J.check(res, "C0a", "-", "pinned kv1.txt sha256", J.sha256(kv1) == J.KV1_SHA256)
    mode = a.private_tmp
    if mode in ("auto", "on"):
        ok, err = J.private_tmp_works(r)
        if mode == "on" and not ok:
            raise SystemExit("--private-tmp on, but unshare -rm failed: %s" % err)
        mode = "on" if ok else "off"
    J.log("private /tmp: %s" % mode)
    with open(kv1, "rb") as f:
        kv1_bytes = f.read()
    kv1_rows = M.parse_kv1(kv1_bytes)
    capture = os.path.join(HERE, "jvm_capture.py")
    jars = os.environ["PILOT_DELTA_JARS"].split(",")
    builds, outs = {}, {}
    for variant, src in (("scala_delta", a.scala_delta_src), ("java_delta", a.java_delta_src)):
        if not src:
            continue
        spec = J.DELTA_VARIANTS[variant]
        builds[variant] = b = J.build(r, variant, os.path.abspath(src), jars)
        J.check(
            res,
            "B" + spec["prefix"],
            variant,
            "%s source compiles against the PySpark and Delta jars" % variant,
            b["jar"] is not None,
            compile_exit_code=b["compile_exit_code"],
            source_sha256=b["source_sha256"],
        )
        if b["jar"]:
            outs[variant] = run_variant(r, variant, spec, b["jar"], kv1_bytes, mode, capture)
            variant_checks(res, variant, spec, outs[variant], kv1_rows)
    py = {}
    for label, src in (("python_delta", a.python_delta_src), ("python_base", a.python_base_src)):
        if src:
            py[label] = o = python_empty(r, label, src, mode, capture)
            d = {
                "source_sha256": J.sha256(src),
                "exit_code": o["run1"]["exit_code"],
                "errors": o["run1"]["errors"],
                "tables_after": sorted(tables(o["cap1"]) or {}),
            }
            if label == "python_delta":
                J.check(
                    res,
                    "PE1",
                    label,
                    "hive_delta.py refuses an empty file with an error and creates no table",
                    o["setup_exit_code"] == 0 and refused(o["run1"], o["cap1"]),
                    **d,
                )
            else:
                J.info(res, "PEi", label, "the other hive_delta.py on an empty file", **d)
    J.check(res, "C0b", "-", "pinned kv1.txt sha256 after", J.sha256(kv1) == J.KV1_SHA256)

    failed = [c["id"] for c in res if c["result"] == "FAIL"]
    report = {
        "started_utc": started,
        "finished_utc": J.now(),
        "workdir": w,
        "private_tmp": mode,
        "fixtures": {
            k: (
                {"bytes": len(v), "sha256": hashlib.sha256(v).hexdigest()}
                if isinstance(v, bytes)
                else {c: len(x) for c, x in v.items()}
            )
            for k, v in scenario_inputs().items()
        },
        "edge_table": E.table(),
        "builds": builds,
        "checks": res,
        "runs": r.runs,
        "failed": failed,
        "overall": "FAIL" if failed else "PASS",
    }
    with open(os.path.join(w, "results.json"), "w") as f:
        json.dump(report, f, indent=1, default=str)
    with open(os.path.join(w, "jvm_edge.log"), "w") as f:
        f.write("\n".join(J.LOG) + "\n")
    J.log("overall=%s failed=%s" % (report["overall"], failed))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
