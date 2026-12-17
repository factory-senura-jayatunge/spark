#!/usr/bin/env python3
"""Engine reconciliation: measured Hive vs measured Delta vs the Python models.

Fixtures: the pinned kv1.txt, the 29-line edge fixture, and its 11-line subset
that passes the Delta job's documented input rules. For each fixture:
  1. Runs the ORIGINAL hive.py twice in one working directory (local Derby
     metastore and spark-warehouse), capturing table src with read-only SQL after
     each run. This measures the append on rerun.
  2. Runs the Delta job (hive_delta.py, a black box) twice against one Delta table
     registered in its own local Derby metastore, and after each run captures the
     table, DESCRIBE HISTORY and every version.
  3. Runs the Python Hive model after one and two loads.
Then compares complete outputs (counts, every key frequency, filter rows, printed
lines, join rows, duplicates included). A per-line probe of Spark's text reader and
INT casts on the edge fixture explains the engine differences.

Every Spark JVM is its own subprocess, optionally under `flock --lock`. Stops
before any Spark run unless hive.py and kv1.txt match their pinned sha256. Never
deletes anything and refuses an existing --workdir. Needs PILOT_DELTA_JARS
(comma-separated Delta jars) in the environment.

  python -B engine_reconcile.py --workdir DIR \
      --hive-py examples/src/main/python/sql/hive.py \
      --kv1 examples/src/main/resources/kv1.txt \
      --hive-delta examples/src/main/python/sql/hive_delta.py [--lock FILE]
"""
import argparse
import datetime
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import subprocess
import sys
import time
from collections import Counter

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import edge_fixture  # noqa: E402
import hive_model  # noqa: E402

PINNED = {
    "hive.py": "612432b38fae38eee91ec0bf97dfa50ba4d6006d66343b4de61c330c97214e49",
    "kv1.txt": "96e5b36ea409132ce366fc459df1644480c57c8979845ea773f39db172499fc4",
}
OUTPUTS = ("rows", "count", "frequencies", "filtered", "printed", "joined")
BYTE_OUTPUTS = ("rows_hex",)
SCHEMA = "spark_catalog.pilot_schema"
TABLE = SCHEMA + ".pilot_src"
VOLUME_INPUT = "/Volumes/spark_catalog/pilot_schema/pilot_vol/kv1.txt"
DELTA_CONF = [
    "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.sql.catalogImplementation=hive",
]
LOG = []


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def log(msg):
    line = "%s %s" % (now(), msg)
    LOG.append(line)
    print(line, flush=True)


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def load(path):
    with open(path) as f:
        return json.load(f)


def key(x):
    return tuple(x) if isinstance(x, list) else x


def multiset(a, b, limit=25):
    ca, cb = Counter(map(key, a)), Counter(map(key, b))
    only_a, only_b = ca - cb, cb - ca
    fmt = lambda c: [
        [list(k) if isinstance(k, tuple) else k, n]  # noqa: E731
        for k, n in sorted(c.items(), key=repr)[:limit]
    ]
    return {
        "equal": ca == cb,
        "a_len": len(a),
        "b_len": len(b),
        "only_in_a": fmt(only_a),
        "only_in_b": fmt(only_b),
    }


def compare_outputs(a, b):
    # rows_hex (stored value bytes) exists in the model and in table captures, not in the
    # job's own output file, so it is compared whenever both sides carry it.
    keys = OUTPUTS + tuple(k for k in BYTE_OUTPUTS if k in a and k in b)
    out = {
        k: ({"equal": a[k] == b[k], "a": a[k], "b": b[k]} if k == "count" else multiset(a[k], b[k]))
        for k in keys
    }
    out["all_equal"] = all(v["equal"] for v in out.values())
    return out


def non_decreasing(filtered):
    ks = [r[0] for r in filtered]
    return all(x <= y for x, y in zip(ks, ks[1:]))


def data_files(listing):
    return sorted(n for n, _ in (listing or []) if not n.startswith("."))


class Runner:
    def __init__(self, a, workdir):
        self.a, self.w, self.runs = a, workdir, []

    def run(self, name, argv, cwd):
        cmd = (["flock", self.a.lock] if self.a.lock else []) + argv
        log("%s: %s (cwd %s)" % (name, shlex.join(cmd), cwd))
        t0 = time.monotonic()
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        p = subprocess.run(
            cmd, cwd=cwd, capture_output=True, text=True, env=env, timeout=self.a.timeout
        )
        secs = round(time.monotonic() - t0, 1)
        base = os.path.join(self.w, "logs", name)
        for ext, body in ((".stdout.txt", p.stdout), (".stderr.txt", p.stderr)):
            with open(base + ext, "w") as f:
                f.write(body)
        log("%s: exit=%d seconds=%s" % (name, p.returncode, secs))
        rec = {
            "name": name,
            "command": shlex.join(cmd),
            "cwd": cwd,
            "exit_code": p.returncode,
            "seconds": secs,
            "stdout": os.path.relpath(base + ".stdout.txt", self.w),
            "stderr": os.path.relpath(base + ".stderr.txt", self.w),
            "stderr_tail": p.stderr.strip().splitlines()[-6:],
        }
        self.runs.append(rec)
        return rec, p.stdout

    def py(self, *args):
        return [sys.executable, "-B", *args]


def run_hive(r, fx, fixture_path, hive_py, capture):
    hdir = os.path.join(r.w, fx, "hive")
    res_dir = os.path.join(hdir, "examples", "src", "main", "resources")
    os.makedirs(res_dir)
    shutil.copyfile(fixture_path, os.path.join(res_dir, "kv1.txt"))
    out = {}
    for n in (1, 2):
        rec, stdout = r.run("%s-hive-run%d" % (fx, n), r.py(hive_py), hdir)
        printed = [ln for ln in stdout.splitlines() if ln.startswith("Key: ")]
        cap = None
        if rec["exit_code"] == 0:
            cpath = os.path.join(r.w, fx, "hive_capture_run%d.json" % n)
            crec, _ = r.run(
                "%s-hive-capture%d" % (fx, n), r.py(capture, "hive", "--out", cpath), hdir
            )
            cap = load(cpath) if crec["exit_code"] == 0 else None
        out[n] = {"exit_code": rec["exit_code"], "stdout_printed": printed, "capture": cap}
    return out


def run_delta(r, fx, fixture_path, a, capture):
    ddir = os.path.join(r.w, fx, "delta")
    vol = os.path.join(ddir, "Volumes", "spark_catalog", "pilot_schema", "pilot_vol")
    os.makedirs(vol)
    shutil.copyfile(fixture_path, os.path.join(vol, "kv1.txt"))
    wh = os.path.join(ddir, "spark-warehouse")
    srec, _ = r.run(
        "%s-delta-setup" % fx,
        r.py(
            capture,
            "delta-setup",
            "--schema",
            SCHEMA,
            "--warehouse",
            wh,
            "--out",
            os.path.join(ddir, "setup.json"),
        ),
        ddir,
    )
    out = {"setup_exit_code": srec["exit_code"]}
    conf = [x for c in DELTA_CONF + ["spark.sql.warehouse.dir=" + wh] for x in ("--conf", c)]
    for n in (1, 2):
        outdir = os.path.join(ddir, "output_run%d" % n)
        argv = [
            a.spark_submit,
            "--jars",
            os.environ["PILOT_DELTA_JARS"],
            *conf,
            a.hive_delta,
            "--input",
            VOLUME_INPUT,
            "--table",
            TABLE,
            "--volumes-root",
            os.path.join(ddir, "Volumes"),
            "--output-dir",
            outdir,
        ]
        rec, _ = r.run("%s-delta-run%d" % (fx, n), argv, ddir)
        cpath = os.path.join(r.w, fx, "delta_capture_run%d.json" % n)
        crec, _ = r.run(
            "%s-delta-capture%d" % (fx, n),
            r.py(capture, "delta", "--table", TABLE, "--warehouse", wh, "--out", cpath),
            ddir,
        )
        cap = load(cpath) if crec["exit_code"] == 0 else None
        job_file = os.path.join(outdir, "hive_delta_output.json")
        out[n] = {
            "exit_code": rec["exit_code"],
            "capture_exit_code": crec["exit_code"],
            "capture": cap,
            "job_output": load(job_file) if os.path.isfile(job_file) else None,
            "stderr_tail": rec["stderr_tail"],
        }
    return out


ERROR_LINE = re.compile(r"^[A-Za-z_][\w.]*(Error|Exception)\b.*")


def job_errors(r, name):
    """Exception lines (such as 'ValueError: ...') the named run printed."""
    found = []
    for ext in (".stdout.txt", ".stderr.txt"):
        with open(os.path.join(r.w, "logs", name + ext), errors="replace") as f:
            found += [ln.strip() for ln in f if ERROR_LINE.match(ln.strip())]
    return found


def run_delta_singles(r, a, capture, label, ids):
    """Each listed edge line, alone after E01, run in turn against one Delta schema."""
    ddir = os.path.join(r.w, label, "delta")
    os.makedirs(ddir)
    wh = os.path.join(ddir, "spark-warehouse")
    srec, _ = r.run(
        "%s-delta-setup" % label,
        r.py(
            capture,
            "delta-setup",
            "--schema",
            SCHEMA,
            "--warehouse",
            wh,
            "--out",
            os.path.join(ddir, "setup.json"),
        ),
        ddir,
    )
    conf = [x for c in DELTA_CONF + ["spark.sql.warehouse.dir=" + wh] for x in ("--conf", c)]
    cases = {}
    for cid in ids:
        root = os.path.join(ddir, cid, "Volumes")
        vol = os.path.join(root, "spark_catalog", "pilot_schema", "pilot_vol")
        os.makedirs(vol)
        data = edge_fixture.single_case_bytes(cid)
        with open(os.path.join(vol, "kv1.txt"), "wb") as f:
            f.write(data)
        name = "%s-%s-delta-run" % (label, cid)
        argv = [
            a.spark_submit,
            "--jars",
            os.environ["PILOT_DELTA_JARS"],
            *conf,
            a.hive_delta,
            "--input",
            VOLUME_INPUT,
            "--table",
            TABLE,
            "--volumes-root",
            root,
            "--output-dir",
            os.path.join(ddir, cid, "output"),
        ]
        rec, _ = r.run(name, argv, ddir)
        cases[cid] = {
            "input_bytes": repr(data),
            "exit_code": rec["exit_code"],
            "errors": job_errors(r, name),
        }
    cpath = os.path.join(r.w, label, "delta_capture.json")
    crec, _ = r.run(
        "%s-delta-capture" % label,
        r.py(capture, "delta", "--table", TABLE, "--warehouse", wh, "--out", cpath),
        ddir,
    )
    cap = load(cpath) if crec["exit_code"] == 0 else None
    return {
        "setup_exit_code": srec["exit_code"],
        "cases": cases,
        "table_exists_after": None if cap is None else cap.get("exists"),
        "capture": cap,
    }


def check(results, cid, fixture, desc, ok, **details):
    results.append(
        {
            "id": cid,
            "fixture": fixture,
            "check": desc,
            "result": "PASS" if ok else "FAIL",
            "details": details,
        }
    )
    log("%s [%s] %s: %s" % (cid, fixture, desc, "PASS" if ok else "FAIL"))


def info(results, cid, fixture, desc, **details):
    results.append(
        {"id": cid, "fixture": fixture, "check": desc, "result": "INFO", "details": details}
    )


def history_check(hist, runs_done, expected_rows):
    """v0 CREATE TABLE with 0 rows, then one WRITE Overwrite per run with expected_rows."""
    ops = [
        (x["version"], x["operation"], x["operationParameters"].get("mode"), x["rows_at_version"])
        for x in hist
    ]
    want = [(0, "CREATE TABLE", None, 0)] + [
        (v, "WRITE", "Overwrite", expected_rows) for v in range(1, runs_done + 1)
    ]
    return ops == want, ops, want


def job_output_check(d, cap):
    job = d["job_output"]
    if not job or not cap:
        return False, {"job_output_present": bool(job), "capture_present": bool(cap)}
    cmp = compare_outputs(cap, job)
    job_hist = job.get("history", [])
    # The job writes DESCRIBE HISTORY order (newest first) and the capture lists versions
    # oldest first, so both are compared ordered by version.
    jh = sorted(
        (
            x["version"],
            x["operation"],
            (x.get("operationParameters") or {}).get("mode"),
            (x.get("operationMetrics") or {}).get("numOutputRows"),
        )
        for x in job_hist
    )
    ch = sorted(
        (
            x["version"],
            x["operation"],
            x["operationParameters"].get("mode"),
            str(x["rows_at_version"]) if x["operation"] == "WRITE" else None,
        )
        for x in cap["meta"]["history"]
    )
    return cmp["all_equal"] and jh == ch, {
        "compare_capture_vs_job_file": cmp,
        "job_history_by_version": jh,
        "capture_history_by_version": ch,
        "job_history_file_order": [x["version"] for x in job_hist],
    }


def delta_checks(results, fx, d, model, hive1, expected_rows, tag):
    ok = d["setup_exit_code"] == 0 and all(
        d[n]["exit_code"] == 0 and d[n]["capture"] and d[n]["capture"].get("exists") for n in (1, 2)
    )
    check(
        results,
        tag + "0",
        fx,
        "Delta job ran twice on one table and both captures succeeded",
        ok,
        setup_exit=d["setup_exit_code"],
        exit_codes=[d[n]["exit_code"] for n in (1, 2)],
        stderr_tail={n: d[n]["stderr_tail"] for n in (1, 2)},
    )
    if not ok:
        return
    for n in (1, 2):
        c = d[n]["capture"]
        cmp = compare_outputs(model, c)
        check(
            results,
            "%s%d" % (tag, n),
            fx,
            "Delta table after run %d equals the expected one-load result (%d rows)"
            % (n, expected_rows),
            cmp["all_equal"]
            and c["count"] == expected_rows
            and non_decreasing(c["filtered"])
            and c["meta"]["catalog_schema"] == "struct<key:int,value:string>",
            compare=cmp,
            schema=c["meta"]["catalog_schema"],
        )
    hist_ok = []
    for n in (1, 2):
        ok_n, ops, want = history_check(d[n]["capture"]["meta"]["history"], n, expected_rows)
        hist_ok.append({"after_run": n, "ok": ok_n, "measured": ops, "expected": want})
    check(
        results,
        tag + "3",
        fx,
        "Delta history: v0 CREATE TABLE (0 rows), then one WRITE Overwrite "
        "per run, each version holding %d rows" % expected_rows,
        all(x["ok"] for x in hist_ok),
        history=hist_ok,
        full_history=d[2]["capture"]["meta"]["history"],
    )
    if hive1 is not None:
        cmp = compare_outputs(hive1, d[2]["capture"])
        info(
            results,
            tag + "4",
            fx,
            "measured Delta (after run 2) vs measured Hive (after run 1)",
            compare=cmp,
        )
        return cmp
    return None


def main():
    ap = argparse.ArgumentParser(
        description="Engine reconciliation (measured Hive vs Delta vs models)"
    )
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--hive-py", required=True, help="the unmodified upstream hive.py")
    ap.add_argument("--kv1", required=True, help="the unmodified upstream kv1.txt")
    ap.add_argument("--hive-delta", required=True, help="the Delta job, run as a black box")
    ap.add_argument("--spark-submit", default=shutil.which("spark-submit"))
    ap.add_argument("--lock", help="flock file wrapped around every Spark JVM")
    ap.add_argument("--timeout", type=int, default=900)
    a = ap.parse_args()
    if os.path.lexists(a.workdir):
        sys.exit("REFUSED: workdir %s already exists (this script never deletes)" % a.workdir)
    if not os.environ.get("PILOT_DELTA_JARS"):
        sys.exit("PILOT_DELTA_JARS is not set")
    if not a.spark_submit:
        sys.exit("spark-submit not found")
    w = os.path.abspath(a.workdir)
    os.makedirs(os.path.join(w, "logs"))
    os.makedirs(os.path.join(w, "fixtures"))
    a.hive_py, a.kv1, a.hive_delta = map(os.path.abspath, (a.hive_py, a.kv1, a.hive_delta))
    capture = os.path.join(HERE, "spark_capture.py")
    r = Runner(a, w)
    results = []
    jv = subprocess.run(["java", "-version"], capture_output=True, text=True)
    report = {
        "started_utc": now(),
        "workdir": w,
        "python": sys.executable,
        "platform": platform.platform(),
        "args": vars(a),
        "checks": results,
        "java_version": (jv.stderr or jv.stdout).strip().splitlines()[:1],
        "hive_delta_sha256": sha256(a.hive_delta),
        "databricks_parity": "UNVERIFIED (open-source Spark and Delta only)",
    }

    def finish(failed):
        report.update(
            {
                "runs": r.runs,
                "finished_utc": now(),
                "failed": failed,
                "overall": "PASS" if not failed else "FAIL",
            }
        )
        with open(os.path.join(w, "results.json"), "w") as f:
            json.dump(report, f, indent=1, default=str)
        with open(os.path.join(w, "engine_reconcile.log"), "w") as f:
            f.write("\n".join(LOG) + "\n")
        log("overall=%s failed=%s" % (report["overall"], failed))
        return 0 if not failed else 1

    before = {"hive.py": sha256(a.hive_py), "kv1.txt": sha256(a.kv1)}
    check(
        results,
        "C0a",
        "-",
        "pinned hive.py and kv1.txt sha256 before",
        before == PINNED,
        measured=before,
    )
    if before != PINNED:
        log("hive.py or kv1.txt is not the pinned file; nothing was run")
        return finish(["C0a"])

    fixtures = {
        "kv1": os.path.join(w, "fixtures", "kv1.txt"),
        "edge": os.path.join(w, "fixtures", "edge_kv.txt"),
        "edge_valid": os.path.join(w, "fixtures", "edge_valid_kv.txt"),
        "edge_noeol_bad": os.path.join(w, "fixtures", "edge_noeol_bad_kv.txt"),
    }
    shutil.copyfile(a.kv1, fixtures["kv1"])
    with open(fixtures["edge"], "wb") as f:
        f.write(edge_fixture.fixture_bytes())
    with open(fixtures["edge_valid"], "wb") as f:
        f.write(edge_fixture.valid_fixture_bytes())
    with open(fixtures["edge_noeol_bad"], "wb") as f:
        f.write(edge_fixture.single_case_bytes(edge_fixture.NOEOL_INVALID))
    report["fixtures"] = {
        k: {"sha256": sha256(v), "bytes": os.path.getsize(v)} for k, v in fixtures.items()
    }
    report["edge_expected_table"] = edge_fixture.table()

    data = {}
    # Measured baseline first: the original Hive job on every fixture.
    for fx, path in fixtures.items():
        data[fx] = {"hive": run_hive(r, fx, path, a.hive_py, capture)}
        wh = hive_model.Warehouse(os.path.join(w, fx, "model_warehouse"))
        m1, _ = hive_model.run_workload(wh, path)
        m2, _ = hive_model.run_workload(wh, path)
        data[fx]["model"] = {1: m1, 2: m2}
        for n, m in ((1, m1), (2, m2)):
            with open(os.path.join(w, fx, "model_load%d.json" % n), "w") as f:
                json.dump(m, f)
    ppath = os.path.join(w, "edge", "spark_text_probe.json")
    prec, _ = r.run(
        "edge-spark-text-probe",
        r.py(capture, "probe", "--input", fixtures["edge"], "--out", ppath),
        w,
    )
    probe = load(ppath) if prec["exit_code"] == 0 else None
    for fx, path in fixtures.items():
        # The Delta job sees edge_noeol_bad's line through the single-line runs (E5).
        if fx != "edge_noeol_bad":
            data[fx]["delta"] = run_delta(r, fx, path, a, capture)
    single = run_delta_singles(r, a, capture, "edge_single", edge_fixture.rejected_ids())
    noeol = run_delta_singles(r, a, capture, "edge_noeol", [edge_fixture.NO_FINAL_LF])

    # ---- kv1
    h, m, d = data["kv1"]["hive"], data["kv1"]["model"], data["kv1"]["delta"]
    ok = all(h[n]["exit_code"] == 0 and h[n]["capture"] for n in (1, 2))
    check(
        results,
        "H0",
        "kv1",
        "original hive.py ran twice and both captures succeeded",
        ok,
        exit_codes=[h[n]["exit_code"] for n in (1, 2)],
    )
    if ok:
        c1, c2 = h[1]["capture"], h[2]["capture"]
        cmp1, cmp2 = compare_outputs(m[1], c1), compare_outputs(m[2], c2)
        check(
            results,
            "H1",
            "kv1",
            "Hive after run 1 equals the model after one load (500 rows)",
            cmp1["all_equal"] and c1["count"] == 500,
            compare=cmp1,
        )
        f1, f2 = dict(map(tuple, c1["frequencies"])), dict(map(tuple, c2["frequencies"]))
        doubled = set(f1) == set(f2) and all(f2[k] == 2 * f1[k] for k in f1)
        files1, files2 = data_files(c1["meta"]["table_files"]), data_files(
            c2["meta"]["table_files"]
        )
        check(
            results,
            "H2",
            "kv1",
            "Hive rerun appends: 1000 rows, all 309 frequencies doubled, table files "
            "kv1.txt and kv1_copy_1.txt, equals the model after two loads",
            cmp2["all_equal"]
            and c2["count"] == 1000
            and doubled
            and len(f1) == 309
            and files1 == ["kv1.txt"]
            and files2 == ["kv1.txt", "kv1_copy_1.txt"],
            compare=cmp2,
            distinct_keys=len(f1),
            all_doubled=doubled,
            table_files_after_run1=files1,
            table_files_after_run2=files2,
        )
        p1, p2 = h[1]["stdout_printed"], h[2]["stdout_printed"]
        check(
            results,
            "H3",
            "kv1",
            "lines printed by hive.py itself equal the model (10, then 20)",
            multiset(m[1]["printed"], p1)["equal"] and multiset(m[2]["printed"], p2)["equal"],
            run1=multiset(m[1]["printed"], p1),
            run2=multiset(m[2]["printed"], p2),
        )
        meta = c1["meta"]
        check(
            results,
            "H4",
            "kv1",
            "Hive table is LazySimpleSerDe text with key INT, records key BIGINT",
            meta["serde"] == "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
            and meta["input_format"] == "org.apache.hadoop.mapred.TextInputFormat"
            and meta["src_schema"] == "struct<key:int,value:string>"
            and meta["records_schema"] == "struct<key:bigint,value:string>",
            meta=meta,
        )
    hive1 = h[1]["capture"]
    delta_checks(results, "kv1", d, m[1], hive1, 500, "D")
    if hive1 and d[2]["capture"] and d[2]["capture"].get("exists"):
        cmp = compare_outputs(hive1, d[2]["capture"])
        check(
            results,
            "D4",
            "kv1",
            "measured Delta equals measured Hive after one load",
            cmp["all_equal"],
            compare=cmp,
        )
        cmp_h2 = compare_outputs(h[2]["capture"], d[2]["capture"]) if h[2]["capture"] else None
        info(
            results,
            "D4i",
            "kv1",
            "measured Delta vs measured Hive after Hive's second run "
            "(differs by design: Hive appended, Delta replaced)",
            compare=cmp_h2,
        )
    ok5 = []
    det5 = {}
    for n in (1, 2):
        ok_n, det5[n] = job_output_check(d[n], d[n]["capture"])
        ok5.append(ok_n)
    check(
        results,
        "D5",
        "kv1",
        "the job's own --output-dir file equals the independent table capture "
        "(all outputs and history)",
        all(ok5),
        runs=det5,
    )

    # ---- edge (full): Hive reads every line, the Delta job must reject the file
    h, m, d = data["edge"]["hive"], data["edge"]["model"], data["edge"]["delta"]
    hand = edge_fixture.expected_rows()
    hand_hex = edge_fixture.expected_rows_hex()
    ok = all(h[n]["exit_code"] == 0 and h[n]["capture"] for n in (1, 2))
    check(
        results,
        "E0",
        "edge",
        "original hive.py ran twice on the edge fixture",
        ok,
        exit_codes=[h[n]["exit_code"] for n in (1, 2)],
    )
    if ok:
        c1, c2 = h[1]["capture"], h[2]["capture"]
        cmp1 = compare_outputs(m[1], c1)
        check(
            results,
            "E1",
            "edge",
            "Hive equals the hand-derived SerDe table and the model (%d rows)" % len(hand),
            cmp1["all_equal"]
            and multiset(hand, c1["rows"])["equal"]
            and multiset(hand_hex, c1["rows_hex"])["equal"],
            compare=cmp1,
            vs_hand_table=multiset(hand, c1["rows"]),
            vs_hand_table_bytes=multiset(hand_hex, c1["rows_hex"]),
        )
        cmp2 = compare_outputs(m[2], c2)
        check(
            results,
            "E2",
            "edge",
            "Hive rerun equals the model after two loads (%d rows)" % (2 * len(hand)),
            cmp2["all_equal"] and c2["count"] == 2 * len(hand),
            compare=cmp2,
        )
        check(
            results,
            "E3",
            "edge",
            "lines printed by hive.py equal the model",
            multiset(m[1]["printed"], h[1]["stdout_printed"])["equal"]
            and multiset(m[2]["printed"], h[2]["stdout_printed"])["equal"],
            run1=multiset(m[1]["printed"], h[1]["stdout_printed"]),
        )
    rejected = d["setup_exit_code"] == 0 and all(d[n]["exit_code"] != 0 for n in (1, 2))
    absent = all(
        d[n]["capture"] is not None and d[n]["capture"].get("exists") is False for n in (1, 2)
    )
    check(
        results,
        "E4",
        "edge",
        "Delta job rejects the full edge fixture on both runs and creates no table",
        rejected and absent,
        exit_codes=[d[n]["exit_code"] for n in (1, 2)],
        table_exists_after=[d[n]["capture"] and d[n]["capture"].get("exists") for n in (1, 2)],
        stderr_tail={n: d[n]["stderr_tail"] for n in (1, 2)},
        errors={n: job_errors(r, "edge-delta-run%d" % n) for n in (1, 2)},
    )
    cases = single["cases"]
    check(
        results,
        "E5",
        "edge",
        (
            "Delta job rejects each of the %d lines it must refuse on its own (after E01), "
            "with an error, and creates no table" % len(edge_fixture.rejected_ids())
        ),
        single["setup_exit_code"] == 0
        and len(cases) == len(edge_fixture.rejected_ids())
        and all(c["exit_code"] != 0 and c["errors"] for c in cases.values())
        and single["table_exists_after"] is False,
        cases=cases,
        table_exists_after=single["table_exists_after"],
        stored_rows_hex=(single["capture"] or {}).get("rows_hex"),
    )
    nid = edge_fixture.NO_FINAL_LF
    ncap, ncase = noeol["capture"], noeol["cases"][nid]
    nwant = edge_fixture.single_case_hive_rows(nid)
    nrows = multiset(nwant, ncap["rows"]) if ncap and ncap.get("exists") else None
    nwant_hex = [[k, edge_fixture.as_hex(v)] for k, v in nwant]
    nhex = multiset(nwant_hex, ncap["rows_hex"]) if nrows else None
    nhist = history_check(ncap["meta"]["history"], 1, len(nwant)) if nrows else None
    check(
        results,
        "E6",
        "edge",
        "Delta job accepts a last line without LF (E23 after E01) and stores the same rows "
        "Hive reads from those bytes, with one overwrite",
        noeol["setup_exit_code"] == 0
        and ncase["exit_code"] == 0
        and nrows is not None
        and nrows["equal"]
        and nhex["equal"]
        and nhist[0],
        case=ncase,
        rows_vs_hive=nrows,
        bytes_vs_hive=nhex,
        history=None if nhist is None else {"measured": nhist[1], "expected": nhist[2]},
    )
    bid = edge_fixture.NOEOL_INVALID
    h, m = data["edge_noeol_bad"]["hive"], data["edge_noeol_bad"]["model"]
    bwant = edge_fixture.single_case_hive_rows(bid)
    bwant_hex = edge_fixture.single_case_hive_rows_hex(bid)
    ok = all(h[n]["exit_code"] == 0 and h[n]["capture"] for n in (1, 2))
    bcmp = [compare_outputs(m[n], h[n]["capture"]) for n in (1, 2)] if ok else None
    check(
        results,
        "E7",
        "edge_noeol_bad",
        "Hive on %s after E01 (last line without LF, byte 0xFF) equals the hand-derived rows "
        "and the model, value bytes included, and the rerun doubles it" % bid,
        ok
        and all(c["all_equal"] for c in bcmp)
        and multiset(bwant, h[1]["capture"]["rows"])["equal"]
        and multiset(bwant_hex, h[1]["capture"]["rows_hex"])["equal"]
        and h[2]["capture"]["count"] == 2 * len(bwant),
        exit_codes=[h[n]["exit_code"] for n in (1, 2)],
        compare=bcmp,
        hive_rows_hex=h[1]["capture"]["rows_hex"] if ok else None,
        expected_rows_hex=bwant_hex,
    )
    if probe:
        lines = []
        for case, line in zip(edge_fixture.CASES, probe["lines"]):
            lines.append(
                {
                    "id": case[0],
                    "hive": [case[3][0], edge_fixture.as_text(case[3][1])],
                    "hive_value_hex": edge_fixture.as_hex(case[3][1]),
                    "spark_line": line["line"],
                    "spark_fields": line["n_fields"],
                    "spark_try_cast": line["try_cast_int"],
                    "spark_ansi_cast": line["ansi_cast_int"],
                    "spark_legacy_cast": line["legacy_cast_int"],
                    "spark_value": line["value_text"],
                }
            )
        info(
            results,
            "P1",
            "edge",
            "Spark text reader, split and INT casts per line, next to Hive",
            line_count=probe["line_count"],
            ansi_default=probe["meta"]["ansi_default"],
            lines=lines,
        )

    # ---- edge_valid: lines the Delta job accepts; Hive and Delta differ only where predicted
    h, m, d = data["edge_valid"]["hive"], data["edge_valid"]["model"], data["edge_valid"]["delta"]
    hive_exp, spark_exp = edge_fixture.valid_hive_rows(), edge_fixture.valid_spark_rows()
    spark_model, _ = hive_model.queries([tuple(x) for x in spark_exp])
    spark_model["rows_hex"] = [[k, edge_fixture.as_hex(v)] for k, v in spark_exp]
    ok = all(h[n]["exit_code"] == 0 and h[n]["capture"] for n in (1, 2))
    check(
        results,
        "V0",
        "edge_valid",
        "original hive.py ran twice on the accepted subset",
        ok,
        exit_codes=[h[n]["exit_code"] for n in (1, 2)],
    )
    if ok:
        cmp = compare_outputs(m[1], h[1]["capture"])
        check(
            results,
            "V1",
            "edge_valid",
            (
                "Hive equals the hand-derived SerDe table and the model (%d rows), "
                "and the rerun doubles it" % len(hive_exp)
            ),
            cmp["all_equal"]
            and multiset(hive_exp, h[1]["capture"]["rows"])["equal"]
            and multiset(edge_fixture.valid_hive_rows_hex(), h[1]["capture"]["rows_hex"])["equal"]
            and compare_outputs(m[2], h[2]["capture"])["all_equal"],
            compare=cmp,
        )
    delta_checks(results, "edge_valid", d, spark_model, None, len(spark_exp), "VD")
    if h[1]["capture"] and d[2]["capture"] and d[2]["capture"].get("exists"):
        diff = multiset(h[1]["capture"]["rows"], d[2]["capture"]["rows"])
        predicted = multiset(hive_exp, spark_exp)
        check(
            results,
            "V4",
            "edge_valid",
            "measured Delta equals measured Hive on every output "
            "(no differences: the job stores what Hive reads)",
            diff["only_in_a"] == predicted["only_in_a"]
            and diff["only_in_b"] == predicted["only_in_b"]
            and compare_outputs(h[1]["capture"], d[2]["capture"])["all_equal"],
            measured=diff,
            predicted=predicted,
            all_outputs=compare_outputs(h[1]["capture"], d[2]["capture"]),
        )
    ok5, det5 = [], {}
    for n in (1, 2):
        ok_n, det5[n] = job_output_check(d[n], d[n]["capture"])
        ok5.append(ok_n)
    check(
        results,
        "V5",
        "edge_valid",
        "the job's own --output-dir file equals the table capture",
        all(ok5),
        runs=det5,
    )

    after = {"hive.py": sha256(a.hive_py), "kv1.txt": sha256(a.kv1)}
    check(
        results,
        "C0b",
        "-",
        "pinned hive.py and kv1.txt sha256 after",
        after == PINNED,
        measured=after,
    )
    return finish([x["id"] for x in results if x["result"] == "FAIL"])


if __name__ == "__main__":
    sys.exit(main())
