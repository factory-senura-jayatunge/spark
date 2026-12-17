#!/usr/bin/env python3
"""Measure the original Scala and Java Hive examples on Spark with Hive support.

Each example is compiled in user space against the jars that ship with PySpark (scalac from
scala-compiler in those jars, javac from the JDK), packaged as a jar and run twice with
spark-submit in a fresh working directory that holds examples/src/main/resources/kv1.txt.
After each run a separate Spark session (jvm_capture.py) reads every table the example left
behind. The checks compare the captures with jvm_model.py, which derives the expected rows from
the bytes of kv1.txt alone, and with what the example printed.

SparkHiveExample.scala writes to the fixed path /tmp/parquet_data. With --private-tmp on (or
auto, when unprivileged user and mount namespaces work) each example sees its own /tmp, a
folder in the work directory, so runs never touch the machine's /tmp. With it off, the run
refuses to start if /tmp/parquet_data already exists.
"""
import argparse
import datetime
import getpass
import glob
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import time

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import jvm_model as M  # noqa: E402

KV1_SHA256 = "96e5b36ea409132ce366fc459df1644480c57c8979845ea773f39db172499fc4"
PKG = "org.apache.spark.examples.sql.hive."
VARIANTS = {
    "scala": {"class": PKG + "SparkHiveExample", "records_max": 100},
    "java": {"class": PKG + "JavaSparkHiveExample", "records_max": 99},
}
SCALA_TABLES = ["hive_bigints", "hive_part_tbl", "hive_records", "src"]
SRC_SCHEMA = "struct<key:int,value:string>"
ERROR_LINE = re.compile(
    r"^(Exception in thread |\[[A-Z_.]+\]|[A-Za-z_][\w.]*(Error|Exception)\b).*"
)
LOG = []


def now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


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


def java_bin(name):
    jh = os.environ.get("JAVA_HOME")
    return os.path.join(jh, "bin", name) if jh else name


def pyspark_jars():
    import pyspark

    d = os.path.join(os.path.dirname(pyspark.__file__), "jars")
    jars = sorted(glob.glob(os.path.join(d, "*.jar")))
    if not jars:
        raise SystemExit("no jars under %s" % d)
    return d, jars


class Runner:
    def __init__(self, a, workdir):
        self.a, self.w, self.runs = a, workdir, []
        os.makedirs(os.path.join(workdir, "logs"), exist_ok=True)

    def run(self, name, argv, cwd, lock=True, env_extra=None):
        cmd = (["flock", self.a.lock] if (lock and self.a.lock) else []) + argv
        log("%s: %s (cwd %s)" % (name, shlex.join(cmd), cwd))
        t0 = time.monotonic()
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", **(env_extra or {}))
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
            "errors": [ln for ln in p.stderr.splitlines() if ERROR_LINE.match(ln)][:5],
        }
        self.runs.append(rec)
        return rec, p.stdout


def private_tmp_works(r):
    probe = os.path.join(r.w, "tmp-probe")
    os.makedirs(probe, exist_ok=True)
    marker = os.path.join(probe, "seen")
    p = subprocess.run(
        ["unshare", "-rm", "sh", "-c", 'mount --bind "$1" /tmp && touch /tmp/seen', "sh", probe],
        capture_output=True,
        text=True,
    )
    ok = p.returncode == 0 and os.path.isfile(marker)
    shutil.rmtree(probe)
    return ok, p.stderr.strip()


def wrap(mode, tmpdir, argv):
    if mode != "on":
        return argv
    script = 'mount --bind "$1" /tmp && shift && exec "$@"'
    return ["unshare", "-rm", "sh", "-c", script, "sh", tmpdir, *argv]


def build(r, name, src):
    d = os.path.join(r.w, "build", name)
    classes = os.path.join(d, "classes")
    os.makedirs(classes)
    jdir, jars = pyspark_jars()
    if src.endswith(".scala"):
        sc = [j for j in jars if re.search(r"/scala-(compiler|library|reflect)-[\d.]+\.jar$", j)]
        argv = [java_bin("java"), "-Xmx1g", "-cp", ":".join(sc), "scala.tools.nsc.Main"]
        argv += ["-release", "17", "-classpath", ":".join(jars), "-d", classes, src]
    else:
        argv = [java_bin("javac"), "--release", "17", "-cp", os.path.join(jdir, "*")]
        argv += ["-d", classes, src]
    crec, _ = r.run("%s-compile" % name, argv, d)
    jar = os.path.join(d, name + ".jar")
    jrec = {"exit_code": 1}
    if crec["exit_code"] == 0:
        jrec, _ = r.run(
            "%s-jar" % name, [java_bin("jar"), "cf", jar, "-C", classes, "."], d, lock=False
        )
    classes_list = sorted(
        os.path.relpath(os.path.join(dp, f), classes) for dp, _, fs in os.walk(classes) for f in fs
    )
    return {
        "source": src,
        "source_sha256": sha256(src),
        "compile_exit_code": crec["exit_code"],
        "compile_seconds": crec["seconds"],
        "jar_exit_code": jrec["exit_code"],
        "jar": jar if jrec["exit_code"] == 0 else None,
        "classes": classes_list,
    }


def run_example(r, name, spec, jar, kv1, tmp_mode, capture):
    d = os.path.join(r.w, name)
    cwd = os.path.join(d, "cwd")
    tmpdir = os.path.join(d, "tmp")
    res_dir = os.path.join(cwd, "examples", "src", "main", "resources")
    os.makedirs(res_dir)
    os.makedirs(tmpdir)
    shutil.copyfile(kv1, os.path.join(res_dir, "kv1.txt"))
    env = {"HADOOP_USER_NAME": getpass.getuser()}
    out = {"tmp_mode": tmp_mode, "tmp_dir": tmpdir if tmp_mode == "on" else "/tmp"}
    for n in (1, 2):
        argv = [r.a.spark_submit, "--class", spec["class"], jar]
        rec, stdout = r.run(
            "%s-run%d" % (name, n), wrap(tmp_mode, tmpdir, argv), cwd, env_extra=env
        )
        try:
            shown = M.parse_show_tables(stdout)
        except ValueError as e:
            shown = {"parse_error": str(e)}
        cpath = os.path.join(d, "capture_run%d.json" % n)
        cargv = [
            sys.executable,
            "-B",
            capture,
            "--out",
            cpath,
            "--records-max",
            str(spec["records_max"]),
        ]
        crec, _ = r.run(
            "%s-capture%d" % (name, n), wrap(tmp_mode, tmpdir, cargv), cwd, env_extra=env
        )
        out[n] = {
            "exit_code": rec["exit_code"],
            "errors": rec["errors"],
            "seconds": rec["seconds"],
            "shown": shown,
            "capture_exit_code": crec["exit_code"],
            "capture": load(cpath) if crec["exit_code"] == 0 else None,
        }
    return out


# ---------------------------------------------------------------- checks


def check(results, cid, variant, desc, ok, **details):
    results.append(
        {
            "id": cid,
            "variant": variant,
            "check": desc,
            "result": "PASS" if ok else "FAIL",
            "details": details,
        }
    )
    log("%s [%s] %s: %s" % (cid, variant, desc, "PASS" if ok else "FAIL"))
    return ok


def info(results, cid, variant, desc, **details):
    results.append(
        {"id": cid, "variant": variant, "check": desc, "result": "INFO", "details": details}
    )
    log("%s [%s] %s: INFO" % (cid, variant, desc))


def src_matches(t, m):
    """Compare a captured src table with the model; returns (ok, details)."""
    if not t:
        return False, {"error": "no src table"}
    q = t["queries"]
    rows = [[k, v, h] for k, v, h in t["rows"]]
    a, b = M.multiset_diff(rows, m["rows"])
    fa, fb = M.multiset_diff(q["filtered"], m["filtered"])
    ja, jb = M.multiset_diff(q["joined"], m["joined"])
    keys = [k for k, _ in q["filtered"]]
    d = {
        "rows": [len(rows), len(m["rows"])],
        "count": [q["count"], m["count"]],
        "distinct_keys": [len(q["frequencies"]), len(m["frequencies"])],
        "filtered": [len(q["filtered"]), len(m["filtered"])],
        "joined": [len(q["joined"]), len(m["joined"])],
        "schema": t["schema"],
        "rows_only_captured": a,
        "rows_only_model": b,
        "filtered_diff": [fa, fb],
        "joined_diff": [ja, jb],
    }
    ok = (
        not a
        and not b
        and not fa
        and not fb
        and not ja
        and not jb
        and q["count"] == m["count"]
        and q["frequencies"] == m["frequencies"]
        and keys == sorted(keys)
        and t["schema"] == SRC_SCHEMA
    )
    return ok, d


def shown_subset(table, header, pool, total):
    """A show() table: right header, min(20, total) rows, each row from pool (as strings)."""
    if not isinstance(table, dict) or table["header"] != header:
        return False, {"header": table.get("header") if isinstance(table, dict) else None}
    want = min(20, total)
    rows = [tuple(r) for r in table["rows"]]
    a, _ = M.multiset_diff(rows, [tuple(str(x) for x in p) for p in pool])
    ok = len(rows) == want and not a and table["truncated"] == (total > 20)
    return ok, {
        "rows_shown": len(rows),
        "expected_shown": want,
        "not_in_table": a,
        "truncated": table["truncated"],
    }


def shown_src_part(shown, cap, m):
    """The first four show() tables every example prints: src, COUNT(*), filter, join."""
    if not isinstance(shown, list) or len(shown) < 4:
        return False, {"tables_shown": shown if isinstance(shown, dict) else len(shown or [])}
    src = cap["tables"]["src"]
    pool = [r[:2] for r in src["rows"]]
    ok0, d0 = shown_subset(shown[0], ["key", "value"], pool, len(pool))
    ok1 = shown[1]["header"] == ["count(1)"] and shown[1]["rows"] == [[str(m["count"])]]
    ok2 = shown[2]["header"] == ["value"] and [r[0] for r in shown[2]["rows"]] == m["printed"]
    ok2 = ok2 and not shown[2]["truncated"] if len(m["printed"]) <= 20 else ok2
    ok3, d3 = shown_subset(
        shown[3],
        ["key", "value", "key", "value"],
        src["queries"]["joined"],
        len(src["queries"]["joined"]),
    )
    return ok0 and ok1 and ok2 and ok3, {
        "select_star": d0,
        "count": shown[1]["rows"],
        "filter_rows": len(shown[2]["rows"]),
        "join": d3,
    }


def scala_checks(res, out, m1, m2):
    v = "scala"
    r1, r2 = out[1], out[2]
    c1 = r1["capture"] or {"tables": {}}
    c2 = r2["capture"] or {"tables": {}}
    t1, t2 = c1["tables"], c2["tables"]
    check(
        res,
        "S1",
        v,
        "run 1 succeeds and leaves src, hive_records, hive_bigints, " "hive_part_tbl",
        r1["exit_code"] == 0 and sorted(t1) == SCALA_TABLES,
        exit_code=r1["exit_code"],
        tables=sorted(t1),
        errors=r1["errors"],
    )
    ok, d = src_matches(t1.get("src"), m1)
    check(
        res,
        "S2",
        v,
        "src after run 1 equals the model after one load "
        "(rows with value bytes, count, all key counts, filter, join with records 1..100)",
        ok,
        **d
    )
    ok, d = (False, {}) if "src" not in t1 else shown_src_part(r1["shown"], c1, m1)
    shown = r1["shown"] if isinstance(r1["shown"], list) else []
    extra_ok = len(shown) == 7 and all(
        t1.get(n) for n in ("hive_records", "hive_bigints", "hive_part_tbl")
    )
    if extra_ok:
        hr, bi, pt = t1.get("hive_records"), t1.get("hive_bigints"), t1.get("hive_part_tbl")
        e4, d4 = shown_subset(shown[4], ["key", "value"], [r[:2] for r in hr["rows"]], hr["count"])
        e5, d5 = shown_subset(shown[5], ["id"], bi["rows"], bi["count"])
        e6, d6 = shown_subset(
            shown[6], ["value", "key"], [[r[0], r[2]] for r in pt["rows"]], pt["count"]
        )
        extra_ok = e4 and e5 and e6
        d.update({"hive_records": d4, "hive_bigints": d5, "hive_part_tbl": d6})
    check(
        res,
        "S3",
        v,
        "the 7 tables run 1 printed agree with the captures",
        ok and extra_ok,
        tables_shown=len(shown),
        **d
    )

    hr = t1.get("hive_records") or {}
    src1 = [[k, v_, h] for k, v_, h in (t1.get("src") or {}).get("rows", [])]
    a, b = M.multiset_diff(hr.get("rows", []), src1)
    check(
        res,
        "S4",
        v,
        "hive_records is a managed Parquet table holding the 500 src rows (value bytes "
        "included), provider parquet: saveAsTable with Overwrite replaced the Hive table that "
        "CREATE TABLE ... STORED AS PARQUET made",
        hr.get("type") == "MANAGED"
        and hr.get("provider") == "parquet"
        and "Parquet" in (hr.get("serde") or "")
        and hr.get("schema") == SRC_SCHEMA
        and hr.get("count") == 500
        and not a
        and not b,
        type=hr.get("type"),
        serde=hr.get("serde"),
        provider=hr.get("provider"),
        count=hr.get("count"),
        only_table=a,
        only_src=b,
        data_files=[f for f, _ in hr.get("files") or [] if not f.startswith(".")],
    )

    bi = t1.get("hive_bigints") or {}
    check(
        res,
        "S5",
        v,
        "hive_bigints is an external Parquet table at /tmp/parquet_data " "holding ids 0..9",
        bi.get("type") == "EXTERNAL"
        and bi.get("location") == "file:/tmp/parquet_data"
        and sorted(r[0] for r in bi.get("rows", [])) == list(range(10))
        and bi.get("schema") == "struct<id:bigint>",
        type=bi.get("type"),
        location=bi.get("location"),
        serde=bi.get("serde"),
        ids=sorted(r[0] for r in bi.get("rows", [])),
    )

    pt = t1.get("hive_part_tbl") or {}
    swapped = [[v_, h, k] for k, v_, h in src1]
    a, b = M.multiset_diff(pt.get("rows", []), swapped)
    want_parts = sorted("key=%d" % k for k, _ in m1["frequencies"])
    check(
        res,
        "S6",
        v,
        "hive_part_tbl is a Hive table partitioned by key, value first, "
        "one partition per distinct key, holding the 500 src rows",
        pt.get("schema") == "struct<value:string,key:int>"
        and pt.get("count") == 500
        and not a
        and not b
        and pt.get("partitions") == want_parts
        and pt.get("provider") == "hive",
        schema=pt.get("schema"),
        serde=pt.get("serde"),
        provider=pt.get("provider"),
        partitions=len(pt.get("partitions") or []),
        expected_partitions=len(want_parts),
        only_table=a,
        only_src=b,
    )

    errs = " ".join(r2["errors"])
    check(
        res,
        "S7",
        v,
        "run 2 fails at CREATE TABLE hive_records (table already exists), "
        "after src was loaded a second time and 4 tables were printed",
        r2["exit_code"] != 0
        and "TABLE_OR_VIEW_ALREADY_EXISTS" in errs
        and "hive_records" in errs
        and isinstance(r2["shown"], list)
        and len(r2["shown"]) == 4,
        exit_code=r2["exit_code"],
        errors=r2["errors"],
        tables_shown=len(r2["shown"]) if isinstance(r2["shown"], list) else r2["shown"],
    )
    ok, d = src_matches(t2.get("src"), m2)
    ok2, d2 = (False, {}) if "src" not in t2 else shown_src_part(r2["shown"], c2, m2)
    files = sorted(f for f, _ in (t2.get("src") or {}).get("files") or [] if not f.startswith("."))
    check(
        res,
        "S8",
        v,
        "src after run 2 equals the model after two loads (1000 rows, every "
        "key count doubled), files kv1.txt and kv1_copy_1.txt, and the printed tables agree",
        ok and ok2 and files == ["kv1.txt", "kv1_copy_1.txt"],
        files=files,
        shown=d2,
        **d
    )
    same = {}
    for name in ("hive_records", "hive_bigints", "hive_part_tbl"):
        x, y = t1.get(name) or {}, t2.get(name) or {}
        a, b = M.multiset_diff(x.get("rows", []), y.get("rows", []))
        same[name] = bool(x) and not a and not b and x.get("files") == y.get("files")
    check(
        res,
        "S9",
        v,
        "run 2 leaves hive_records, hive_bigints and hive_part_tbl as run 1 "
        "left them (rows and files)",
        all(same.values()),
        **same
    )


def java_checks(res, out, m1, m2):
    v = "java"
    for n, m in ((1, m1), (2, m2)):
        r = out[n]
        c = r["capture"] or {"tables": {}}
        t = c["tables"]
        check(
            res,
            "J%d" % (3 * n - 2),
            v,
            "run %d succeeds and src is the only table" % n,
            r["exit_code"] == 0 and sorted(t) == ["src"],
            exit_code=r["exit_code"],
            tables=sorted(t),
            errors=r["errors"],
        )
        ok, d = src_matches(t.get("src"), m)
        check(
            res,
            "J%d" % (3 * n - 1),
            v,
            "src after run %d equals the model after %d "
            "load(s) (rows with value bytes, count, all key counts, filter, join with "
            "records 1..99)" % (n, n),
            ok,
            **d
        )
        ok, d = (False, {}) if "src" not in t else shown_src_part(r["shown"], c, m)
        shown = r["shown"] if isinstance(r["shown"], list) else []
        check(
            res,
            "J%d" % (3 * n),
            v,
            "the 4 tables run %d printed agree with the capture" % n,
            ok and len(shown) == 4,
            tables_shown=len(shown),
            **d
        )


def cross_checks(res, scala, java, rows, python_caps):
    def src(o, n):
        return ((o[n]["capture"] or {}).get("tables") or {}).get("src")

    for n in (1, 2):
        s, j = src(scala, n), src(java, n)
        if not s or not j:
            check(res, "X%d" % n, "both", "Scala and Java src after run %d" % n, False)
            continue
        a, b = M.multiset_diff(s["rows"], j["rows"])
        jd_a, jd_b = M.multiset_diff(s["queries"]["joined"], j["queries"]["joined"])
        k100 = [v.decode() for k, v in rows if k == 100]
        want = [((100, "val_100", 100, k100[0]), len(k100) * n)] if k100 else []
        check(
            res,
            "X%d" % n,
            "both",
            "after run %d Scala and Java src are equal, and their "
            "joins differ only by the key 100 rows (Java builds records 1..99)" % n,
            not a and not b and not jd_b and sorted(jd_a) == sorted(want),
            join_rows=[len(s["queries"]["joined"]), len(j["queries"]["joined"])],
            only_scala_join=jd_a,
            only_java_join=jd_b,
        )
    if not python_caps:
        info(res, "X3", "both", "hive.py captures not given, comparison with hive.py skipped")
        return
    for n in (1, 2):
        p = os.path.join(python_caps, "hive_capture_run%d.json" % n)
        if not os.path.isfile(p):
            check(res, "X%d" % (n + 2), "both", "hive.py capture run %d present" % n, False, path=p)
            continue
        py = load(p)
        s = src(scala, n) or {"rows": [], "queries": {"joined": []}}
        a, b = M.multiset_diff([[k, h] for k, _, h in s["rows"]], py["rows_hex"])
        ja, jb = M.multiset_diff(s["queries"]["joined"], py["joined"])
        check(
            res,
            "X%d" % (n + 2),
            "both",
            "after run %d Scala src equals hive.py's src "
            "(value bytes) and Scala's join equals hive.py's join" % n,
            not a and not b and not ja and not jb,
            rows=[len(s["rows"]), len(py["rows_hex"])],
            joined=[len(s["queries"]["joined"]), len(py["joined"])],
            python_capture=p,
        )


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--kv1", required=True)
    ap.add_argument("--scala-src", required=True)
    ap.add_argument("--java-src", required=True)
    ap.add_argument("--spark-submit", default="spark-submit")
    ap.add_argument("--lock", default=os.environ.get("PILOT_SPARK_LOCK"))
    ap.add_argument("--private-tmp", choices=["auto", "on", "off"], default="auto")
    ap.add_argument("--python-captures", help="kv1 hive_capture_run{1,2}.json from hive.py")
    ap.add_argument("--timeout", type=int, default=900)
    a = ap.parse_args()
    w = os.path.abspath(a.workdir)
    if os.path.exists(w):
        raise SystemExit("workdir exists: %s" % w)
    os.makedirs(w)
    a.lock = os.path.abspath(a.lock) if a.lock else None
    r = Runner(a, w)
    results = []
    started = now()
    kv1 = os.path.abspath(a.kv1)
    check(
        results,
        "C0a",
        "-",
        "pinned kv1.txt sha256 before",
        sha256(kv1) == KV1_SHA256,
        sha256=sha256(kv1),
    )

    mode = a.private_tmp
    probe_err = None
    if mode in ("auto", "on"):
        ok, probe_err = private_tmp_works(r)
        if mode == "on" and not ok:
            raise SystemExit("--private-tmp on, but unshare -rm failed: %s" % probe_err)
        mode = "on" if ok else "off"
    pre_existing = os.path.exists("/tmp/parquet_data")
    if mode == "off" and pre_existing:
        raise SystemExit("/tmp/parquet_data exists and private /tmp is off, refusing to run")
    log("private /tmp: %s%s" % (mode, " (%s)" % probe_err if probe_err and mode == "off" else ""))

    with open(kv1, "rb") as f:
        rows = M.parse_kv1(f.read())
    capture = os.path.join(HERE, "jvm_capture.py")
    builds, outs = {}, {}
    for name, src in (("scala", a.scala_src), ("java", a.java_src)):
        builds[name] = build(r, name, os.path.abspath(src))
        spec = VARIANTS[name]
        b = builds[name]
        check(
            results,
            "B%s" % name[0].upper(),
            name,
            "%s source compiles against the PySpark " "jars and packages as a jar" % name,
            b["jar"] is not None,
            compile_exit_code=b["compile_exit_code"],
            seconds=b["compile_seconds"],
            source_sha256=b["source_sha256"],
            classes=b["classes"],
        )
        if b["jar"]:
            outs[name] = run_example(r, name, spec, b["jar"], kv1, mode, capture)
    created_tmp = mode == "off" and not pre_existing and os.path.exists("/tmp/parquet_data")
    if created_tmp:
        shutil.copytree("/tmp/parquet_data", os.path.join(w, "scala", "tmp", "parquet_data"))
        shutil.rmtree("/tmp/parquet_data")
        log("copied /tmp/parquet_data into the workdir and removed it (this run created it)")

    if "scala" in outs:
        rm = VARIANTS["scala"]["records_max"]
        scala_checks(
            results, outs["scala"], M.expected_src(rows, 1, rm), M.expected_src(rows, 2, rm)
        )
    if "java" in outs:
        rm = VARIANTS["java"]["records_max"]
        java_checks(results, outs["java"], M.expected_src(rows, 1, rm), M.expected_src(rows, 2, rm))
    if "scala" in outs and "java" in outs:
        cross_checks(results, outs["scala"], outs["java"], rows, a.python_captures)
    check(results, "C0b", "-", "pinned kv1.txt sha256 after", sha256(kv1) == KV1_SHA256)

    failed = [c["id"] for c in results if c["result"] == "FAIL"]
    out = {
        "started_utc": started,
        "finished_utc": now(),
        "workdir": w,
        "python": sys.version.split()[0],
        "java_home": os.environ.get("JAVA_HOME"),
        "private_tmp": mode,
        "kv1": kv1,
        "builds": builds,
        "checks": results,
        "runs": r.runs,
        "failed": failed,
        "overall": "FAIL" if failed else "PASS",
    }
    for name, o in outs.items():
        out[name] = {str(n): {k: v for k, v in o[n].items() if k != "capture"} for n in (1, 2)}
    with open(os.path.join(w, "results.json"), "w") as f:
        json.dump(out, f, indent=1)
    with open(os.path.join(w, "jvm_examples.log"), "w") as f:
        f.write("\n".join(LOG) + "\n")
    log("overall=%s failed=%s" % (out["overall"], failed))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
