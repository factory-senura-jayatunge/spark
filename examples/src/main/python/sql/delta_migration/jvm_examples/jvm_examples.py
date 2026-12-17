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
refuses to start if /tmp/parquet_data already exists, and moves the /tmp/parquet_data it created
into the work directory before the Delta versions run.

With --scala-delta-src and --java-delta-src it also builds the Delta versions (with the jars in
PILOT_DELTA_JARS) and runs each twice as a black box on its own metastore and warehouse. After
each run jvm_capture.py --delta reads every table from its Delta path. The checks compare those
captures with the measured Hive captures, the model and the job's own output JSON.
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


def short_cmd(cmd):
    """The command as a shell line, with long class paths and jar lists reduced to a count."""
    out = []
    for arg in cmd:
        parts = re.split(r"[:,]", arg)
        if len(parts) > 8 and all(p.endswith((".jar", "*")) for p in parts):
            dirs = sorted({os.path.dirname(p) for p in parts})
            arg = "<%d jars under %s>" % (len(parts), " ".join(dirs))
        out.append(arg)
    return shlex.join(out)


class Runner:
    def __init__(self, a, workdir):
        self.a, self.w, self.runs = a, workdir, []
        os.makedirs(os.path.join(workdir, "logs"), exist_ok=True)

    def run(self, name, argv, cwd, lock=True, env_extra=None):
        cmd = (["flock", self.a.lock] if (lock and self.a.lock) else []) + argv
        log("%s: %s (cwd %s)" % (name, short_cmd(cmd), cwd))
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
            "command": short_cmd(cmd),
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


def build(r, name, src, extra_cp=()):
    d = os.path.join(r.w, "build", name)
    classes = os.path.join(d, "classes")
    os.makedirs(classes)
    jdir, jars = pyspark_jars()
    if src.endswith(".scala"):
        sc = [j for j in jars if re.search(r"/scala-(compiler|library|reflect)-[\d.]+\.jar$", j)]
        argv = [java_bin("java"), "-Xmx1g", "-cp", ":".join(sc), "scala.tools.nsc.Main"]
        argv += ["-release", "17", "-classpath", ":".join(jars + list(extra_cp))]
        argv += ["-d", classes, src]
    else:
        cp = ":".join([os.path.join(jdir, "*"), *extra_cp])
        argv = [java_bin("javac"), "--release", "17", "-cp", cp, "-d", classes, src]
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
        **d,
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
        **d,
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
        **d,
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
        **same,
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
            **d,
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
            **d,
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


# ---------------------------------------------------------------- Delta versions

DELTA_VARIANTS = {
    "scala_delta": {
        "class": PKG + "SparkHiveDeltaExample",
        "records_max": 100,
        "output": "spark_hive_delta_output.json",
        "hive": "scala",
        "tables": ["pilot_bigints", "pilot_part", "pilot_records", "pilot_src"],
        "prefix": "SD",
    },
    "java_delta": {
        "class": PKG + "JavaSparkHiveDeltaExample",
        "records_max": 99,
        "output": "java_spark_hive_delta_output.json",
        "hive": "java",
        "tables": ["pilot_src"],
        "prefix": "JD",
    },
}
DELTA_SCHEMA = "pilot_schema"
DELTA_TABLE = "spark_catalog.pilot_schema.pilot_src"
VOLUME_INPUT = "/Volumes/spark_catalog/pilot_schema/pilot_vol/kv1.txt"


def delta_submit_conf(d):
    url = "jdbc:derby:;databaseName=%s;create=true" % os.path.join(d, "metastore_db")
    conf = [
        "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.catalogImplementation=hive",
        "spark.sql.warehouse.dir=" + os.path.join(d, "warehouse"),
        "spark.hadoop.javax.jdo.option.ConnectionURL=" + url,
    ]
    argv = ["--jars", os.environ["PILOT_DELTA_JARS"]]
    for c in conf:
        argv += ["--conf", c]
    return argv + ["--driver-java-options", "-Dderby.system.home=" + d]


def run_delta_example(r, name, spec, jar, kv1, tmp_mode, capture):
    """Run a Delta version as a black box, twice on one metastore, capturing after each run."""
    d = os.path.join(r.w, name)
    tmpdir = os.path.join(d, "tmp")
    vol = os.path.join(d, "Volumes", "spark_catalog", DELTA_SCHEMA, "pilot_vol")
    os.makedirs(vol)
    os.makedirs(tmpdir)
    shutil.copyfile(kv1, os.path.join(vol, "kv1.txt"))
    env = {"HADOOP_USER_NAME": getpass.getuser()}
    common = ["--warehouse", os.path.join(d, "warehouse")]
    common += ["--metastore-db", os.path.join(d, "metastore_db"), "--schema", DELTA_SCHEMA]
    srec, _ = r.run(
        "%s-setup" % name,
        wrap(
            tmp_mode,
            tmpdir,
            [sys.executable, "-B", capture, "--setup", "--out", os.path.join(d, "setup.json")]
            + common,
        ),
        d,
        env_extra=env,
    )
    out = {"tmp_mode": tmp_mode, "dir": d, "setup_exit_code": srec["exit_code"]}
    for n in (1, 2):
        outdir = os.path.join(d, "out%d" % n)
        argv = [r.a.spark_submit, *delta_submit_conf(d), "--class", spec["class"], jar]
        argv += ["--input", VOLUME_INPUT, "--table", DELTA_TABLE]
        argv += ["--volumes-root", os.path.join(d, "Volumes"), "--output-dir", outdir]
        rec, stdout = r.run("%s-run%d" % (name, n), wrap(tmp_mode, tmpdir, argv), d, env_extra=env)
        try:
            shown = M.parse_show_tables(stdout)
        except ValueError as e:
            shown = {"parse_error": str(e)}
        cpath = os.path.join(d, "capture_run%d.json" % n)
        cargv = [sys.executable, "-B", capture, "--delta", "--out", cpath]
        cargv += ["--records-max", str(spec["records_max"])] + common
        crec, _ = r.run("%s-capture%d" % (name, n), wrap(tmp_mode, tmpdir, cargv), d, env_extra=env)
        job = os.path.join(outdir, spec["output"])
        out[n] = {
            "exit_code": rec["exit_code"],
            "errors": rec["errors"],
            "seconds": rec["seconds"],
            "shown": shown,
            "capture_exit_code": crec["exit_code"],
            "capture": load(cpath) if crec["exit_code"] == 0 else None,
            "job_output": load(job) if os.path.isfile(job) else None,
            "tmp_entries": sorted(os.listdir(tmpdir)) if tmp_mode == "on" else None,
            "real_tmp_parquet_data": os.path.exists("/tmp/parquet_data"),
        }
    return out


def history_ok(t, one_load):
    """Every version holds no rows or exactly one load, and the newest holds one load."""
    hist = t.get("history") or []
    sizes = [h["rows_at_version"] for h in hist]
    ok = bool(hist) and all(s in (0, one_load) for s in sizes) and sizes[-1] == one_load
    return ok, [[h["version"], h["operation"], h["rows_at_version"]] for h in hist]


def same_rows(a, b):
    x, y = M.multiset_diff(a, b)
    return not x and not y, {"only_delta": x, "only_hive": y}


def job_output_ok(job, cap, spec):
    """The job's own JSON report agrees with the independent capture."""
    if not job:
        return False, {"error": "no job output"}
    t = cap["tables"].get("pilot_src") or {}
    q = t.get("queries") or {}
    m = {
        "rows": same_rows(job.get("rows", []), [r[:2] for r in t.get("rows", [])])[0],
        "count": job.get("count") == t.get("count"),
        "frequencies": sorted(job.get("frequencies", [])) == q.get("frequencies"),
        "filtered": job.get("filtered") == q.get("filtered"),
        # Java and Scala string conversion renders a NULL value as "null".
        "printed": job.get("printed")
        == [
            "Key: %d, Value: %s" % (k, "null" if v is None else v) for k, v in q.get("filtered", [])
        ],
        "joined": same_rows(job.get("joined", []), q.get("joined", []))[0],
    }
    extra = job.get("extra_tables") or {}
    for name in spec["tables"]:
        if name == "pilot_src":
            continue
        e, c = extra.get(name) or {}, cap["tables"].get(name) or {}
        ok = same_rows(e.get("rows", []), without_hex(c))[0] and e.get("count") == c.get("count")
        if "location" in e:
            ok = ok and e["location"] == c.get("location")
        if "partition_columns" in e or "partition_columns" in c:
            ok = ok and e.get("partition_columns") == c.get("partition_columns")
        m[name] = ok
    return all(m.values()), m


def without_hex(t):
    """Captured rows without the hex columns jvm_capture.py adds after each string column."""
    cols = []
    for field in re.findall(r"(?:<|,)([^:<>,]+):([^,<>]+)", t.get("schema") or ""):
        cols.append(field[0])
        if field[1] == "string":
            cols.append(field[0] + "__hex")
    return [[x for x, c in zip(r, cols) if not c.endswith("__hex")] for r in t.get("rows", [])]


def delta_checks(res, name, spec, out, hive_out, m1, rows):
    p, v = spec["prefix"], name
    hive1 = ((hive_out or {}).get(1, {}).get("capture") or {}).get("tables") or {}
    hsrc = hive1.get("src") or {}
    one = m1["count"]
    caps = {n: (out[n]["capture"] or {"tables": {}}) for n in (1, 2)}
    tabs = {n: caps[n]["tables"] for n in (1, 2)}
    check(
        res,
        p + "1",
        v,
        "setup and both runs succeed, and after each run the schema holds exactly %s, all Delta"
        % ", ".join(spec["tables"]),
        out["setup_exit_code"] == 0
        and all(out[n]["exit_code"] == 0 for n in (1, 2))
        and all(sorted(tabs[n]) == spec["tables"] for n in (1, 2))
        and all(t.get("format") == "delta" for n in (1, 2) for t in tabs[n].values()),
        exit_codes=[out[n]["exit_code"] for n in (1, 2)],
        errors=[out[n]["errors"] for n in (1, 2)],
        tables=[sorted(tabs[n]) for n in (1, 2)],
    )
    for n in (1, 2):
        t = tabs[n].get("pilot_src")
        ok, d = src_matches(t, m1)
        if t and hsrc:
            hr = same_rows(t["rows"], hsrc["rows"])
            hj = same_rows(t["queries"]["joined"], hsrc["queries"]["joined"])
            hf = t["queries"]["frequencies"] == hsrc["queries"]["frequencies"]
            ok = ok and hr[0] and hj[0] and hf
            d.update({"vs_hive_rows": hr[1], "vs_hive_join": hj[1], "vs_hive_frequencies": hf})
        else:
            ok = False
        check(
            res,
            p + str(n + 1),
            v,
            "pilot_src after run %d equals measured Hive after one load and the model (rows "
            "with value bytes, count, all key counts, filter, join with records 1..%d)"
            % (n, spec["records_max"]),
            ok,
            **d,
        )
    hist = {}
    hok = True
    for name_t in spec["tables"]:
        t1, t2 = tabs[1].get(name_t) or {}, tabs[2].get(name_t) or {}
        want = 10 if name_t == "pilot_bigints" else one
        ok1, h1 = history_ok(t1, want)
        ok2, h2 = history_ok(t2, want)
        grew = len(h2) > len(h1)
        hok = hok and ok1 and ok2 and grew
        hist[name_t] = {"run1": h1, "run2": h2}
    check(
        res,
        p + "4",
        v,
        "Delta history: every version of every table holds no rows or exactly one load, run 2 "
        "wrote new versions and the newest still holds one load (no pile-up on rerun)",
        hok,
        **hist,
    )
    jok = {}
    for n in (1, 2):
        jok[n] = job_output_ok(out[n]["job_output"], caps[n], spec)
    check(
        res,
        p + "5",
        v,
        "the job's own output JSON agrees with the independent capture after both runs",
        all(x[0] for x in jok.values()),
        run1=jok[1][1],
        run2=jok[2][1],
    )
    sok, sd = True, {}
    n_shown = 7 if name == "scala_delta" else 4
    for n in (1, 2):
        shown = out[n]["shown"]
        t = tabs[n]
        ok, d = (
            (False, {})
            if not t.get("pilot_src")
            else shown_src_part(shown, {"tables": {"src": t["pilot_src"]}}, m1)
        )
        ok = ok and isinstance(shown, list) and len(shown) == n_shown
        if ok and n_shown == 7:
            rec, big, part = (
                t.get(x) or {} for x in ("pilot_records", "pilot_bigints", "pilot_part")
            )
            e4, d["pilot_records"] = shown_subset(
                shown[4], ["key", "value"], without_hex(rec), rec.get("count", 0)
            )
            e5, d["pilot_bigints"] = shown_subset(
                shown[5], ["id"], big.get("rows", []), big.get("count", 0)
            )
            e6, d["pilot_part"] = shown_subset(
                shown[6], ["value", "key"], without_hex(part), part.get("count", 0)
            )
            ok = e4 and e5 and e6
        sok = sok and ok
        sd["run%d" % n] = dict(d, tables_shown=len(shown) if isinstance(shown, list) else shown)
    check(
        res,
        p + "6",
        v,
        "each run prints %d tables, the same ones as the original (src, COUNT(*), filter, join%s), "
        "and they agree with the capture"
        % (n_shown, ", records, bigints, partitioned table" if n_shown == 7 else ""),
        sok,
        **sd,
    )
    if name != "scala_delta":
        return
    hr = hive1.get("hive_records") or {}
    bi = hive1.get("hive_bigints") or {}
    pt = hive1.get("hive_part_tbl") or {}
    ok7, d7, ok8, d8, ok9, d9 = True, {}, True, {}, True, {}
    for n in (1, 2):
        t = tabs[n]
        rec = t.get("pilot_records") or {}
        same, d = same_rows(rec.get("rows", []), hr.get("rows", []))
        ok7 = ok7 and same and rec.get("schema") == SRC_SCHEMA and bool(hr)
        d7["run%d" % n] = dict(d, count=rec.get("count"), schema=rec.get("schema"))
        big = t.get("pilot_bigints") or {}
        loc = big.get("location") or ""
        inside = loc.startswith("file:" + out["dir"] + os.sep)
        no_tmp = (
            "parquet_data" not in (out[n]["tmp_entries"] or [])
            if out["tmp_mode"] == "on"
            else not out[n]["real_tmp_parquet_data"]
        )
        ids = sorted(x[0] for x in big.get("rows", []))
        ok8 = ok8 and ids == sorted(x[0] for x in bi.get("rows", [])) == list(range(10))
        ok8 = ok8 and big.get("schema") == bi.get("schema") and inside and no_tmp
        d8["run%d" % n] = {
            "ids": ids,
            "location": loc,
            "inside_run_dir": inside,
            "no_tmp_parquet_data": no_tmp,
            "type": big.get("type"),
        }
        part = t.get("pilot_part") or {}
        same, d = same_rows(part.get("rows", []), pt.get("rows", []))
        ok9 = (
            ok9
            and same
            and bool(pt)
            and part.get("schema") == pt.get("schema")
            and part.get("partition_columns") == pt.get("partition_columns")
            and part.get("partitions") == pt.get("partitions")
        )
        d9["run%d" % n] = dict(
            d,
            schema=part.get("schema"),
            partition_columns=part.get("partition_columns"),
            partitions=len(part.get("partitions") or []),
            hive_partitions=len(pt.get("partitions") or []),
        )
    check(
        res,
        "SD7",
        v,
        "pilot_records equals measured Hive hive_records after both runs (500 rows, value bytes)",
        ok7,
        **d7,
    )
    check(
        res,
        "SD8",
        v,
        "pilot_bigints holds ids 0..9 like hive_bigints after both runs, its data lies inside "
        "the run directory and nothing is written to /tmp/parquet_data",
        ok8,
        **d8,
    )
    check(
        res,
        "SD9",
        v,
        "pilot_part equals measured Hive hive_part_tbl after both runs (rows with value bytes, "
        "value first, partitioned by key, the same 309 partitions)",
        ok9,
        **d9,
    )


def delta_info(res, name, spec, out, hive_out):
    v = name
    h2 = ((hive_out or {}).get(2, {}).get("capture") or {}).get("tables", {}).get("src") or {}
    d2 = ((out[2]["capture"] or {}).get("tables") or {}).get("pilot_src") or {}
    info(
        res,
        spec["prefix"] + "i",
        v,
        "after both runs Delta holds one load and Hive two (differs by design: Hive appends on "
        "rerun, the Delta version replaces)",
        delta_rows=d2.get("count"),
        hive_rows=h2.get("count"),
        hive_run2_exit_code=(hive_out or {}).get(2, {}).get("exit_code"),
        delta_run2_exit_code=out[2]["exit_code"],
    )


def delta_cross_check(res, delta_outs, rows):
    """Both Delta versions end with the same pilot_src, and their joins differ only by key 100."""

    def src(name):
        cap = delta_outs[name][2]["capture"] or {}
        return (cap.get("tables") or {}).get("pilot_src")

    s, j = src("scala_delta"), src("java_delta")
    if not s or not j:
        check(res, "XD", "both", "Scala and Java Delta pilot_src after run 2", False)
        return
    a, b = M.multiset_diff(s["rows"], j["rows"])
    jd_a, jd_b = M.multiset_diff(s["queries"]["joined"], j["queries"]["joined"])
    k100 = [v.decode() for k, v in rows if k == 100]
    want = [((100, "val_100", 100, k100[0]), len(k100))] if k100 else []
    check(
        res,
        "XD",
        "both",
        "after run 2 the Scala and Java Delta pilot_src are equal, and their joins differ only "
        "by the key 100 rows (both keep the original records ranges)",
        not a and not b and not jd_b and sorted(jd_a) == sorted(want),
        join_rows=[len(s["queries"]["joined"]), len(j["queries"]["joined"])],
        only_scala_join=jd_a,
        only_java_join=jd_b,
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
    ap.add_argument("--scala-delta-src", help="SparkHiveDeltaExample.scala (run as a black box)")
    ap.add_argument("--java-delta-src", help="JavaSparkHiveDeltaExample.java (black box)")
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
    delta_outs = {}
    for name, src in (("scala_delta", a.scala_delta_src), ("java_delta", a.java_delta_src)):
        if not src:
            continue
        spec = DELTA_VARIANTS[name]
        if "PILOT_DELTA_JARS" not in os.environ:
            raise SystemExit("--%s-src needs PILOT_DELTA_JARS" % name.replace("_", "-"))
        builds[name] = b = build(
            r, name, os.path.abspath(src), os.environ["PILOT_DELTA_JARS"].split(",")
        )
        check(
            results,
            "B" + spec["prefix"],
            name,
            "%s source compiles against the PySpark and Delta jars and packages as a jar" % name,
            b["jar"] is not None,
            compile_exit_code=b["compile_exit_code"],
            seconds=b["compile_seconds"],
            source_sha256=b["source_sha256"],
            classes=b["classes"],
        )
        if not b["jar"]:
            continue
        delta_outs[name] = o = run_delta_example(r, name, spec, b["jar"], kv1, mode, capture)
        rm = spec["records_max"]
        m1 = M.expected_src(rows, 1, rm)
        delta_checks(results, name, spec, o, outs.get(spec["hive"]), m1, rows)
        delta_info(results, name, spec, o, outs.get(spec["hive"]))
    if len(delta_outs) == 2:
        delta_cross_check(results, delta_outs, rows)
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
    for name, o in delta_outs.items():
        out[name] = {k: v for k, v in o.items() if k not in (1, 2)}
        for n in (1, 2):
            out[name][str(n)] = {
                k: v for k, v in o[n].items() if k not in ("capture", "job_output", "shown")
            }
    with open(os.path.join(w, "results.json"), "w") as f:
        json.dump(out, f, indent=1)
    with open(os.path.join(w, "jvm_examples.log"), "w") as f:
        f.write("\n".join(LOG) + "\n")
    log("overall=%s failed=%s" % (out["overall"], failed))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
