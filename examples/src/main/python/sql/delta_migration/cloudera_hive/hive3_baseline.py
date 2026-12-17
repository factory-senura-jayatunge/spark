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

"""Measure the SQL of hive.py on Apache Hive 3.1.3 with Cloudera CDP 7 like defaults.

Cloudera-like, not Cloudera: Apache Hive 3.1.3 on Apache Hadoop 3.1.4 with local MapReduce, a
local Derby metastore and the local filesystem. Cloudera's own patches, Ranger and Tez/LLAP are
not covered.

The SQL of hive.py runs twice through HiveServer2 and beeline, once per run of hive.py, for each
variant below. Each variant gets a fresh metastore, warehouse and HiveServer2.

- cdp_literal: CDP 7 defaults, and the CREATE TABLE of hive.py without "USING hive", which HiveQL
  does not accept.
- cdp_textfile: CDP 7 defaults, and CREATE TABLE ... STORED AS TEXTFILE, the table format Spark
  creates for "USING hive".
- apache_literal: Apache Hive 3.1.3 defaults (no CDP settings), the same SQL as cdp_literal.

Hive 3.1.3 listens on every interface even when hive.server2.thrift.bind.host is set, so this
script must run in a network namespace whose only interface is loopback, for example
"unshare -rn python3 hive3_baseline.py ...". It refuses to start HiveServer2 otherwise.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from xml.sax.saxutils import escape

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "reconcile"))

import hive_model  # noqa: E402

sys.path.insert(0, HERE)
import hive3_record  # noqa: E402

OUTPUTS = ("rows", "rows_hex", "count", "frequencies", "filtered", "printed", "joined")

# CDP 7 defaults for managed tables and transactions, with the Cloudera pages that state them
# listed in README.md.
CDP_DEFAULTS = [
    ("hive.support.concurrency", "true"),
    ("hive.txn.manager", "org.apache.hadoop.hive.ql.lockmgr.DbTxnManager"),
    ("hive.strict.managed.tables", "true"),
    ("hive.create.as.insert.only", "true"),
    ("metastore.create.as.acid", "true"),
    ("hive.default.fileformat.managed", "ORC"),
]

DDL = {
    "cdp_literal": "CREATE TABLE IF NOT EXISTS src (key INT, value STRING)",
    "cdp_textfile": "CREATE TABLE IF NOT EXISTS src (key INT, value STRING) STORED AS TEXTFILE",
    "apache_literal": "CREATE TABLE IF NOT EXISTS src (key INT, value STRING)",
}
VARIANTS = tuple(DDL)

# records in hive.py is a temp view of (i, "val_" + i) for i in 1..100. HiveQL builds the same
# rows without writing a table.
RECORDS_SQL = (
    "SELECT pos + 1 AS key, concat('val_', pos + 1) AS value "
    "FROM (SELECT posexplode(split(space(99), ' ')) AS (pos, x)) t"
)

QUERIES = [
    ("rows", "SELECT key, value, hex(value) FROM src"),
    ("count", "SELECT COUNT(*) FROM src"),
    ("frequencies", "SELECT key, COUNT(*) FROM src GROUP BY key"),
    ("filtered", "SELECT key, value FROM src WHERE key < 10 ORDER BY key"),
    (
        "joined",
        "SELECT r.key, r.value, s.key, s.value FROM (%s) r JOIN src s ON r.key = s.key"
        % RECORDS_SQL,
    ),
]

# beeline can print padding before "Error:" on the same line.
LOAD_ERROR = re.compile(r"Error: .*$", re.M)


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def site_xml(props):
    body = "".join(
        "  <property><name>%s</name><value>%s</value></property>\n" % (escape(k), escape(v))
        for k, v in props
    )
    return '<?xml version="1.0"?>\n<configuration>\n' + body + "</configuration>\n"


def write_conf(work, port, cdp):
    conf = os.path.join(work, "conf")
    os.makedirs(conf)

    def w(*p):
        return os.path.join(work, *p)

    core = [("fs.defaultFS", "file:///"), ("hadoop.tmp.dir", w("hadoop-tmp"))]
    mapred = [("mapreduce.framework.name", "local")]
    hive = [
        (
            "javax.jdo.option.ConnectionURL",
            "jdbc:derby:;databaseName=%s;create=true" % w("metastore_db"),
        ),
        ("javax.jdo.option.ConnectionDriverName", "org.apache.derby.jdbc.EmbeddedDriver"),
        ("hive.metastore.uris", ""),
        ("hive.metastore.warehouse.dir", "file://" + w("warehouse")),
        ("hive.metastore.warehouse.external.dir", "file://" + w("warehouse-external")),
        ("hive.exec.scratchdir", w("scratch")),
        ("hive.exec.local.scratchdir", w("local-scratch")),
        ("hive.downloaded.resources.dir", w("resources")),
        ("hive.querylog.location", w("querylog")),
        ("hive.server2.logging.operation.log.location", w("operation-logs")),
        ("hive.server2.thrift.bind.host", "127.0.0.1"),
        ("hive.server2.thrift.port", str(port)),
        # 0 turns the HiveServer2 web UI off, so no second port is opened.
        ("hive.server2.webui.port", "0"),
        ("hive.server2.enable.doAs", "false"),
        ("hive.execution.engine", "mr"),
        ("hive.metastore.event.db.notification.api.auth", "false"),
        ("hive.compactor.initiator.on", "false"),
        ("hive.compactor.worker.threads", "0"),
    ] + (CDP_DEFAULTS if cdp else [])
    for name, props in (
        ("core-site.xml", core),
        ("mapred-site.xml", mapred),
        ("hive-site.xml", hive),
    ):
        with open(os.path.join(conf, name), "w") as f:
            f.write(site_xml(props))
    return conf


def loopback_only():
    names = sorted(n for _, n in socket.if_nameindex())
    return names == ["lo"], names


def bring_up_loopback():
    subprocess.run(["ip", "link", "set", "lo", "up"], check=False)


def port_open(port):
    s = socket.socket()
    s.settimeout(1)
    try:
        return s.connect_ex(("127.0.0.1", port)) == 0
    finally:
        s.close()


def listening_sockets():
    out = subprocess.run(["ss", "-ltnH"], capture_output=True, text=True).stdout
    return sorted(line.split()[3] for line in out.splitlines() if line.strip())


# beeline --outputformat=tsv2 prints NULL as "NULL". kv1.txt has no NULL key or value and no
# value that reads "NULL", so the mapping below is exact for it.
def cell(s, as_int=False):
    if s == "NULL":
        return None
    return int(s) if as_int else s


def parse_sections(text):
    """Split beeline tsv2 output on the '#<name>' marker rows the SQL prints."""
    sections, cur = {}, None
    for line in text.splitlines():
        if line.startswith("#") and "\t" not in line:
            cur = line[1:]
            sections[cur] = []
        elif cur is not None and line != "":
            sections[cur].append(line.split("\t"))
    return sections


def outputs_from_sections(sec):
    rows = [[cell(r[0], True), cell(r[1])] for r in sec["rows"]]
    filtered = [[cell(r[0], True), cell(r[1])] for r in sec["filtered"]]
    freq = sorted(
        ([cell(r[0], True), int(r[1])] for r in sec["frequencies"]),
        key=lambda kv: (kv[0] is not None, kv[0] or 0),
    )
    return {
        "rows": rows,
        "rows_hex": [[cell(r[0], True), cell(r[2])] for r in sec["rows"]],
        "count": int(sec["count"][0][0]),
        "frequencies": freq,
        "filtered": filtered,
        "printed": ["Key: %d, Value: %s" % (k, v) for k, v in filtered],
        "joined": [
            [cell(r[0], True), cell(r[1]), cell(r[2], True), cell(r[3])] for r in sec["joined"]
        ],
    }


def run_sql(path, kv1, ddl):
    lines = [ddl + ";", "LOAD DATA LOCAL INPATH '%s' INTO TABLE src;" % kv1]
    for name, q in QUERIES:
        lines += ["SELECT '#%s';" % name, q + ";"]
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")


def counts_sql(path):
    with open(path, "w") as f:
        f.write("SELECT '#count';\nSELECT COUNT(*) FROM src;\n")


def meta_sql(path):
    names = [k for k, _ in CDP_DEFAULTS] + ["hive.default.fileformat", "hive.execution.engine"]
    with open(path, "w") as f:
        f.write("".join("SET %s;\n" % n for n in names))
        f.write("SELECT '#describe';\nDESCRIBE FORMATTED src;\n")


def table_props(text):
    """Pick the table facts that matter here out of DESCRIBE FORMATTED output."""
    want = ("Table Type:", "SerDe Library:", "InputFormat:", "OutputFormat:")
    props = {}
    for line in text.splitlines():
        cells = [c.strip() for c in line.split("\t")]
        if cells and cells[0] in want:
            props[cells[0].rstrip(":")] = cells[1]
        elif (
            len(cells) >= 2
            and cells[0] == ""
            and cells[1]
            in (
                "transactional",
                "transactional_properties",
            )
        ):
            props[cells[1]] = cells[2] if len(cells) > 2 else ""
    return props


def set_values(text):
    vals = {}
    for line in text.splitlines():
        m = re.match(r"^([\w.]+)=(.*)$", line)
        if m:
            vals[m.group(1)] = m.group(2)
    return vals


def listing(root):
    out = []
    for d, _, files in os.walk(root):
        for n in files:
            p = os.path.join(d, n)
            rel = os.path.relpath(p, root)
            out.append([rel, os.path.getsize(p), sha256(p)])
    return sorted(out)


class Hive3:
    def __init__(self, engine, work, log):
        self.engine, self.work, self.log = engine, work, log
        self.port = 10000
        self.proc = None
        home = os.path.join(work, "home")
        os.makedirs(home, exist_ok=True)
        e = dict(os.environ)
        e.update(
            JAVA_HOME=os.path.join(engine, "jdk"),
            HADOOP_HOME=os.path.join(engine, "hadoop"),
            HIVE_HOME=os.path.join(engine, "hive"),
            HADOOP_CONF_DIR=os.path.join(work, "conf"),
            HIVE_CONF_DIR=os.path.join(work, "conf"),
            HADOOP_HEAPSIZE="1024",
            HADOOP_CLIENT_OPTS="-Duser.home=" + home,
            HOME=home,
        )
        e["PATH"] = os.pathsep.join(
            [os.path.join(e[k], "bin") for k in ("JAVA_HOME", "HADOOP_HOME", "HIVE_HOME")]
            + [e.get("PATH", "")]
        )
        self.env = e

    def cmd(self, name, argv, timeout):
        out = os.path.join(self.work, name + ".out")
        err = os.path.join(self.work, name + ".err")
        t0 = time.time()
        with open(out, "w") as fo, open(err, "w") as fe:
            p = subprocess.run(
                argv, cwd=self.work, env=self.env, stdout=fo, stderr=fe, timeout=timeout
            )
        secs = round(time.time() - t0, 1)
        self.log("%s exit=%d seconds=%s" % (name, p.returncode, secs))
        with open(out) as f:
            text = f.read()
        with open(err) as f:
            errors = LOAD_ERROR.findall(f.read())
        return {"name": name, "exit_code": p.returncode, "seconds": secs, "errors": errors}, text

    def init_schema(self):
        return self.cmd("schematool", ["schematool", "-dbType", "derby", "-initSchema"], 600)[0]

    def start(self, timeout=300):
        log = open(os.path.join(self.work, "hiveserver2.log"), "w")
        self.proc = subprocess.Popen(
            ["hive", "--service", "hiveserver2"],
            cwd=self.work,
            env=self.env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        t0 = time.time()
        while time.time() - t0 < timeout:
            if port_open(self.port):
                self.log("hiveserver2 listening after %.0fs" % (time.time() - t0))
                return True
            if self.proc.poll() is not None:
                break
            time.sleep(2)
        self.log("hiveserver2 did not start")
        return False

    def beeline(self, name, sql_file, timeout=900):
        url = "jdbc:hive2://127.0.0.1:%d/default" % self.port
        argv = [
            "beeline",
            "-u",
            url,
            "-n",
            "pilot",
            "--outputformat=tsv2",
            "--showHeader=false",
            "--silent=true",
            "-f",
            sql_file,
        ]
        return self.cmd(name, argv, timeout)

    def stop(self):
        if self.proc is None:
            return None
        for sig in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(self.proc.pid, sig)
            except ProcessLookupError:
                break
            try:
                self.proc.wait(timeout=30)
                break
            except subprocess.TimeoutExpired:
                continue
        time.sleep(1)
        return not port_open(self.port)


def run_variant(engine, root, variant, kv1, log):
    work = os.path.join(root, variant)
    os.makedirs(work)
    write_conf(work, 10000, cdp=variant.startswith("cdp"))
    kv1_copy = os.path.join(work, "kv1.txt")
    shutil.copyfile(kv1, kv1_copy)
    h = Hive3(engine, work, lambda m: log("[%s] %s" % (variant, m)))
    res = {"variant": variant, "ddl": DDL[variant], "cdp_defaults": variant.startswith("cdp")}
    res["schematool"] = h.init_schema()
    sql = os.path.join(work, "hive_py.sql")
    run_sql(sql, kv1_copy, DDL[variant])
    try:
        if not h.start():
            res["started"] = False
            return res
        res["started"] = True
        res["listening"] = listening_sockets()
        if variant == "cdp_literal":
            probe = os.path.join(work, "using_hive.sql")
            with open(probe, "w") as f:
                f.write("CREATE TABLE probe_using (key INT, value STRING) USING hive;\n")
            res["using_hive_probe"] = h.beeline("using_hive_probe", probe)[0]
        res["runs"] = []
        for n in (1, 2):
            step, text = h.beeline("run%d" % n, sql)
            sec = parse_sections(text)
            if step["exit_code"] == 0:
                step["outputs"] = outputs_from_sections(sec)
            step["files_after"] = listing(os.path.join(work, "warehouse"))
            res["runs"].append(step)
        cnt = os.path.join(work, "count.sql")
        counts_sql(cnt)
        step, text = h.beeline("count_after", cnt)
        sec = parse_sections(text)
        step["count"] = int(sec["count"][0][0]) if sec.get("count") else None
        res["count_after"] = step
        meta = os.path.join(work, "meta.sql")
        meta_sql(meta)
        step, text = h.beeline("meta", meta)
        res["meta"] = step
        res["settings"] = set_values(text)
        res["table"] = table_props(text)
    finally:
        res["stopped"] = h.stop()
        log("[%s] hiveserver2 stopped=%s" % (variant, res["stopped"]))
    return res


def model_outputs(kv1, loads, scratch):
    wh = hive_model.Warehouse(scratch)
    for _ in range(loads):
        out, meta = hive_model.run_workload(wh, kv1)
    return out, meta


def multiset(a, b, limit=10):
    from collections import Counter

    k = lambda x: tuple(x) if isinstance(x, list) else x  # noqa: E731
    ca, cb = Counter(map(k, a)), Counter(map(k, b))
    return {
        "equal": ca == cb,
        "a_len": len(a),
        "b_len": len(b),
        "only_in_a": [
            [list(x) if isinstance(x, tuple) else x, n]
            for x, n in sorted((ca - cb).items(), key=repr)[:limit]
        ],
        "only_in_b": [
            [list(x) if isinstance(x, tuple) else x, n]
            for x, n in sorted((cb - ca).items(), key=repr)[:limit]
        ],
    }


def compare(a, b):
    out = {}
    for k in OUTPUTS:
        if k not in a or k not in b:
            continue
        if k == "count":
            out[k] = {"equal": a[k] == b[k], "a": a[k], "b": b[k]}
        elif k in ("filtered", "printed"):
            # ORDER BY key leaves the order of rows with equal keys open, so only the key
            # order and the multiset are compared.
            m = multiset(a[k], b[k])
            if k == "filtered":
                m["equal"] = m["equal"] and [r[0] for r in a[k]] == [r[0] for r in b[k]]
            out[k] = m
        else:
            out[k] = multiset(a[k], b[k])
    out["all_equal"] = all(v["equal"] for v in out.values())
    return out


def summary(o):
    return {
        "rows": len(o["rows"]),
        "count": o["count"],
        "distinct_keys": len(o["frequencies"]),
        "filtered": len(o["filtered"]),
        "joined": len(o["joined"]),
    }


def data_dirs(files):
    """Top-level entries of the table folder that hold data (hidden .crc files left out)."""
    out = set()
    for path, _, _ in files:
        parts = path.split("/")
        if parts[0] == "src" and len(parts) > 1 and not parts[-1].startswith("."):
            out.add(parts[1])
    return sorted(out)


class Checks:
    def __init__(self):
        self.items = []

    def add(self, cid, variant, desc, ok, **details):
        self.items.append(
            {
                "id": cid,
                "variant": variant,
                "check": desc,
                "result": "PASS" if ok else "FAIL",
                "details": details,
            }
        )

    def info(self, cid, variant, desc, **details):
        self.items.append(
            {"id": cid, "variant": variant, "check": desc, "result": "INFO", "details": details}
        )


def evaluate(results, model1, model2, spark, delta):
    c = Checks()
    v = {r["variant"]: r for r in results["variants"]}
    for name, r in v.items():
        ran = r.get("started") and r.get("stopped") and r["schematool"]["exit_code"] == 0
        c.add(
            "S0",
            name,
            "HiveServer2 started on loopback only, ran, and was stopped",
            bool(ran and r.get("listening") is not None and results["loopback_only"]),
            listening=r.get("listening"),
            stopped=r.get("stopped"),
        )
        if name.startswith("cdp"):
            want = dict(CDP_DEFAULTS)
            got = {k: r.get("settings", {}).get(k) for k in want}
            c.add("S1", name, "the session runs with the CDP 7 defaults", got == want, got=got)

    a = v.get("cdp_literal")
    if a:
        p = a.get("using_hive_probe", {})
        c.add(
            "A0",
            "cdp_literal",
            "HiveQL rejects hive.py's CREATE TABLE as written (USING hive), so the harness drops "
            "USING hive",
            p.get("exit_code", 0) != 0 and bool(p.get("errors")),
            exit_code=p.get("exit_code"),
            errors=p.get("errors"),
        )
        t = a.get("table", {})
        c.add(
            "A1",
            "cdp_literal",
            "CREATE TABLE makes a managed, full ACID ORC table",
            t.get("Table Type") == "MANAGED_TABLE"
            and t.get("transactional") == "true"
            and t.get("transactional_properties") == "default"
            and t.get("InputFormat", "").endswith("OrcInputFormat"),
            table=t,
        )
        runs = a.get("runs", [])
        refused = [
            r["exit_code"] != 0 and any("does not match the file format" in e for e in r["errors"])
            for r in runs
        ]
        c.add(
            "A2",
            "cdp_literal",
            "LOAD DATA of kv1.txt is refused on both runs (file format does not match the "
            "table), so hive.py fails at its LOAD DATA line",
            len(runs) == 2 and all(refused),
            exit_codes=[r["exit_code"] for r in runs],
            errors=[r["errors"] for r in runs],
        )
        count = a.get("count_after", {}).get("count")
        files = runs[-1]["files_after"] if runs else []
        c.add(
            "A3",
            "cdp_literal",
            "the table stays empty after both failed runs",
            bool(runs) and count == 0 and not data_dirs(files),
            count=count,
            table_files=data_dirs(files),
        )

    for name, tag, props in (
        ("cdp_textfile", "B", ("MANAGED_TABLE", "true", "insert_only")),
        ("apache_literal", "C", ("MANAGED_TABLE", None, None)),
    ):
        r = v.get(name)
        if not r:
            continue
        t = r.get("table", {})
        kind = "an insert-only ACID text table" if props[1] else "a plain (non-ACID) text table"
        c.add(
            tag + "1",
            name,
            "CREATE TABLE makes a managed table, " + kind,
            t.get("Table Type") == props[0]
            and t.get("transactional") == props[1]
            and t.get("transactional_properties") == props[2]
            and t.get("InputFormat", "").endswith("TextInputFormat"),
            table=t,
        )
        runs = r.get("runs", [])
        ok_runs = len(runs) == 2 and all(x["exit_code"] == 0 for x in runs)
        c.add(
            tag + "2",
            name,
            "both runs of the hive.py SQL succeed",
            ok_runs,
            exit_codes=[x["exit_code"] for x in runs],
        )
        if not ok_runs:
            continue
        o1, o2 = runs[0]["outputs"], runs[1]["outputs"]
        cmp1, cmp2 = compare(model1, o1), compare(model2, o2)
        c.add(
            tag + "3",
            name,
            "run 1 equals the model after one load (%d rows)" % len(model1["rows"]),
            cmp1["all_equal"],
            compare=cmp1,
            measured=summary(o1),
        )
        doubled = all(
            n2 == 2 * n1 for (_, n1), (_, n2) in zip(o1["frequencies"], o2["frequencies"])
        )
        c.add(
            tag + "4",
            name,
            "run 2 piles up: equals the model after two loads (%d rows), "
            "every key count doubled" % len(model2["rows"]),
            cmp2["all_equal"] and doubled and len(o1["frequencies"]) == len(o2["frequencies"]),
            compare=cmp2,
            measured=summary(o2),
        )
        c.info(
            tag + "5",
            name,
            "table files after each run",
            run1=data_dirs(runs[0]["files_after"]),
            run2=data_dirs(runs[1]["files_after"]),
        )
        if spark:
            s1, s2 = compare(spark[0], o1), compare(spark[1], o2)
            c.add(
                tag + "6",
                name,
                "equals measured Spark built-in Hive 2.3 after run 1 and " "after run 2",
                s1["all_equal"] and s2["all_equal"],
                run1=s1,
                run2=s2,
            )
        if delta:
            d1, d2 = compare(delta, o1), compare(delta, o2)
            c.add(
                tag + "7",
                name,
                "measured Delta (after its run 2) equals Hive 3 after one "
                "load and differs after two loads (Hive appends, Delta replaces)",
                d1["all_equal"] and not d2["all_equal"],
                after_run1=d1,
                after_run2={k: x["equal"] for k, x in d2.items() if k != "all_equal"},
            )
    return c.items


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "--engine",
        required=True,
        help="folder with jdk/, hadoop/ and hive/ (Java 8, Hadoop 3.1.4, Hive 3.1.3)",
    )
    ap.add_argument("--workdir", required=True, help="must not exist yet")
    ap.add_argument("--kv1", required=True)
    ap.add_argument("--hive-py", required=True, help="pinned hive.py, checked by sha256")
    ap.add_argument("--variants", default=",".join(VARIANTS))
    ap.add_argument(
        "--spark-hive-captures",
        nargs=2,
        metavar=("RUN1", "RUN2"),
        help="Spark built-in Hive captures from engine_reconcile.py (kv1)",
    )
    ap.add_argument("--delta-capture", help="Delta capture after run 2 from engine_reconcile.py")
    ap.add_argument("--record", help="also write the measured outputs to this JSON file")
    a = ap.parse_args(argv)
    if os.path.exists(a.workdir):
        sys.exit("refusing: workdir %s already exists" % a.workdir)
    os.makedirs(a.workdir)
    lines = []

    def log(msg):
        line = "%s %s" % (now(), msg)
        lines.append(line)
        print(line, flush=True)

    bring_up_loopback()
    lo_only, ifaces = loopback_only()
    results = {
        "started_utc": now(),
        "label": "Cloudera-like, not Cloudera",
        "loopback_only": lo_only,
        "interfaces": ifaces,
        "variants": [],
    }
    pins = {"hive.py": sha256(a.hive_py), "kv1.txt": sha256(a.kv1)}
    results["pinned_before"] = pins
    if not lo_only:
        log("refusing: interfaces %s, run inside 'unshare -rn'" % ifaces)
        return 2
    java = subprocess.run(
        [os.path.join(a.engine, "jdk", "bin", "java"), "-version"], capture_output=True, text=True
    ).stderr.splitlines()
    results["java_version"] = java[:1]
    for variant in a.variants.split(","):
        results["variants"].append(run_variant(a.engine, a.workdir, variant, a.kv1, log))
    with open(os.path.join(a.workdir, "measured.json"), "w") as f:
        json.dump(results, f, indent=1)
    m1, _ = model_outputs(a.kv1, 1, os.path.join(a.workdir, "model1"))
    m2, _ = model_outputs(a.kv1, 2, os.path.join(a.workdir, "model2"))
    load = lambda p: json.load(open(p))  # noqa: E731
    spark = [load(p) for p in a.spark_hive_captures] if a.spark_hive_captures else None
    delta = load(a.delta_capture) if a.delta_capture else None
    results["inputs"] = {
        "spark_hive_captures": a.spark_hive_captures,
        "delta_capture": a.delta_capture,
    }
    results["checks"] = evaluate(results, m1, m2, spark, delta)
    results["pinned_after"] = {"hive.py": sha256(a.hive_py), "kv1.txt": sha256(a.kv1)}
    results["checks"].append(
        {
            "id": "K0",
            "variant": "-",
            "check": "hive.py and kv1.txt unchanged by the run",
            "result": "PASS" if results["pinned_after"] == pins else "FAIL",
            "details": pins,
        }
    )
    failed = [x["id"] + ":" + x["variant"] for x in results["checks"] if x["result"] == "FAIL"]
    results["failed"] = failed
    results["overall"] = "PASS" if not failed else "FAIL"
    results["finished_utc"] = now()
    for x in results["checks"]:
        log("%s [%s] %s: %s" % (x["id"], x["variant"], x["check"], x["result"]))
    log("overall=%s failed=%s" % (results["overall"], failed))
    if a.record:
        rec = {
            "label": results["label"],
            "java_version": results["java_version"],
            "kv1_sha256": pins["kv1.txt"],
            "variants": {
                r["variant"]: {
                    "ddl": r["ddl"],
                    "table": r.get("table"),
                    "exit_codes": [x["exit_code"] for x in r.get("runs", [])],
                    "errors": [x["errors"] for x in r.get("runs", [])],
                    "runs": [
                        hive3_record.fingerprint(x["outputs"])
                        for x in r.get("runs", [])
                        if x.get("outputs")
                    ],
                }
                for r in results["variants"]
            },
        }
        with open(a.record, "w") as f:
            json.dump(rec, f, sort_keys=True, indent=1)
            f.write("\n")
    with open(os.path.join(a.workdir, "results.json"), "w") as f:
        json.dump(results, f, indent=1)
    with open(os.path.join(a.workdir, "hive3_baseline.log"), "w") as f:
        f.write("\n".join(lines) + "\n")
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
