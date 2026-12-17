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

"""Compare Spark built-in Hive and Delta captures with the recorded Hive 3 baseline.

Needs no Java 8, Hadoop or Hive 3. The captures come from engine_reconcile.py (kv1 fixture):
kv1/hive_capture_run1.json, kv1/hive_capture_run2.json and kv1/delta_capture_run2.json.
"""

import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import hive3_record  # noqa: E402

RECORDED = os.path.join(HERE, "hive3_kv1_recorded.json")


def load(path):
    with open(path) as f:
        return json.load(f)


def evaluate(rec, spark1, spark2, delta2):
    checks = []

    def add(cid, desc, ok, **details):
        checks.append(
            {"id": cid, "check": desc, "result": "PASS" if ok else "FAIL", "details": details}
        )

    s1, s2 = hive3_record.fingerprint(spark1), hive3_record.fingerprint(spark2)
    d2 = hive3_record.fingerprint(delta2)
    lit = rec["variants"]["cdp_literal"]
    add(
        "R0",
        "recorded: on CDP-like Hive 3 the literal CREATE TABLE gives a full ACID ORC "
        "table and LOAD DATA of kv1.txt fails on both runs",
        lit["table"].get("transactional_properties") == "default"
        and all(c != 0 for c in lit["exit_codes"])
        and len(lit["exit_codes"]) == 2,
        table=lit["table"],
        exit_codes=lit["exit_codes"],
    )
    for cid, name in (("R1", "cdp_textfile"), ("R2", "apache_literal")):
        v = rec["variants"][name]
        h1, h2 = v["runs"][0], v["runs"][1]
        diff1, diff2 = hive3_record.differences(h1, s1), hive3_record.differences(h2, s2)
        add(
            cid,
            "Spark built-in Hive equals recorded Hive 3 (%s) after run 1 (%d rows) and "
            "after run 2 (%d rows)" % (name, h1["rows"], h2["rows"]),
            not diff1 and not diff2,
            run1_differs=diff1,
            run2_differs=diff2,
        )
        dd1, dd2 = hive3_record.differences(h1, d2), hive3_record.differences(h2, d2)
        add(
            cid + "d",
            "Delta after its run 2 equals recorded Hive 3 (%s) after one load, and "
            "differs after two loads" % name,
            not dd1 and bool(dd2),
            vs_run1=dd1,
            vs_run2=dd2,
        )
    return checks


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--captures", required=True, help="engine_reconcile.py kv1 folder")
    ap.add_argument("--recorded", default=RECORDED)
    ap.add_argument("--out")
    a = ap.parse_args(argv)
    rec = load(a.recorded)
    cap = lambda n: load(os.path.join(a.captures, n))  # noqa: E731
    checks = evaluate(
        rec,
        cap("hive_capture_run1.json"),
        cap("hive_capture_run2.json"),
        cap("delta_capture_run2.json"),
    )
    failed = [c["id"] for c in checks if c["result"] != "PASS"]
    for c in checks:
        print("%-4s %-5s %s" % (c["id"], c["result"], c["check"]))
        if c["result"] != "PASS":
            print("     %s" % json.dumps(c["details"])[:2000])
    print("label:", rec["label"])
    print("overall:", "PASS" if not failed else "FAIL", "failed:", failed)
    if a.out:
        with open(a.out, "w") as f:
            json.dump(
                {"checks": checks, "failed": failed, "overall": "PASS" if not failed else "FAIL"},
                f,
                indent=1,
            )
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
