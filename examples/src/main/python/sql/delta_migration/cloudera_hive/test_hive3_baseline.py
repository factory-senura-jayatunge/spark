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

"""Tests for the Hive 3 baseline that need no Java 8, Hadoop or Hive 3."""

import copy
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import compare_recorded  # noqa: E402
import hive3_baseline  # noqa: E402
import hive3_record  # noqa: E402

KV1 = os.path.join(HERE, "..", "..", "..", "..", "resources", "kv1.txt")


def model(loads):
    with tempfile.TemporaryDirectory() as d:
        return hive3_baseline.model_outputs(KV1, loads, os.path.join(d, "wh"))[0]


def beeline_text(o):
    """What beeline --outputformat=tsv2 --showHeader=false prints for the harness SQL."""
    out = ["#rows"] + ["%d\t%s\t%s" % (k, v, h) for (k, v), (_, h) in zip(o["rows"], o["rows_hex"])]
    out += ["#count", str(o["count"])]
    out += ["#frequencies"] + ["%d\t%d" % (k, n) for k, n in o["frequencies"]]
    out += ["#filtered"] + ["%d\t%s" % (k, v) for k, v in o["filtered"]]
    out += ["#joined"] + ["\t".join(str(x) for x in r) for r in o["joined"]]
    return "\n".join(out) + "\n"


class ParseTest(unittest.TestCase):
    def test_beeline_output_round_trips_to_the_model(self):
        m = model(1)
        parsed = hive3_baseline.outputs_from_sections(
            hive3_baseline.parse_sections(beeline_text(m))
        )
        cmp = hive3_baseline.compare(m, parsed)
        self.assertTrue(cmp["all_equal"], cmp)
        self.assertEqual((parsed["count"], len(parsed["frequencies"])), (500, 309))

    def test_describe_and_set_output(self):
        text = (
            "hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager\n"
            "#describe\n"
            "Table Type:         \tMANAGED_TABLE       \tNULL\n"
            "\ttransactional       \ttrue                \n"
            "\ttransactional_properties\tinsert_only         \n"
            "InputFormat:        \torg.apache.hadoop.mapred.TextInputFormat\tNULL\n"
        )
        self.assertEqual(
            hive3_baseline.table_props(text),
            {
                "Table Type": "MANAGED_TABLE",
                "transactional": "true",
                "transactional_properties": "insert_only",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
            },
        )
        self.assertEqual(
            hive3_baseline.set_values(text)["hive.txn.manager"],
            "org.apache.hadoop.hive.ql.lockmgr.DbTxnManager",
        )

    def test_error_line_after_padding(self):
        err = "null      nullError: Error while compiling statement: FAILED: x\n"
        self.assertEqual(
            hive3_baseline.LOAD_ERROR.findall(err),
            ["Error: Error while compiling statement: FAILED: x"],
        )


class RecordedTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(compare_recorded.RECORDED) as f:
            cls.rec = json.load(f)
        cls.m1, cls.m2 = model(1), model(2)

    def test_recorded_hive3_equals_the_model(self):
        f1, f2 = hive3_record.fingerprint(self.m1), hive3_record.fingerprint(self.m2)
        for name in ("cdp_textfile", "apache_literal"):
            runs = self.rec["variants"][name]["runs"]
            self.assertEqual(hive3_record.differences(f1, runs[0]), [], name)
            self.assertEqual(hive3_record.differences(f2, runs[1]), [], name)
        self.assertEqual(self.rec["kv1_sha256"], hive_model_sha(KV1))

    def test_compare_passes_on_model_captures(self):
        checks = compare_recorded.evaluate(self.rec, self.m1, self.m2, self.m1)
        self.assertEqual([c["id"] for c in checks if c["result"] != "PASS"], [])

    def test_compare_catches_a_changed_row(self):
        spark2 = copy.deepcopy(self.m2)
        spark2["rows"][0][1] = "val_changed"
        checks = compare_recorded.evaluate(self.rec, self.m1, spark2, self.m1)
        failed = [c["id"] for c in checks if c["result"] != "PASS"]
        self.assertEqual(failed, ["R1", "R2"])

    def test_compare_catches_delta_that_appends(self):
        checks = compare_recorded.evaluate(self.rec, self.m1, self.m2, self.m2)
        failed = [c["id"] for c in checks if c["result"] != "PASS"]
        self.assertEqual(failed, ["R1d", "R2d"])


def hive_model_sha(path):
    import hashlib

    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


if __name__ == "__main__":
    unittest.main()
