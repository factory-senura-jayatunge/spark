#!/usr/bin/env python3
"""Unit tests for the JVM example harness. No Spark or Java needed."""
import os
import sys
import unittest

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import jvm_examples as E  # noqa: E402
import jvm_model as M  # noqa: E402

KV1 = os.path.join(HERE, "..", "..", "..", "..", "resources", "kv1.txt")

SHOW = """+---+-------+
|key|  value|
+---+-------+
|238|val_238|
| 86| val_86|
+---+-------+
only showing top 2 rows
+--------+
|count(1)|
+--------+
|     500|
+--------+

noise line
+--------------------+
|               value|
+--------------------+
|Key: 0, Value: val_0|
+--------------------+
"""


class ModelTest(unittest.TestCase):
    def test_parse_kv1_rejects_malformed(self):
        self.assertEqual(M.parse_kv1(b"1\x01a\n2\x01b\n"), [(1, b"a"), (2, b"b")])
        for bad in (b"1\x01a", b"x\x01a\n", b"1\x01a\x01b\n", b"1a\n"):
            with self.assertRaises(ValueError):
                M.parse_kv1(bad)

    def test_expected_src_small(self):
        rows = M.parse_kv1(b"5\x01val_5\n12\x01val_12\n5\x01val_5\n100\x01val_100\n")
        m = M.expected_src(rows, 2, 99)
        self.assertEqual(m["count"], 8)
        self.assertEqual(m["frequencies"], [[5, 4], [12, 2], [100, 2]])
        self.assertEqual(m["filtered"], [[5, "val_5"]] * 4)
        self.assertEqual(m["printed"], ["Key: 5, Value: val_5"] * 4)
        self.assertEqual(len(m["joined"]), 6)
        self.assertEqual(len(M.expected_src(rows, 2, 100)["joined"]), 8)
        self.assertEqual(m["rows"][0], (5, "val_5", "76616C5F35"))

    @unittest.skipUnless(os.path.isfile(KV1), "kv1.txt not in this checkout")
    def test_kv1_figures(self):
        with open(KV1, "rb") as f:
            rows = M.parse_kv1(f.read())
        m100, m99 = M.expected_src(rows, 1, 100), M.expected_src(rows, 1, 99)
        self.assertEqual(
            (m100["count"], len(m100["frequencies"]), len(m100["filtered"])), (500, 309, 10)
        )
        self.assertEqual(len(m100["joined"]) - len(m99["joined"]), 2)

    def test_multiset_diff_counts_duplicates(self):
        a, b = M.multiset_diff([[1, "a"], [1, "a"]], [[1, "a"]])
        self.assertEqual((a, b), ([((1, "a"), 1)], []))


class ShowTest(unittest.TestCase):
    def test_parse_show_tables(self):
        t = M.parse_show_tables(SHOW)
        self.assertEqual(len(t), 3)
        self.assertEqual(t[0]["header"], ["key", "value"])
        self.assertEqual(t[0]["rows"], [["238", "val_238"], ["86", "val_86"]])
        self.assertTrue(t[0]["truncated"])
        self.assertEqual(t[1]["rows"], [["500"]])
        self.assertFalse(t[1]["truncated"])
        self.assertEqual(t[2]["rows"], [["Key: 0, Value: val_0"]])

    def test_unterminated_table(self):
        with self.assertRaises(ValueError):
            M.parse_show_tables("+-+\n|a|\n+-+\n|1|\n")

    def test_shown_subset(self):
        table = {"header": ["key"], "rows": [["1"], ["2"]], "truncated": False}
        self.assertFalse(E.shown_subset(table, ["key"], [[1], [2], [2]], 3)[0])
        self.assertTrue(E.shown_subset(table, ["key"], [[1], [2]], 2)[0])
        self.assertFalse(E.shown_subset(table, ["key"], [[1], [3]], 2)[0])
        self.assertFalse(E.shown_subset(table, ["id"], [[1], [2]], 2)[0])


class ErrorLineTest(unittest.TestCase):
    def test_error_lines(self):
        hits = [
            'Exception in thread "main" org.apache.spark.sql.catalyst.analysis.'
            "TableAlreadyExistsException: [TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table",
            "org.apache.spark.sql.AnalysisException: [X] y",
            "[DELTA_X] z",
        ]
        for h in hits:
            self.assertTrue(E.ERROR_LINE.match(h), h)
        self.assertFalse(E.ERROR_LINE.match("26/12/17 14:00:00 WARN Utils: Exception later"))


class SrcMatchTest(unittest.TestCase):
    def table(self, rows, records_max):
        m = M.expected_src(rows, 1, records_max)
        return {
            "schema": E.SRC_SCHEMA,
            "rows": [list(r) for r in m["rows"]],
            "queries": {
                "count": m["count"],
                "frequencies": m["frequencies"],
                "filtered": m["filtered"],
                "joined": m["joined"],
            },
        }

    def test_src_matches_and_detects_value_bytes(self):
        rows = M.parse_kv1(b"1\x01val_1\n3\x01val_3\n")
        m = M.expected_src(rows, 1, 100)
        t = self.table(rows, 100)
        self.assertTrue(E.src_matches(t, m)[0])
        t["rows"][0][2] = "00"
        self.assertFalse(E.src_matches(t, m)[0])

    def test_src_matches_detects_join_range(self):
        rows = M.parse_kv1(b"100\x01val_100\n")
        self.assertFalse(E.src_matches(self.table(rows, 99), M.expected_src(rows, 1, 100))[0])


class DeltaCheckTest(unittest.TestCase):
    def test_history_ok(self):
        def t(sizes):
            return {
                "history": [
                    {"version": i, "operation": "W", "rows_at_version": s}
                    for i, s in enumerate(sizes)
                ]
            }

        self.assertTrue(E.history_ok(t([0, 500, 500]), 500)[0])
        self.assertFalse(E.history_ok(t([0, 500, 1000]), 500)[0])
        self.assertFalse(E.history_ok(t([0, 500, 0]), 500)[0])
        self.assertFalse(E.history_ok({}, 500)[0])

    def test_without_hex_follows_schema_order(self):
        t = {"schema": "struct<value:string,key:int>", "rows": [["val_1", "76616C5F31", 1]]}
        self.assertEqual(E.without_hex(t), [["val_1", 1]])
        t = {"schema": "struct<id:bigint>", "rows": [[3]]}
        self.assertEqual(E.without_hex(t), [[3]])

    def test_job_output_ok(self):
        rows = M.parse_kv1(b"1\x01val_1\n3\x01val_3\n")
        m = M.expected_src(rows, 1, 100)
        src = SrcMatchTest.table(None, rows, 100)
        src["count"] = 2
        part = {
            "schema": "struct<value:string,key:int>",
            "rows": [["val_1", "76616C5F31", 1], ["val_3", "76616C5F33", 3]],
            "count": 2,
            "partition_columns": ["key"],
        }
        cap = {"tables": {"pilot_src": src, "pilot_part": part}}
        job = {
            "rows": [[1, "val_1"], [3, "val_3"]],
            "count": 2,
            "frequencies": [[3, 1], [1, 1]],
            "filtered": m["filtered"],
            "printed": m["printed"],
            "joined": [list(j) for j in m["joined"]],
            "extra_tables": {
                "pilot_part": {
                    "rows": [["val_3", 3], ["val_1", 1]],
                    "count": 2,
                    "partition_columns": ["key"],
                }
            },
        }
        spec = {"tables": ["pilot_part", "pilot_src"]}
        self.assertTrue(E.job_output_ok(job, cap, spec)[0])
        job["extra_tables"]["pilot_part"]["rows"][0] = [3, "val_3"]
        self.assertFalse(E.job_output_ok(job, cap, spec)[0])
        self.assertFalse(E.job_output_ok(None, cap, spec)[0])

    def test_short_cmd(self):
        cp = ":".join("/j/a%d.jar" % i for i in range(12))
        self.assertEqual(E.short_cmd(["java", "-cp", cp, "M"]), "java -cp '<12 jars under /j>' M")
        self.assertEqual(E.short_cmd(["a:b"]), "a:b")


if __name__ == "__main__":
    unittest.main()
