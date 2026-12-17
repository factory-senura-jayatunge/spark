import os
import sys
import unittest
from decimal import Decimal

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import spark_balance_check as sbc  # noqa: E402


class SparkBalanceTest(unittest.TestCase):
    # Set BALANCE_SPARK_DELTA=1 to run B3 through Delta tables (needs Delta jars).
    use_delta = os.environ.get("BALANCE_SPARK_DELTA") == "1"

    @classmethod
    def setUpClass(cls):
        scratch = sbc.scratch_dir()
        cls.spark = sbc.build_session(scratch, delta=cls.use_delta)
        cls.results = sbc.run(cls.spark, os.path.join(scratch, "delta") if cls.use_delta else None)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_runtime_limits(self):
        rt = self.results["runtime"]
        self.assertEqual(rt["master"], "local[2]")
        self.assertEqual(rt["spark.driver.memory"], "1500m")

    def test_b1_strings_cast_to_decimal_18_2(self):
        self.assertTrue(self.results["B1"]["pass"])
        self.assertEqual(self.results["B1"]["decimal_sums"], {"A": "100.25", "B": "49.75"})
        self.assertEqual(self.results["schemas"]["raw"], "struct<account:string,amount:string>")
        self.assertEqual(self.results["schemas"]["amounts"], "struct<account:string,amount:decimal(18,2)>")

    def test_b2_rounded_control_hides_errors_behind_equal_total(self):
        res = self.results["B2"]["control_result"]
        self.assertTrue(res["total"]["pass"])
        self.assertEqual(Decimal(res["total"]["actual"]), Decimal("150.00"))
        self.assertEqual(Decimal(res["accounts"]["A"]["actual"]), Decimal("100.00"))
        self.assertEqual(Decimal(res["accounts"]["B"]["actual"]), Decimal("50.00"))
        self.assertFalse(res["accounts"]["A"]["pass"])
        self.assertFalse(res["accounts"]["B"]["pass"])
        self.assertEqual(Decimal(res["accounts"]["A"]["difference"]), Decimal("-0.25"))
        self.assertEqual(Decimal(res["accounts"]["B"]["difference"]), Decimal("0.25"))
        self.assertTrue(self.results["B2"]["pass"], self.results["B2"]["reasons"])

    def test_b3_decimal_fix_passes(self):
        res = self.results["B3"]["fixed_result"]
        self.assertTrue(self.results["B3"]["pass"], self.results["B3"]["reasons"])
        self.assertEqual(res["schema"], "struct<account:string,balance:decimal(18,2)>")
        self.assertEqual(Decimal(res["total"]["actual"]), Decimal("150.00"))
        self.assertEqual(Decimal(res["accounts"]["A"]["actual"]), Decimal("100.25"))
        self.assertEqual(Decimal(res["accounts"]["B"]["actual"]), Decimal("49.75"))
        for row in res["accounts"].values():
            self.assertTrue(row["pass"])
            self.assertEqual(Decimal(row["difference"]), 0)

    def test_b3_delta_roundtrip_keeps_decimal_18_2(self):
        if not self.use_delta:
            self.skipTest("BALANCE_SPARK_DELTA is not 1")
        delta = self.results["B3"]["delta"]
        self.assertEqual(self.results["B3"]["source"], "Delta read-back")
        self.assertEqual(delta["amounts"]["read_back_schema"], "struct<account:string,amount:decimal(18,2)>")
        self.assertEqual(delta["balances"]["read_back_schema"], "struct<account:string,balance:decimal(18,2)>")
        for info in delta.values():
            self.assertEqual([h["operation"] for h in info["history"]], ["WRITE"])

    def test_b2_gate_is_not_vacuous(self):
        ok, reasons = sbc.evaluate_b2(self.results["B3"]["fixed_result"])
        self.assertFalse(ok)
        self.assertIn("account A check passed but must fail", reasons)

    def test_b3_gate_rejects_rounded_control(self):
        ok, _ = sbc.evaluate_b3(self.results["B2"]["control_result"])
        self.assertFalse(ok)

    def test_third_decimal_place_is_rejected_not_rounded(self):
        raw = sbc.postings_df(self.spark, {"X": ["0.001"]})
        with self.assertRaises(ValueError):
            sbc.decimal_amounts(raw)

    def test_float_amounts_are_rejected(self):
        with self.assertRaises(TypeError):
            sbc.postings_df(self.spark, {"X": [60.10]})

    def test_double_paths_match_independent_ieee_reference(self):
        self.assertTrue(self.results["D1"]["pass"])
        self.assertTrue(self.results["D2"]["pass"])
        for key, postings in (("D1", sbc.POSTINGS), ("D2", {"P": sbc.DOUBLE_PROBE_POSTINGS})):
            obs = self.results[key]["observation"]
            self.assertEqual(obs["schema"], "struct<account:string,balance:double>")
            for acct, row in obs["accounts"].items():
                ref = 0.0
                for a in postings[acct]:
                    ref += float(a)
                self.assertEqual(row["spark_double_repr"], repr(ref))

    def test_full_run_passes(self):
        self.assertTrue(self.results["all_pass"])


if __name__ == "__main__":
    unittest.main()
