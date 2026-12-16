"""Synthetic two-account balance check on Spark decimal types (B1-B3, D1-D2).

Two made-up accounts, no bank data, kept apart from the kv1.txt fixture.
Amounts enter Spark as strings. Expected amounts are written out literally
below and compared both inside Spark and again in Python with Decimal.

B2 control: each account balance is rounded to whole units with F.round,
so the total still matches while both accounts are wrong.
B3 fix: amounts are cast to DecimalType(18,2) and summed without rounding.
With --delta, B3 also writes the decimal amounts and the balances to Delta
tables and sums what it reads back.
D1/D2 record what happens when the same strings pass through DoubleType.
"""

import argparse
import json
import os
import sys
import tempfile
import uuid
from datetime import datetime, timezone
from importlib import metadata
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

POSTINGS = {
    "A": ["60.10", "40.15"],
    "B": ["30.00", "19.75"],
}

# Independent expectations, typed by hand from plan.md B1-B3.
EXPECTED_BALANCE = {"A": "100.25", "B": "49.75"}
EXPECTED_TOTAL = "150.00"
EXPECTED_ROUNDED_BALANCE = {"A": "100.00", "B": "50.00"}
EXPECTED_ROUNDED_ERROR = {"A": "-0.25", "B": "0.25"}

# DoubleType probe kept outside the A/B fixture: a sum whose binary result
# is known not to land on the decimal answer.
DOUBLE_PROBE_POSTINGS = ["0.10", "0.20"]
DOUBLE_PROBE_EXPECTED = "0.30"

DEC = T.DecimalType(18, 2)
AMOUNT_PATTERN = r"^-?[0-9]{1,16}(\.[0-9]{1,2})?$"
SPARK_MASTER = "local[2]"
DRIVER_MEMORY = "1500m"


def scratch_dir(scratch=None):
    scratch = scratch or os.environ.get("BALANCE_SPARK_SCRATCH") or tempfile.mkdtemp(prefix="balance-spark-")
    scratch = os.path.abspath(scratch)
    os.makedirs(scratch, exist_ok=True)
    return scratch


def build_session(scratch, delta=False):
    builder = (
        SparkSession.builder.appName("balance-spark")
        .master(SPARK_MASTER)
        .config("spark.driver.memory", DRIVER_MEMORY)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        # ANSI mode makes a decimal overflow raise instead of returning NULL.
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.local.dir", os.path.join(scratch, "local"))
        .config("spark.sql.warehouse.dir", os.path.join(scratch, "warehouse"))
    )
    if delta:
        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        jars = os.environ.get("PILOT_DELTA_JARS")
        if jars:
            builder = builder.config("spark.jars", jars)
        else:
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def postings_df(spark, postings):
    schema = T.StructType([
        T.StructField("account", T.StringType(), False),
        T.StructField("amount", T.StringType(), False),
    ])
    rows = [(account, amount) for account, amounts in postings.items() for amount in amounts]
    for _, amount in rows:
        if not isinstance(amount, str):
            raise TypeError(f"amount must be a string, got {type(amount).__name__}")
    return spark.createDataFrame(rows, schema)


def decimal_amounts(raw):
    # A cast to DECIMAL(18,2) would silently round a third decimal place, so reject it first.
    bad = [r["amount"] for r in raw.filter(~F.col("amount").rlike(AMOUNT_PATTERN)).collect()]
    if bad:
        raise ValueError(f"amounts must have at most 2 decimals and 16 integer digits: {bad}")
    return raw.select("account", F.col("amount").cast(DEC).alias("amount"))


def fixed_balances(amounts):
    return amounts.groupBy("account").agg(F.sum("amount").cast(DEC).alias("balance"))


def rounded_balances(amounts):
    return amounts.groupBy("account").agg(F.round(F.sum("amount"), 0).cast(DEC).alias("balance"))


def spark_check(spark, balances):
    expected = spark.createDataFrame(
        list(EXPECTED_BALANCE.items()), "account string, expected string"
    ).select("account", F.col("expected").cast(DEC).alias("expected"))
    rows = (
        expected.join(balances, "account", "full_outer")
        .select(
            "account",
            "expected",
            F.col("balance").alias("actual"),
            (F.col("balance") - F.col("expected")).alias("difference"),
            F.coalesce(F.col("balance") == F.col("expected"), F.lit(False)).alias("pass"),
        )
        .orderBy("account")
        .collect()
    )
    total_row = (
        balances.agg(F.sum("balance").cast(DEC).alias("actual"))
        .select(
            F.lit(EXPECTED_TOTAL).cast(DEC).alias("expected"),
            "actual",
            (F.col("actual") - F.lit(EXPECTED_TOTAL).cast(DEC)).alias("difference"),
            (F.col("actual") == F.lit(EXPECTED_TOTAL).cast(DEC)).alias("pass"),
        )
        .collect()[0]
    )

    def row_dict(r):
        exp = Decimal(EXPECTED_BALANCE[r["account"]]) if r["account"] in EXPECTED_BALANCE else None
        return {
            "expected": str(r["expected"]),
            "actual": str(r["actual"]),
            "difference": str(r["difference"]),
            "pass": bool(r["pass"]),
            "python_pass": r["actual"] is not None and exp is not None and r["actual"] == exp,
        }

    total = {
        "expected": str(total_row["expected"]),
        "actual": str(total_row["actual"]),
        "difference": str(total_row["difference"]),
        "pass": bool(total_row["pass"]),
        "python_pass": total_row["actual"] == Decimal(EXPECTED_TOTAL),
    }
    return {
        "total": total,
        "accounts": {r["account"]: row_dict(r) for r in rows},
        "schema": balances.schema.simpleString(),
    }


def delta_roundtrip(spark, df, path):
    df.write.format("delta").mode("overwrite").save(path)
    back = spark.read.format("delta").load(path)
    from delta.tables import DeltaTable

    history = DeltaTable.forPath(spark, path).history().select("version", "operation").orderBy("version").collect()
    info = {
        "path": path,
        "written_schema": df.schema.simpleString(),
        "read_back_schema": back.schema.simpleString(),
        "history": [{"version": r["version"], "operation": r["operation"]} for r in history],
    }
    return back, info


def agrees(result):
    rows = [result["total"], *result["accounts"].values()]
    return all(r["pass"] == r["python_pass"] for r in rows)


def evaluate_b1(raw, amounts):
    sums = {r["account"]: r["balance"] for r in fixed_balances(amounts).collect()}
    ok = all(sums.get(a) == Decimal(v) for a, v in EXPECTED_BALANCE.items())
    ok = ok and dict(amounts.dtypes)["amount"] == "decimal(18,2)" and dict(raw.dtypes)["amount"] == "string"
    return ok, {a: str(v) for a, v in sorted(sums.items())}


def evaluate_b2(result):
    """Passes only if the rounded control shows the hidden per-account error."""
    reasons = []
    if not agrees(result):
        reasons.append("Spark and Python comparisons disagree")
    if not result["total"]["pass"]:
        reasons.append("total check did not pass")
    for account in EXPECTED_BALANCE:
        row = result["accounts"].get(account)
        if row is None:
            reasons.append(f"account {account} missing")
            continue
        if row["pass"]:
            reasons.append(f"account {account} check passed but must fail")
        if Decimal(row["actual"]) != Decimal(EXPECTED_ROUNDED_BALANCE[account]):
            reasons.append(f"account {account} rounded to {row['actual']}, want {EXPECTED_ROUNDED_BALANCE[account]}")
        if Decimal(row["difference"]) != Decimal(EXPECTED_ROUNDED_ERROR[account]):
            reasons.append(f"account {account} error {row['difference']}, want {EXPECTED_ROUNDED_ERROR[account]}")
    return not reasons, reasons


def evaluate_b3(result):
    reasons = []
    if not agrees(result):
        reasons.append("Spark and Python comparisons disagree")
    if result["schema"] != "struct<account:string,balance:decimal(18,2)>":
        reasons.append(f"balance schema is {result['schema']}")
    if not result["total"]["pass"]:
        reasons.append("total check failed")
    for account in EXPECTED_BALANCE:
        row = result["accounts"].get(account)
        if row is None or not row["pass"] or Decimal(row["difference"]) != 0:
            reasons.append(f"account {account} differs: {row}")
    return not reasons, reasons


def ieee_sum(amounts):
    total = 0.0
    for a in amounts:
        total += float(a)
    return total


def double_observation(spark, postings, expected_balance):
    """Sum the same strings as DoubleType and record exact binary results."""
    raw = postings_df(spark, postings)
    dbl = raw.select("account", F.col("amount").cast("double").alias("amount"))
    balances = dbl.groupBy("account").agg(F.sum("amount").alias("balance"))
    expected = spark.createDataFrame(
        list(expected_balance.items()), "account string, expected string"
    ).select("account", F.col("expected").cast(DEC).alias("expected"))
    rows = (
        balances.join(expected, "account")
        .select("account", "balance", (F.col("balance") == F.col("expected")).alias("spark_equals_expected"))
        .orderBy("account")
        .collect()
    )
    total = balances.agg(F.sum("balance").alias("t")).collect()[0]["t"]
    accounts = {}
    for r in rows:
        acct = r["account"]
        ref = ieee_sum(postings[acct])
        accounts[acct] = {
            "postings_exact_binary": {a: str(Decimal(float(a))) for a in postings[acct]},
            "spark_double_repr": repr(r["balance"]),
            "spark_double_exact_binary": str(Decimal(r["balance"])),
            "python_ieee_reference_repr": repr(ref),
            "matches_python_ieee_bitwise": r["balance"] == ref and r["balance"].hex() == ref.hex(),
            "spark_equals_expected": bool(r["spark_equals_expected"]),
            "exactly_equals_expected_decimal": Decimal(r["balance"]) == Decimal(expected_balance[acct]),
        }
    return {
        "schema": balances.schema.simpleString(),
        "accounts": accounts,
        "total_repr": repr(total),
        "total_exact_binary": str(Decimal(total)),
    }


def package_version(name):
    try:
        return metadata.version(name)
    except metadata.PackageNotFoundError:
        return None


def runtime_info(spark):
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext.getConf()
    return {
        "spark_version": spark.version,
        "java_version": jvm.java.lang.System.getProperty("java.version"),
        "master": spark.sparkContext.master,
        "spark.driver.memory": conf.get("spark.driver.memory"),
        "jvm_max_heap_bytes": int(jvm.java.lang.Runtime.getRuntime().maxMemory()),
        "spark.sql.ansi.enabled": spark.conf.get("spark.sql.ansi.enabled"),
        "pyspark": package_version("pyspark"),
        "delta-spark": package_version("delta-spark"),
        "python": sys.version.split()[0],
    }


def run(spark, delta_dir=None):
    raw = postings_df(spark, POSTINGS)
    amounts = decimal_amounts(raw)
    b1_ok, b1_sums = evaluate_b1(raw, amounts)

    control = spark_check(spark, rounded_balances(amounts))
    b2_ok, b2_reasons = evaluate_b2(control)

    delta = None
    if delta_dir:
        run_id = uuid.uuid4().hex[:12]
        amounts_back, amounts_info = delta_roundtrip(spark, amounts, os.path.join(delta_dir, f"amounts_{run_id}"))
        balances_back, balances_info = delta_roundtrip(
            spark, fixed_balances(amounts_back), os.path.join(delta_dir, f"balances_{run_id}"))
        fixed = spark_check(spark, balances_back)
        delta = {"amounts": amounts_info, "balances": balances_info}
    else:
        fixed = spark_check(spark, fixed_balances(amounts))
    b3_ok, b3_reasons = evaluate_b3(fixed)
    if delta:
        for name, info in delta.items():
            want = "decimal(18,2)"
            col = "amount" if name == "amounts" else "balance"
            if f"{col}:{want}" not in info["read_back_schema"]:
                b3_ok = False
                b3_reasons.append(f"Delta {name} read back as {info['read_back_schema']}")

    d1 = double_observation(spark, POSTINGS, EXPECTED_BALANCE)
    d1_ok = all(r["matches_python_ieee_bitwise"] for r in d1["accounts"].values())
    d2 = double_observation(spark, {"P": DOUBLE_PROBE_POSTINGS}, {"P": DOUBLE_PROBE_EXPECTED})
    d2_ok = all(r["matches_python_ieee_bitwise"] for r in d2["accounts"].values())

    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "runtime": runtime_info(spark),
        "fixture": {"postings": POSTINGS, "synthetic": True, "bank_data": False},
        "expected": {
            "balance": EXPECTED_BALANCE,
            "total": EXPECTED_TOTAL,
            "rounded_balance": EXPECTED_ROUNDED_BALANCE,
            "rounded_error": EXPECTED_ROUNDED_ERROR,
        },
        "schemas": {
            "raw": raw.schema.simpleString(),
            "amounts": amounts.schema.simpleString(),
            "unrounded_sum_before_cast": amounts.groupBy("account").agg(F.sum("amount").alias("s")).schema.simpleString(),
        },
        "B1": {"pass": b1_ok, "decimal_sums": b1_sums},
        "B2": {"pass": b2_ok, "rounding": "F.round(sum, 0) (HALF_UP), then cast to decimal(18,2)",
               "control_result": control, "reasons": b2_reasons},
        "B3": {"pass": b3_ok, "fixed_result": fixed, "reasons": b3_reasons,
               "source": "Delta read-back" if delta else "in-memory DataFrame", "delta": delta},
        "D1": {"pass": d1_ok, "gate": "Spark double sums equal Python IEEE sums bit for bit (outcome is recorded, not judged)",
               "observation": d1},
        "D2": {"pass": d2_ok, "gate": "same as D1, on a probe outside the A/B fixture",
               "postings": DOUBLE_PROBE_POSTINGS, "expected": DOUBLE_PROBE_EXPECTED, "observation": d2},
        "all_pass": b1_ok and b2_ok and b3_ok and d1_ok and d2_ok,
        "databricks_parity": "unverified (open-source Spark local mode only)",
    }


def report_lines(results):
    rt = results["runtime"]
    out = [f"Spark {rt['spark_version']} (pyspark {rt['pyspark']}, delta-spark {rt['delta-spark']}), Java {rt['java_version']}, master {rt['master']}, "
           f"driver memory {rt['spark.driver.memory']}, ANSI {rt['spark.sql.ansi.enabled']}"]
    out.append("Schemas: raw " + results["schemas"]["raw"] + " | amounts " + results["schemas"]["amounts"]
               + " | sum before cast " + results["schemas"]["unrounded_sum_before_cast"])
    if results["B3"]["delta"]:
        for name, info in results["B3"]["delta"].items():
            out.append(f"Delta {name}: wrote {info['written_schema']} read back {info['read_back_schema']} "
                       f"history {[(h['version'], h['operation']) for h in info['history']]}")
    out.append("B1 fixture: " + ("PASS" if results["B1"]["pass"] else "FAIL")
               + "  decimal sums " + ", ".join(f"{a}={v}" for a, v in results["B1"]["decimal_sums"].items()))
    b3_label = "B3 DecimalType(18,2) fix, " + results["B3"]["source"]
    for label, key, res_key in (("B2 rounded control", "B2", "control_result"), (b3_label, "B3", "fixed_result")):
        res = results[key][res_key]
        t = res["total"]
        out.append(f"{label} ({res['schema']}):")
        out.append(f"  total     expected {t['expected']:>7} actual {t['actual']:>7} diff {t['difference']:>6} {'PASS' if t['pass'] else 'FAIL'}")
        for acct, row in res["accounts"].items():
            out.append(f"  account {acct} expected {row['expected']:>7} actual {row['actual']:>7} diff {row['difference']:>6} {'PASS' if row['pass'] else 'FAIL'}")
        verdict = "PASS" if results[key]["pass"] else "FAIL " + "; ".join(results[key]["reasons"])
        out.append(f"  {key} verdict: {verdict}")
    for key, title in (("D1", "D1 DoubleType on A/B"), ("D2", f"D2 DoubleType probe {' + '.join(results['D2']['postings'])}, expected {results['D2']['expected']}")):
        obs = results[key]["observation"]
        out.append(f"{title} ({obs['schema']}):")
        for acct, row in obs["accounts"].items():
            out.append(f"  account {acct} double {row['spark_double_repr']} exact binary {row['spark_double_exact_binary']}")
            out.append(f"    Spark compares equal to expected: {row['spark_equals_expected']}, exactly equal: "
                       f"{row['exactly_equals_expected_decimal']}, matches Python IEEE: {row['matches_python_ieee_bitwise']}")
            for amt, exact in row["postings_exact_binary"].items():
                out.append(f"    input {amt} stored as {exact}")
        out.append(f"  total double {obs['total_repr']}")
        out.append(f"  {key} verdict: {'PASS' if results[key]['pass'] else 'FAIL'}")
    out.append("ALL: " + ("PASS" if results["all_pass"] else "FAIL"))
    out.append("Databricks parity: " + results["databricks_parity"])
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", help="write full JSON results to this path")
    parser.add_argument("--scratch", help="Spark local and warehouse dir (default: $BALANCE_SPARK_SCRATCH or a temp dir)")
    parser.add_argument("--delta", action="store_true", help="round-trip the decimal fix through Delta tables under the scratch dir")
    args = parser.parse_args(argv)
    scratch = scratch_dir(args.scratch)
    spark = build_session(scratch, delta=args.delta)
    try:
        results = run(spark, os.path.join(scratch, "delta") if args.delta else None)
    finally:
        spark.stop()
    print("\n".join(report_lines(results)))
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(results, fh, indent=2, sort_keys=True)
            fh.write("\n")
    return 0 if results["all_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
