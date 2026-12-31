"""Data quality checks. A FAIL stops the pipeline; a NOTE is reported and explained."""
from pyspark.sql import functions as F

from .load import MONTHS

EXPECTED_ROWS = 30_000


class QualityError(Exception):
    pass


def run(bronze, customers, monthly):
    out = []

    def check(name, bad, note=False):
        bad = int(bad or 0)
        out.append((name, "PASS" if bad == 0 else ("NOTE" if note else "FAIL"), bad))

    n = lambda cond: F.sum(F.when(cond, 1).otherwise(0))  # noqa: E731
    cols = bronze.columns
    status = [f"status_{i}" for i in MONTHS]
    pay = [f"payment_{i}" for i in MONTHS]
    bill = [f"bill_{i}" for i in MONTHS]
    any_of = lambda cs, f: F.greatest(*[F.when(f(F.col(c)), 1).otherwise(0) for c in cs]) == 1  # noqa: E731

    r = bronze.agg(
        F.count("*").alias("rows"), F.countDistinct("customer_id").alias("ids"),
        n(any_of(cols, lambda c: c.isNull())).alias("nulls"), n(F.col("credit_limit") <= 0).alias("limit"),
        n(~F.col("age").between(18, 100)).alias("age"), n(~F.col("defaulted").isin(0, 1)).alias("target"),
        n(any_of(status, lambda c: ~c.between(-2, 8))).alias("status"), n(any_of(pay, lambda c: c < 0)).alias("pay"),
        n(~F.col("education").isin(1, 2, 3, 4)).alias("edu"), n(~F.col("marriage").isin(1, 2, 3)).alias("mar"),
        n(any_of(bill, lambda c: c < 0)).alias("credit"), n(F.col("bill_1") > F.col("credit_limit")).alias("over"),
        *[F.sum(c).alias("t_" + c) for c in bill + pay]).first()

    check("Row count is 30,000", abs(r["rows"] - EXPECTED_ROWS))
    check("Customer IDs are unique", r["rows"] - r["ids"])
    check("No missing values", r["nulls"])
    check("Credit limits are above zero", r["limit"])
    check("Ages are between 18 and 100", r["age"])
    check("Default flag is 0 or 1", r["target"])
    check("Repayment status is between -2 and 8", r["status"])
    check("Payments are not negative", r["pay"])

    m = {str(x["month"]): x for x in monthly.groupBy("month").agg(
        F.count("*").alias("rows"), F.sum("bill").alias("bill"), F.sum("payment").alias("payment")).collect()}
    check("Monthly table has one row per customer per month", sum(abs(x["rows"] - r["rows"]) for x in m.values()) + abs(len(m) - 6))
    check("Monthly bills tie to the raw file", sum(abs(m[d]["bill"] - r[f"t_bill_{i}"]) for i, d in MONTHS.items()))
    check("Monthly payments tie to the raw file", sum(abs(m[d]["payment"] - r[f"t_payment_{i}"]) for i, d in MONTHS.items()))
    c = customers.agg(F.count("*").alias("rows"), F.sum("defaulted").alias("d")).first()
    raw_d = bronze.agg(F.sum("defaulted").alias("d")).first()["d"]
    check("Customers and defaults tie to the raw file", abs(c["rows"] - r["rows"]) + abs(c["d"] - raw_d))

    check("Education codes not in the data dictionary (grouped as Other)", r["edu"], note=True)
    check("Marriage codes not in the data dictionary (column not used)", r["mar"], note=True)
    check("Customers with a negative bill in any month (credit balance)", r["credit"], note=True)
    check("Customers over their credit limit in September", r["over"], note=True)
    copies = bronze.groupBy([c for c in cols if c != "customer_id"]).count().where("count > 1")
    check("Repeated records under different IDs (kept)", copies.agg(F.sum(F.col("count") - 1)).first()[0], note=True)
    return out


def enforce(results):
    failed = [r for r in results if r[1] == "FAIL"]
    if failed:
        raise QualityError("; ".join(f"{n}: {b}" for n, _, b in failed))
