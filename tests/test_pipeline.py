"""The answers are recomputed with pandas, separately from the Spark and SQL code."""
import json
import re
from pathlib import Path

import pandas as pd
import pytest

import run_local
from cardlib import load, model, quality, silver

ROOT = Path(__file__).resolve().parent.parent
CSV = ROOT / "data" / "card_clients.csv"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    run_local.ROOT, keep = tmp_path_factory.mktemp("spark"), run_local.ROOT
    s = run_local.session()
    run_local.ROOT = keep
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def result(spark):
    return run_local.run(spark, CSV)


@pytest.fixture(scope="session")
def raw():
    return pd.read_csv(CSV)


def test_published_facts(raw):
    """Figures quoted elsewhere for this dataset: 30,000 customers, 22.1% default, 69% of those 2 months late."""
    y = raw["default.payment.next.month"]
    assert len(raw) == 30_000 and y.sum() == 6_636
    assert round(y[raw.PAY_0 == 2].mean(), 2) == 0.69


def test_segments_match_pandas(result, raw):
    y, use = raw["default.payment.next.month"], raw.BILL_AMT1.clip(lower=0) / raw.LIMIT_BAL
    s = raw.PAY_0
    want = {"Late 2+ months": s >= 2, "Late 1 month": s == 1, "Carries balance, high use": (s == 0) & (use >= .5),
            "Carries balance, low use": (s == 0) & (use < .5), "Pays in full": s == -1, "No new spending": s == -2}
    got = {r["segment"]: r for r in result[0]["gold_segment_summary"]}
    assert set(got) == set(want)
    for k, m in want.items():
        assert (got[k]["customers"], got[k]["defaults"]) == (m.sum(), y[m].sum())
        assert got[k]["balance"] == raw.BILL_AMT1[m].clip(lower=0).sum()
    assert sum(r["customers"] for r in got.values()) == 30_000


def test_monthly_trend_matches_pandas(result, raw):
    sep = result[0]["gold_monthly_trend"][-1]
    assert sep["billed"] == raw.BILL_AMT1.sum() and sep["paid"] == raw.PAY_AMT1.sum()
    due = raw.BILL_AMT2 > 0
    assert sep["payment_rate"] == pytest.approx(raw.PAY_AMT1[due].sum() / raw.BILL_AMT2[due].sum(), abs=1e-4)
    assert sep["late_2plus"] == pytest.approx((raw.PAY_0 >= 2).mean(), abs=1e-4)


def test_roll_rates_match_pandas(result, raw):
    s = raw[["PAY_6", "PAY_5", "PAY_4", "PAY_3", "PAY_2", "PAY_0"]].to_numpy()
    moves = sum(((s[:, i] == 2) & (s[:, i + 1] <= 0)).sum() for i in range(5))
    got = {(r["from_bucket"], r["to_bucket"]): r for r in result[0]["gold_roll_rates"]}
    assert got["2 months", "Up to date"]["moves"] == moves
    assert sum(r["moves"] for r in got.values()) == 30_000 * 5


def test_utilisation_bands_match_pandas(result, raw):
    over = raw.BILL_AMT1 > raw.LIMIT_BAL
    got = result[0]["gold_utilisation"][-1]
    assert got["band"] == "Over limit" and got["customers"] == over.sum()
    assert got["default_rate"] == pytest.approx(raw["default.payment.next.month"][over].mean(), abs=1e-4)


@pytest.mark.parametrize("change, failed", [
    (lambda d: d.assign(customer_id=d.customer_id.replace(2, 1)), "Customer IDs are unique"),
    (lambda d: d.assign(credit_limit=d.credit_limit.where(d.customer_id != 5, 0)), "Credit limits are above zero"),
    (lambda d: d.assign(payment_3=d.payment_3.where(d.customer_id != 9, -10)), "Payments are not negative"),
    (lambda d: d.iloc[:-1], "Row count is 30,000"),
])
def test_bad_data_is_caught(spark, change, failed):
    b = spark.createDataFrame(change(load.read_raw(CSV)))
    res = quality.run(b, silver.customers(b), silver.monthly(b))
    assert failed in [n for n, r, _ in res if r == "FAIL"]
    with pytest.raises(quality.QualityError):
        quality.enforce(res)


def test_lost_month_is_caught(spark):
    b = spark.createDataFrame(load.read_raw(CSV))
    m = silver.monthly(b).where("NOT (customer_id = 1 AND month = '2005-08-01')")
    assert "Monthly bills tie to the raw file" in [n for n, r, _ in quality.run(b, silver.customers(b), m) if r == "FAIL"]


def test_model_beats_the_simple_rule_and_is_calibrated(result):
    m = {r["model"]: r for r in result[0]["model_metrics"]}
    assert m["Gradient boosting"]["auc"] > m["Simple rule: months late in September"]["auc"] + 0.05
    assert all(abs(r["predicted"] - r["actual"]) < 0.02 for r in result[0]["model_calibration"])


def test_model_does_not_use_personal_traits():
    cols = " ".join(model.features(load.read_raw(CSV).head(50)).columns)
    assert not re.search("sex|age_|marriage|education|\\bage\\b", cols)


def test_loss_scenarios(result):
    scores, got = result[1], {(r["pd_shock"], r["lgd"]): r["expected_loss"] for r in result[0]["loss_scenarios"]}
    assert got[1.0, 0.75] == round((scores.probability * scores.balance * 0.75).sum())
    assert got[1.5, 0.75] < 1.5 * got[1.0, 0.75]  # probabilities are capped at 100%
    assert got[1.0, 0.9] == pytest.approx(got[1.0, 0.5] * 1.8, abs=2)


def test_published_results_are_current(result):
    saved = json.loads((ROOT / "docs" / "results.json").read_text())
    for k in ("gold_segment_summary", "gold_monthly_trend", "gold_roll_rates", "gold_utilisation", "quality_checks", "totals"):
        assert saved[k] == result[0][k], k


def test_dax_columns_exist(spark, result):
    text = (ROOT / "powerbi" / "measures.dax").read_text()
    spark.createDataFrame(result[1]).createOrReplaceTempView("model_scores")
    for table, col in re.findall(r"(\w+)\[(\w+)\]", text):
        assert col in spark.table(table).columns, f"{table}[{col}]"
    names = re.findall(r"^([\w +]+?) =", text, re.M)
    used = re.findall(r"(?<!\w)\[([^\]]+)\]", text)
    assert set(used) <= set(names)
