"""Run the four notebooks' steps on local Spark and write the results the dashboard reads.

Same library code and SQL as on Databricks; tables are Parquet here and Delta there.
"""
import json
import shutil
from pathlib import Path

from pyspark.sql import SparkSession

from cardlib import gold, load, model, quality, silver

ROOT = Path(__file__).resolve().parent


def session():
    return (SparkSession.builder.master("local[2]").appName("card").config("spark.sql.shuffle.partitions", 4)
            .config("spark.ui.enabled", "false").config("spark.sql.warehouse.dir", str(ROOT / ".warehouse"))
            .config("spark.driver.memory", "3g").config("spark.sql.session.timeZone", "UTC").getOrCreate())


def records(df):
    return json.loads(df.to_json(orient="records", date_format="iso"))


def run(spark, csv=ROOT / "data" / "card_clients.csv"):
    def save(df, name):
        df.write.mode("overwrite").format("parquet").saveAsTable(name)

    save(load.bronze(spark, csv), "bronze_card_clients")
    bronze = spark.table("bronze_card_clients")
    save(silver.customers(bronze), "silver_customers")
    save(silver.monthly(bronze), "silver_monthly")
    checks = quality.run(bronze, spark.table("silver_customers"), spark.table("silver_monthly"))
    quality.enforce(checks)
    for name in gold.ORDER:
        save(gold.build(spark, name), name)
    out = {n: records(spark.table(n).toPandas().astype({"month": str} if n == "gold_monthly_trend" else {}))
           for n in gold.ORDER if n != "gold_customer_segment"}
    scores, metrics = model.score(bronze.toPandas().sort_values("customer_id", ignore_index=True))
    out |= {"quality_checks": [dict(zip(("check", "result", "records"), c)) for c in checks],
            "model_metrics": records(metrics), "model_calibration": records(model.calibration(scores)),
            "contact_sensitivity": records(model.contact_sensitivity(scores)),
            "loss_scenarios": records(model.loss_scenarios(scores)),
            "totals": {"customers": len(scores), "defaults": int(scores.defaulted.sum()),
                       "balance": int(scores.balance.sum()), "monthly_rows": spark.table("silver_monthly").count()}}
    return out, scores


if __name__ == "__main__":
    for d in (".warehouse", "metastore_db", "spark-warehouse"):
        shutil.rmtree(ROOT / d, ignore_errors=True)
    spark = session()
    spark.sparkContext.setLogLevel("ERROR")
    results, _ = run(spark)
    (ROOT / "docs" / "results.json").write_text(json.dumps(results, indent=1))
    page = (ROOT / "docs" / "template.html").read_text().replace("/*DATA*/", json.dumps(results))
    (ROOT / "docs" / "index.html").write_text(page)
    print("Checks passed; docs/results.json and docs/index.html written")
