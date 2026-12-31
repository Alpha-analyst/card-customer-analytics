"""Silver: one clean customer table and one row per customer per month (PySpark)."""
from functools import reduce

from pyspark.sql import functions as F

from .load import MONTHS


def customers(bronze):
    """Undocumented education (0, 5, 6) and marriage (0) codes become 'Other' instead of being dropped."""
    edu = (F.when(F.col("education") == 1, "Graduate school").when(F.col("education") == 2, "University")
           .when(F.col("education") == 3, "High school").otherwise("Other"))
    used = F.greatest(F.col("bill_1"), F.lit(0)) / F.col("credit_limit")
    return bronze.select("customer_id", "credit_limit", "age", edu.alias("education"),
                         F.col("bill_1").alias("latest_bill"), F.col("status_1").alias("latest_status"),
                         used.alias("utilisation"), "defaulted")


def monthly(bronze):
    parts = [bronze.select("customer_id", F.to_date(F.lit(m)).alias("month"), F.col(f"status_{i}").alias("status"),
                           F.col(f"bill_{i}").alias("bill"), F.col(f"payment_{i}").alias("payment"))
             for i, m in MONTHS.items()]
    return reduce(lambda a, b: a.unionByName(b), parts)
