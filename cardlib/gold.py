"""Gold tables are plain SQL files, so an analyst can read and change them without touching Python."""
from pathlib import Path

SQL = Path(__file__).resolve().parent.parent / "sql"
ORDER = ["gold_customer_segment", "gold_segment_summary", "gold_monthly_trend", "gold_roll_rates", "gold_utilisation"]


def build(spark, name):
    return spark.sql((SQL / f"{name}.sql").read_text())
