# Databricks notebook source
# MAGIC %md
# MAGIC # 3. Gold: customer groups, trends and roll rates (SQL)

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "card_analytics")
import os, sys
ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
sys.path.insert(0, ROOT)
spark.catalog.setCurrentCatalog(dbutils.widgets.get('catalog'))
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{dbutils.widgets.get('schema')}`")
spark.sql(f"USE SCHEMA `{dbutils.widgets.get('schema')}`")

# COMMAND ----------
from cardlib import gold
for name in gold.ORDER:
    gold.build(spark, name).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT * FROM gold_segment_summary ORDER BY risk_rank
