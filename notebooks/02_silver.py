# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Silver: clean, reshape and check
# MAGIC The job stops here if any check fails.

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
from cardlib import quality, silver
bronze = spark.table("bronze_card_clients")
save = lambda df, name: df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
save(silver.customers(bronze), "silver_customers")
save(silver.monthly(bronze), "silver_monthly")

# COMMAND ----------
results = quality.run(bronze, spark.table("silver_customers"), spark.table("silver_monthly"))
save(spark.createDataFrame(results, "check string, result string, records long"), "quality_checks")
display(spark.table("quality_checks"))
quality.enforce(results)
