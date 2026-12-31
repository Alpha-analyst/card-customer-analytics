# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Bronze: load the raw credit card file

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
from cardlib import load
load.bronze(spark, f"{ROOT}/data/card_clients.csv").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_card_clients")
display(spark.table("bronze_card_clients").limit(10))
