# Databricks notebook source
# MAGIC %md
# MAGIC # 4. Model: late-payment risk, validation and scenarios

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
from cardlib import model
raw = spark.table("bronze_card_clients").toPandas().sort_values("customer_id", ignore_index=True)
scores, metrics = model.score(raw)
tables = {"model_scores": scores, "model_metrics": metrics, "model_calibration": model.calibration(scores),
          "contact_sensitivity": model.contact_sensitivity(scores), "loss_scenarios": model.loss_scenarios(scores)}
for name, df in tables.items():
    spark.createDataFrame(df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
display(spark.table("model_metrics"))

# COMMAND ----------
display(spark.table("loss_scenarios"))
