"""Run the real notebooks in order on local Spark, with small stand-ins for dbutils and display."""
import re
from pathlib import Path

import yaml

from tests.test_pipeline import CSV, spark  # noqa: F401

ROOT = Path(__file__).resolve().parent.parent
JOB = yaml.safe_load((ROOT / "resources" / "card_analytics.job.yml").read_text())["resources"]["jobs"]["card_analytics"]


class Widgets:
    values = {"catalog": "spark_catalog", "schema": "notebook_test"}

    def text(self, name, default):
        assert name in self.values

    def get(self, name):
        return self.values[name]


class Dbutils:
    widgets = Widgets()


def test_notebooks_run_in_job_order(spark, monkeypatch):  # noqa: F811
    monkeypatch.chdir(ROOT / "notebooks")
    done = set()
    for task in JOB["tasks"]:
        assert {d["task_key"] for d in task.get("depends_on", [])} <= done
        path = (ROOT / "resources" / task["notebook_task"]["notebook_path"]).resolve()
        code = path.read_text()
        assert code.startswith("# Databricks notebook source")
        exec(compile(code, str(path), "exec"), {"spark": spark, "dbutils": Dbutils(), "display": lambda df: df.count()})
        for q in re.findall(r"# MAGIC (SELECT .*)", code):
            assert spark.sql(q).count() > 0
        done.add(task["task_key"])
    assert spark.table("notebook_test.gold_customer_segment").count() == 30_000
    assert spark.table("notebook_test.quality_checks").where("result = 'FAIL'").count() == 0
    assert spark.table("notebook_test.loss_scenarios").count() == 12
    spark.sql("USE spark_catalog.default")
