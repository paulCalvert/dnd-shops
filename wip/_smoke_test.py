# Databricks notebook source
# MAGIC %md
# MAGIC # Smoke test: serverless job run from the CLI

# COMMAND ----------
from pyspark.sql import functions as F

n = spark.table("workspace.default.items").count()
dbutils.notebook.exit(f"items={n}")
