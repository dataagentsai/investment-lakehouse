# Databricks notebook source
# MAGIC %md ## 01 Source: vendors and custodian drop files into the volume
# MAGIC Run with day 1, run the pipeline, then run day 2 to see corrections arrive.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import generate

dbutils.widgets.dropdown("day", "1", ["1", "2"])
generate.write(DROP, int(dbutils.widgets.get("day")))
display(dbutils.fs.ls(DROP))
