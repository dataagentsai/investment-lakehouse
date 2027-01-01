# Databricks notebook source
# MAGIC %md ## 00 Setup: catalog, schemas, volumes and the metadata table

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
for schema in ["meta", "landing", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
for volume in ["landing.drop", "landing.checkpoints", "gold.outbound"]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{volume}")

# COMMAND ----------

# The metadata, as a table anyone can query. config/feeds.json (in git) stays the source of truth.
rows = [(f["name"], f["owner"], f["format"], ", ".join(f["keys"]), r["name"], r["must_be_true"])
        for f in FEEDS.values() for r in f["rules"]]
spark.createDataFrame(rows, "feed string, owner string, format string, keys string, rule string, must_be_true string") \
    .write.mode("overwrite").saveAsTable(f"{CATALOG}.meta.feed_rules")
