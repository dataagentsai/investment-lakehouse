# Databricks notebook source
# MAGIC %md ## 03 Silver: profile, check, and set bad rows aside with a reason

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

profiles, exceptions = [], None
for name, feed in FEEDS.items():
    bronze = spark.table(f"{CATALOG}.bronze.{name}")
    profiles += p.profile(bronze, name)
    good, bad = p.check(bronze, feed)
    good.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.{name}")
    exceptions = bad if exceptions is None else exceptions.unionByName(bad)

spark.createDataFrame(profiles, "feed string, column_name string, rows long, empty long, distinct_values long") \
    .write.mode("overwrite").saveAsTable(f"{CATALOG}.meta.profile")
exceptions.write.mode("overwrite").saveAsTable(f"{CATALOG}.silver.exceptions")
display(spark.table(f"{CATALOG}.silver.exceptions"))
