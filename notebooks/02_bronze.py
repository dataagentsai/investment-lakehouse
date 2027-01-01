# Databricks notebook source
# MAGIC %md ## 02 Bronze: load every feed in the metadata, exactly as received
# MAGIC Auto Loader remembers which files it has read, so a rerun loads nothing twice.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from pyspark.sql import functions as F

for name, feed in FEEDS.items():
    checkpoint = f"{CHECKPOINTS}/{name}"
    (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", feed["format"])
        .option("cloudFiles.schemaLocation", checkpoint)
        .option("cloudFiles.inferColumnTypes", "false")  # keep everything as text
        .option("header", "true")
        .load(f"{DROP}/{name}")
        .select("*", F.col("_metadata.file_path").alias("_file"), F.current_timestamp().alias("_loaded_at"))
        .writeStream.option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(f"{CATALOG}.bronze.{name}")
        .awaitTermination())
    print(name, spark.table(f"{CATALOG}.bronze.{name}").count())
