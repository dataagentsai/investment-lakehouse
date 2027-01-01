# Databricks notebook source
# MAGIC %md ## 04 Gold: golden copy, star schema and quality score

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from pyspark.sql import functions as F


def silver(name):
    return spark.table(f"{CATALOG}.silver.{name}")


def save(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.gold.{name}")


# Dimensions. dim_security is the golden copy.
save(p.golden_securities(silver("vendor_a"), silver("vendor_b")), "dim_security")
save(silver("accounts").select("account_id", "account_name", "product"), "dim_account")

# Fact: one row per account, security and day
fact, missing = p.positions_with_value(silver("positions"), spark.table(f"{CATALOG}.gold.dim_security"),
                                       silver("accounts"), silver("prices"))
save(fact.select("as_of_date", "account_id", "isin", "quantity", "price", "market_value",
                 "yield_pct", "modified_duration"), "fact_position")

# Positions that could not be linked join the other exceptions (safe to rerun)
kept = silver("exceptions").filter(~F.col("rule").isin("unknown_security", "unknown_account", "no_price"))
kept.unionByName(missing).write.mode("overwrite").saveAsTable(f"{CATALOG}.silver.exceptions")

# COMMAND ----------

scores = [p.scorecard(spark.table(f"{CATALOG}.bronze.{name}"), silver("exceptions"), feed) for name, feed in FEEDS.items()]
save(spark.createDataFrame(scores, "feed string, rows long, failed long, completeness_pct double, accuracy_pct double"),
     "dq_scorecard")
display(spark.table(f"{CATALOG}.gold.dq_scorecard"))
