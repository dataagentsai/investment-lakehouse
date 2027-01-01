# Databricks notebook source
# MAGIC %md ## 05 Deliver: a file for other teams
# MAGIC Read access is set in `sql/governance.sql`: consumers get views, not tables.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

report = spark.sql(f"""
    SELECT f.as_of_date, a.account_name, s.name AS security, f.isin, f.quantity, f.price,
           f.market_value, s.currency, s.rating, f.yield_pct, f.modified_duration
    FROM {CATALOG}.gold.fact_position f
    JOIN {CATALOG}.gold.dim_security s USING (isin)
    JOIN {CATALOG}.gold.dim_account a USING (account_id)""")
report.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{OUTBOUND}/positions")
