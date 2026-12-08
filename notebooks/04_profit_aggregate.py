# Databricks notebook source
# MAGIC %md
# MAGIC # Task 4 · Profit aggregate
# MAGIC `agg_profit`: total profit at the grain **year × product category × product
# MAGIC sub-category × customer**. Only additive measures are stored, so the table rolls up
# MAGIC to any subset of those keys (Task 5).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

pipeline.build_aggregate(spark, cfg)

# COMMAND ----------

display(spark.table(cfg.table(C.AGG_PROFIT)).orderBy("order_year", "category", "sub_category", "customer_id"))
