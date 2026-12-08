# Databricks notebook source
# MAGIC %md
# MAGIC # Task 3 · Enriched orders
# MAGIC Order lines with:
# MAGIC 1. order information, **profit rounded to 2 decimal places** (`DECIMAL(18,2)`)
# MAGIC 2. customer name and country
# MAGIC 3. product category and sub-category
# MAGIC
# MAGIC Rows failing data-quality rules go to `quarantine_orders` with a `dq_errors` array.
# MAGIC Orders whose product is missing from the product master are kept with category `Unknown`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

stats = pipeline.build_enriched_orders(spark, cfg)
stats

# COMMAND ----------

display(spark.table(cfg.table(C.ENRICHED_ORDERS)).limit(20))

# COMMAND ----------

display(spark.table(cfg.table(C.QUARANTINE_ORDERS)))
