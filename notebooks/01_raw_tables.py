# Databricks notebook source
# MAGIC %md
# MAGIC # Task 1 · Raw tables
# MAGIC One raw Delta table per source dataset: data as delivered, snake_case columns,
# MAGIC plus lineage columns `_source_file` and `_ingested_at`.
# MAGIC Customers and products are kept as strings so no bad value is lost on read.

# COMMAND ----------

# MAGIC %pip install openpyxl==3.1.5

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

counts = pipeline.build_raw_tables(spark, cfg)
counts

# COMMAND ----------

display(spark.table(cfg.table(C.RAW_CUSTOMERS)).limit(10))
display(spark.table(cfg.table(C.RAW_PRODUCTS)).limit(10))
display(spark.table(cfg.table(C.RAW_ORDERS)).limit(10))
