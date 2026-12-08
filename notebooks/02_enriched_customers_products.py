# Databricks notebook source
# MAGIC %md
# MAGIC # Task 2 · Enriched customers and products
# MAGIC * **enriched_customers**: one row per `customer_id`, cleansed name (original kept in
# MAGIC   `customer_name_raw`), lower-cased email, plus lifetime metrics (orders, quantity,
# MAGIC   sales, profit, first/last order date).
# MAGIC * **enriched_products**: one row per `product_id` (the source has 33 duplicate ids;
# MAGIC   `source_row_count` shows how many rows were collapsed), plus sales metrics.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

pipeline.build_enriched_dimensions(spark, cfg)

# COMMAND ----------

from pyspark.sql import functions as F

customers = spark.table(cfg.table(C.ENRICHED_CUSTOMERS))
# Names that needed cleansing
display(customers.filter(F.col("customer_name").isNull() | (F.col("customer_name") != F.trim("customer_name_raw")))
        .select("customer_id", "customer_name_raw", "customer_name"))

# COMMAND ----------

display(spark.table(cfg.table(C.ENRICHED_PRODUCTS)).filter("source_row_count > 1"))
