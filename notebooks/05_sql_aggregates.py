# Databricks notebook source
# MAGIC %md
# MAGIC # Task 5 · Profit aggregates in SQL
# MAGIC All four outputs are Spark SQL queries over `agg_profit`. The query text lives in
# MAGIC `src/ecom_sales/sql_queries.py` so the unit tests run exactly the same SQL.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from ecom_sales.sql_queries import get_query

AGG = cfg.table(C.AGG_PROFIT)

def show(name):
    sql = get_query(name, AGG)
    print(sql)
    display(spark.sql(sql))

# COMMAND ----------

# MAGIC %md ### 5.1 Profit by Year

# COMMAND ----------

show("profit_by_year")

# COMMAND ----------

# MAGIC %md ### 5.2 Profit by Year + Product Category

# COMMAND ----------

show("profit_by_year_category")

# COMMAND ----------

# MAGIC %md ### 5.3 Profit by Customer

# COMMAND ----------

show("profit_by_customer")

# COMMAND ----------

# MAGIC %md ### 5.4 Profit by Customer + Year

# COMMAND ----------

show("profit_by_customer_year")
