# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Configuration
# MAGIC Shared setup, included by every other notebook with `%run ./00_config`.
# MAGIC
# MAGIC | Widget | Meaning | Example |
# MAGIC |---|---|---|
# MAGIC | `source_dir` | Folder holding `Customer.xlsx`, `Products.csv`, `Orders.json` | `/Volumes/main/ecommerce_sales/landing` |
# MAGIC | `database` | Target schema (`catalog.schema` on Unity Catalog) | `main.ecommerce_sales` |

# COMMAND ----------

dbutils.widgets.text("source_dir", "/Volumes/main/ecommerce_sales/landing")
dbutils.widgets.text("database", "main.ecommerce_sales")

# COMMAND ----------

import logging
import os
import sys

# Make the repo's `src/` package importable (works in Databricks Git folders).
_src = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if _src not in sys.path:
    sys.path.insert(0, _src)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")

from ecom_sales import config as C  # noqa: E402
from ecom_sales import pipeline  # noqa: E402

# Unparseable dates must become NULL (and be quarantined), not raise
# SparkUpgradeException from the legacy-parser compatibility check.
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

cfg = C.PipelineConfig(
    source_dir=dbutils.widgets.get("source_dir"),
    database=dbutils.widgets.get("database"),
    table_format="delta",
)
print(cfg)
