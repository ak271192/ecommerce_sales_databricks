"""E-commerce sales data processing on Databricks (PySpark).

Layers
------
raw       -> source data as landed, column names standardised, ingestion metadata
enriched  -> cleansed / conformed customers, products and orders
aggregate -> profit by year, product category, sub-category and customer
"""

__version__ = "1.0.0"
