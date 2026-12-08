"""Aggregate table: profit by year, product category, sub-category and customer."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ecom_sales.cleaning import MONEY_TYPE
from ecom_sales.utils import validate_columns

AGG_KEYS = ["order_year", "category", "sub_category", "customer_id", "customer_name"]


def build_profit_aggregate(enriched_orders: DataFrame) -> DataFrame:
    """Total profit at the grain (year, category, sub_category, customer).

    Only additive measures are stored (profit, quantity, line count), so the table
    can be rolled up to any subset of its keys with SUM, which is what the SQL
    queries in ``sql_queries`` do. ``customer_id`` is part of the key because
    customer names are not unique and can be NULL in the source.
    """
    validate_columns(enriched_orders, AGG_KEYS + ["profit", "quantity"], "build_profit_aggregate")
    return enriched_orders.groupBy(*AGG_KEYS).agg(
        F.round(F.sum("profit"), 2).cast(MONEY_TYPE).alias("total_profit"),
        F.sum("quantity").alias("total_quantity"),
        F.count(F.lit(1)).alias("order_line_count"),
    )
