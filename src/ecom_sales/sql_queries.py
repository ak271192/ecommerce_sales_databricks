"""Task 5: profit aggregates written in Spark SQL over the aggregate table.

The queries live here (one source of truth) so that the Databricks notebook and
the unit tests run exactly the same SQL.
"""

from typing import Dict

from pyspark.sql import DataFrame, SparkSession

PROFIT_QUERIES: Dict[str, str] = {
    # 5.1 Profit by Year
    "profit_by_year": """
        SELECT order_year,
               ROUND(SUM(total_profit), 2) AS total_profit
        FROM {table}
        GROUP BY order_year
        ORDER BY order_year
    """,
    # 5.2 Profit by Year + Product Category
    "profit_by_year_category": """
        SELECT order_year,
               category,
               ROUND(SUM(total_profit), 2) AS total_profit
        FROM {table}
        GROUP BY order_year, category
        ORDER BY order_year, category
    """,
    # 5.3 Profit by Customer
    "profit_by_customer": """
        SELECT customer_id,
               customer_name,
               ROUND(SUM(total_profit), 2) AS total_profit
        FROM {table}
        GROUP BY customer_id, customer_name
        ORDER BY total_profit DESC, customer_id
    """,
    # 5.4 Profit by Customer + Year
    "profit_by_customer_year": """
        SELECT customer_id,
               customer_name,
               order_year,
               ROUND(SUM(total_profit), 2) AS total_profit
        FROM {table}
        GROUP BY customer_id, customer_name, order_year
        ORDER BY customer_id, order_year
    """,
}


def get_query(name: str, table: str) -> str:
    if name not in PROFIT_QUERIES:
        raise KeyError(f"Unknown query '{name}'. Available: {sorted(PROFIT_QUERIES)}")
    return PROFIT_QUERIES[name].format(table=table).strip()


def run_profit_queries(spark: SparkSession, table: str) -> Dict[str, DataFrame]:
    """Run every query against ``table`` (a table or temp view name)."""
    return {name: spark.sql(get_query(name, table)) for name in PROFIT_QUERIES}
