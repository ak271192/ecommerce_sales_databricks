"""Enriched (conformed) tables: customers, products and orders."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from ecom_sales.cleaning import MONEY_TYPE, clean_person_name, clean_phone, clean_us_postal_code
from ecom_sales.config import UNKNOWN
from ecom_sales.readers import CUSTOMER_COLUMNS, PRODUCT_COLUMNS
from ecom_sales.utils import trim_strings, validate_columns

ORDER_CLEAN_COLUMNS = [
    "row_id",
    "order_id",
    "order_date",
    "ship_date",
    "ship_mode",
    "customer_id",
    "product_id",
    "quantity",
    "price",
    "discount",
    "profit",
    "order_year",
]


def _order_metrics(orders_clean: DataFrame, key: str) -> DataFrame:
    """Sales metrics per customer or product.

    Note: in Orders.json ``price`` is the *line* sales amount
    (unit price x quantity, after discount), so it is summed as sales.
    """
    return orders_clean.groupBy(key).agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.count(F.lit(1)).alias("total_order_lines"),
        F.sum("quantity").alias("total_quantity"),
        F.sum("price").cast(MONEY_TYPE).alias("total_sales"),
        F.sum("profit").cast(MONEY_TYPE).alias("total_profit"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
    )


def _zero_if_null(name: str, data_type: str) -> Column:
    return F.coalesce(F.col(name), F.lit(0).cast(data_type)).alias(name)


def _metric_columns():
    return [
        _zero_if_null("total_orders", "long"),
        _zero_if_null("total_order_lines", "long"),
        _zero_if_null("total_quantity", "long"),
        _zero_if_null("total_sales", MONEY_TYPE),
        _zero_if_null("total_profit", MONEY_TYPE),
        F.col("first_order_date"),
        F.col("last_order_date"),
    ]


def _normalise_id(name: str) -> Column:
    return F.upper(F.col(name)).alias(name)


# ---------------------------------------------------------------------------
# Customers
# ---------------------------------------------------------------------------
def enrich_customers(customers_raw: DataFrame, orders_clean: DataFrame) -> DataFrame:
    """One row per customer_id: cleansed attributes plus lifetime order metrics.

    * ``customer_name`` is cleansed (see ``clean_person_name``); the original is kept
      in ``customer_name_raw`` for audit.
    * ``email`` is lower-cased; strings are trimmed and blanks become NULL.
    * ``phone`` values corrupted in the spreadsheet (``#ERROR!``, ``-4998``, too few
      digits) become NULL (see ``clean_phone``); valid numbers are kept as delivered.
    * US postal codes that lost their leading zero in Excel are padded to 5 digits.
    * Rows without a customer_id are dropped (they cannot be joined to anything).
    * If a customer_id appears more than once, the row with a non-null name wins
      (deterministic tie-break on name).
    * Customers without orders are kept with zero metrics.
    """
    validate_columns(customers_raw, CUSTOMER_COLUMNS, "enrich_customers")
    validate_columns(orders_clean, ORDER_CLEAN_COLUMNS, "enrich_customers(orders)")

    c = trim_strings(customers_raw.select(*CUSTOMER_COLUMNS)).select(
        _normalise_id("customer_id"),
        clean_person_name(F.col("customer_name")).alias("customer_name"),
        F.col("customer_name").alias("customer_name_raw"),
        F.lower(F.col("email")).alias("email"),
        clean_phone(F.col("phone")).alias("phone"),
        "address",
        "segment",
        "country",
        "city",
        "state",
        clean_us_postal_code(F.col("postal_code"), F.col("country")).alias("postal_code"),
        "region",
    ).filter(F.col("customer_id").isNotNull())

    w = Window.partitionBy("customer_id").orderBy(
        F.col("customer_name").asc_nulls_last(), F.col("email").asc_nulls_last()
    )
    c = c.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

    metrics = _order_metrics(orders_clean, "customer_id")
    return c.join(metrics, "customer_id", "left").select(
        *[col for col in c.columns], *_metric_columns()
    )


# ---------------------------------------------------------------------------
# Products
# ---------------------------------------------------------------------------
def enrich_products(products_raw: DataFrame, orders_clean: DataFrame) -> DataFrame:
    """One row per product_id: product attributes plus sales metrics.

    The product file has 33 product_ids that appear more than once with a
    different name / state / price (category and sub-category always agree).
    Orders reference only the product_id, so the master is reduced to one row per
    id (deterministically: first product_name, then state, alphabetically) and
    ``source_row_count`` records how many source rows were collapsed.
    """
    validate_columns(products_raw, PRODUCT_COLUMNS, "enrich_products")
    validate_columns(orders_clean, ORDER_CLEAN_COLUMNS, "enrich_products(orders)")

    p = trim_strings(products_raw.select(*PRODUCT_COLUMNS)).select(
        _normalise_id("product_id"),
        "category",
        "sub_category",
        "product_name",
        "state",
        F.expr("try_cast(price_per_product AS DOUBLE)").alias("price_per_product"),
    ).filter(F.col("product_id").isNotNull())

    by_id = Window.partitionBy("product_id")
    ordered = by_id.orderBy(
        F.col("product_name").asc_nulls_last(), F.col("state").asc_nulls_last()
    )
    p = (
        p.withColumn("source_row_count", F.count(F.lit(1)).over(by_id))
        .withColumn("_rn", F.row_number().over(ordered))
        .filter("_rn = 1")
        .drop("_rn")
    )

    metrics = _order_metrics(orders_clean, "product_id")
    return p.join(metrics, "product_id", "left").select(
        *[col for col in p.columns], *_metric_columns()
    )


# ---------------------------------------------------------------------------
# Orders
# ---------------------------------------------------------------------------
ENRICHED_ORDER_COLUMNS = [
    "row_id",
    "order_id",
    "order_date",
    "ship_date",
    "ship_mode",
    "order_year",
    "customer_id",
    "customer_name",
    "country",
    "product_id",
    "category",
    "sub_category",
    "quantity",
    "price",
    "discount",
    "profit",
]


def enrich_orders(
    orders_clean: DataFrame,
    customers_enriched: DataFrame,
    products_enriched: DataFrame,
) -> DataFrame:
    """Order lines with customer name/country and product category/sub-category.

    * Left joins: an order is never dropped because a dimension is missing.
      204 order lines reference 44 product_ids that are not in Products.csv; their
      category / sub_category become ``"Unknown"`` so their profit is still counted.
      Missing customer attributes are handled the same way.
    * Dimensions are small and one-row-per-key, so they are broadcast (no shuffle of
      the large orders table, no row fan-out).
    * ``profit`` is already DECIMAL(18,2), i.e. rounded to 2 decimal places.
    """
    validate_columns(orders_clean, ORDER_CLEAN_COLUMNS, "enrich_orders")
    validate_columns(
        customers_enriched, ["customer_id", "customer_name", "country"], "enrich_orders(customers)"
    )
    validate_columns(
        products_enriched, ["product_id", "category", "sub_category"], "enrich_orders(products)"
    )

    customers = customers_enriched.select("customer_id", "customer_name", "country")
    products = products_enriched.select("product_id", "category", "sub_category")

    joined = orders_clean.join(F.broadcast(customers), "customer_id", "left").join(
        F.broadcast(products), "product_id", "left"
    )

    unknown_if_null = ["customer_name", "country", "category", "sub_category"]
    return joined.select(
        *[
            F.coalesce(F.col(c), F.lit(UNKNOWN)).alias(c) if c in unknown_if_null else F.col(c)
            for c in ENRICHED_ORDER_COLUMNS
        ]
    )
