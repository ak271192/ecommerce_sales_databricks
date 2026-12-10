"""Pipeline orchestration. Each step reads its inputs from tables written by the
previous step, so every Databricks notebook / job task can run on its own."""

import logging
from contextlib import contextmanager
from typing import Dict, Iterator, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ecom_sales import config as C
from ecom_sales.aggregation import build_profit_aggregate
from ecom_sales.cleaning import check_orders, split_checked_orders
from ecom_sales.enrichment import enrich_customers, enrich_orders, enrich_products
from ecom_sales.exceptions import DataQualityError
from ecom_sales.readers import read_customers, read_orders, read_products
from ecom_sales.sql_queries import run_profit_queries
from ecom_sales.writers import write_table

logger = logging.getLogger(__name__)


def create_database(spark: SparkSession, cfg: C.PipelineConfig) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.database}")


# Task 1 -----------------------------------------------------------------------
def build_raw_tables(spark: SparkSession, cfg: C.PipelineConfig) -> Dict[str, int]:
    """Create one raw table per source dataset."""
    create_database(spark, cfg)
    sources = {
        C.RAW_CUSTOMERS: read_customers(spark, cfg.source(C.CUSTOMERS_FILE)),
        C.RAW_PRODUCTS: read_products(spark, cfg.source(C.PRODUCTS_FILE)),
        C.RAW_ORDERS: read_orders(spark, cfg.source(C.ORDERS_FILE)),
    }
    counts = {}
    for name, df in sources.items():
        write_table(df, cfg.table(name), cfg.table_format)
        counts[name] = spark.table(cfg.table(name)).count()
        logger.info("%s: %d rows", name, counts[name])
    return counts


def configure_session(spark: SparkSession) -> None:
    """Unparseable dates must become NULL (and be quarantined) rather than raise
    SparkUpgradeException from Spark's legacy-parser compatibility check."""
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")


@contextmanager
def _clean_orders(spark: SparkSession, cfg: C.PipelineConfig) -> Iterator[Tuple[DataFrame, DataFrame]]:
    """Yield (valid, rejected) order lines, checked once.

    Checking is the expensive step (dedupe, two windows, a join) and every write or
    count would otherwise repeat it, so the checked lines are persisted for the
    duration of the step and released afterwards, also when the step fails.
    """
    configure_session(spark)
    checked = check_orders(
        spark.table(cfg.table(C.RAW_ORDERS)), spark.table(cfg.table(C.RAW_PRODUCTS))
    ).persist()
    try:
        yield split_checked_orders(checked)
    finally:
        checked.unpersist()


# Task 2 -----------------------------------------------------------------------
def build_enriched_dimensions(spark: SparkSession, cfg: C.PipelineConfig) -> Dict[str, int]:
    """Enriched customers and products."""
    with _clean_orders(spark, cfg) as (orders_valid, _):
        customers = enrich_customers(spark.table(cfg.table(C.RAW_CUSTOMERS)), orders_valid)
        products = enrich_products(spark.table(cfg.table(C.RAW_PRODUCTS)), orders_valid)

        write_table(customers, cfg.table(C.ENRICHED_CUSTOMERS), cfg.table_format)
        write_table(products, cfg.table(C.ENRICHED_PRODUCTS), cfg.table_format)
    return {
        C.ENRICHED_CUSTOMERS: spark.table(cfg.table(C.ENRICHED_CUSTOMERS)).count(),
        C.ENRICHED_PRODUCTS: spark.table(cfg.table(C.ENRICHED_PRODUCTS)).count(),
    }


def _check_quarantine_ratio(rejected: int, valid: int, cfg: C.PipelineConfig) -> None:
    total = rejected + valid
    ratio = rejected / total if total else 0.0
    if ratio > cfg.max_quarantine_ratio:
        raise DataQualityError(
            f"{rejected} of {total} order lines ({ratio:.1%}) failed data-quality rules, "
            f"above the limit of {cfg.max_quarantine_ratio:.1%}. See table "
            f"{cfg.table(C.QUARANTINE_ORDERS)}; enriched_orders was not updated."
        )


# Task 3 -----------------------------------------------------------------------
def build_enriched_orders(spark: SparkSession, cfg: C.PipelineConfig) -> Dict[str, int]:
    """Enriched orders, plus a quarantine table for rows that fail DQ rules.

    Raises DataQualityError, after writing the quarantine table but before writing
    enriched_orders, if more than ``cfg.max_quarantine_ratio`` of the lines fail.
    """
    with _clean_orders(spark, cfg) as (orders_valid, orders_rejected):
        write_table(orders_rejected, cfg.table(C.QUARANTINE_ORDERS), cfg.table_format)
        _check_quarantine_ratio(
            spark.table(cfg.table(C.QUARANTINE_ORDERS)).count(), orders_valid.count(), cfg
        )

        enriched = enrich_orders(
            orders_valid,
            spark.table(cfg.table(C.ENRICHED_CUSTOMERS)),
            spark.table(cfg.table(C.ENRICHED_PRODUCTS)),
        )
        write_table(enriched, cfg.table(C.ENRICHED_ORDERS), cfg.table_format)

    written = spark.table(cfg.table(C.ENRICHED_ORDERS))
    stats = {
        C.ENRICHED_ORDERS: written.count(),
        C.QUARANTINE_ORDERS: spark.table(cfg.table(C.QUARANTINE_ORDERS)).count(),
        "unknown_product_lines": written.filter(F.col("category") == C.UNKNOWN).count(),
        "unknown_customer_lines": written.filter(F.col("customer_name") == C.UNKNOWN).count(),
    }
    if stats[C.QUARANTINE_ORDERS]:
        logger.warning("%d order lines quarantined", stats[C.QUARANTINE_ORDERS])
    if stats["unknown_product_lines"]:
        logger.warning(
            "%d order lines reference products missing from the product master",
            stats["unknown_product_lines"],
        )
    return stats


# Task 4 -----------------------------------------------------------------------
def build_aggregate(spark: SparkSession, cfg: C.PipelineConfig) -> Dict[str, int]:
    agg = build_profit_aggregate(spark.table(cfg.table(C.ENRICHED_ORDERS)))
    write_table(agg, cfg.table(C.AGG_PROFIT), cfg.table_format)
    return {C.AGG_PROFIT: spark.table(cfg.table(C.AGG_PROFIT)).count()}


# Task 5 -----------------------------------------------------------------------
def sql_aggregates(spark: SparkSession, cfg: C.PipelineConfig) -> Dict[str, DataFrame]:
    return run_profit_queries(spark, cfg.table(C.AGG_PROFIT))


def run_all(spark: SparkSession, cfg: C.PipelineConfig) -> Dict[str, int]:
    """Run tasks 1-4 end to end and return row counts / DQ stats."""
    stats: Dict[str, int] = {}
    stats.update(build_raw_tables(spark, cfg))
    stats.update(build_enriched_dimensions(spark, cfg))
    stats.update(build_enriched_orders(spark, cfg))
    stats.update(build_aggregate(spark, cfg))
    return stats
