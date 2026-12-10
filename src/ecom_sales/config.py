"""Pipeline configuration and table names."""

from dataclasses import dataclass

# ---------------------------------------------------------------------------
# Logical table names (prefixed with the database / schema at runtime)
# ---------------------------------------------------------------------------
RAW_CUSTOMERS = "raw_customers"
RAW_PRODUCTS = "raw_products"
RAW_ORDERS = "raw_orders"

ENRICHED_CUSTOMERS = "enriched_customers"
ENRICHED_PRODUCTS = "enriched_products"
ENRICHED_ORDERS = "enriched_orders"

QUARANTINE_ORDERS = "quarantine_orders"

AGG_PROFIT = "agg_profit"

# ---------------------------------------------------------------------------
# Source file names (as delivered in the shared drive)
# ---------------------------------------------------------------------------
CUSTOMERS_FILE = "Customer.xlsx"
PRODUCTS_FILE = "Products.csv"
ORDERS_FILE = "Orders.json"

# Value used for dimension attributes that cannot be resolved
# (e.g. an order whose product_id is not in the product master).
UNKNOWN = "Unknown"

# Source date format, e.g. "21/8/2016" (day/month/year, no zero padding).
SOURCE_DATE_FORMAT = "d/M/yyyy"

# Dates before this (or after today) are treated as invalid. The source data
# covers 2014-2017; values such as "1/1/0000" are data-entry errors, not orders.
EARLIEST_VALID_DATE = "2000-01-01"

# Ship modes used in the source; any other value is quarantined.
SHIP_MODES = ("Standard Class", "Second Class", "First Class", "Same Day")

# Plausibility limits for order lines. In the source data the genuine lines stay
# far inside them (worst loss 2.76x the line price, highest unit price 5x the list
# price); the lines outside them have lost their decimal point (54.04 -> 5404).
MAX_LOSS_TO_PRICE = 5  # profit may not be below -5 x price
MAX_PRICE_TO_LIST_PRICE = 20  # unit price may not exceed 20 x the list price


@dataclass(frozen=True)
class PipelineConfig:
    """Runtime configuration.

    Attributes:
        source_dir: Folder containing the three source files. On Databricks use
            a Unity Catalog volume, e.g. ``/Volumes/main/ecommerce/landing``.
        database: Target schema. Use ``catalog.schema`` on Unity Catalog.
        table_format: ``delta`` on Databricks; ``parquet`` for local runs.
        max_quarantine_ratio: The job fails if a larger share of order lines is
            quarantined, since a broken delivery would otherwise produce quietly
            wrong numbers.
    """

    source_dir: str
    database: str = "ecommerce_sales"
    table_format: str = "delta"
    max_quarantine_ratio: float = 0.05

    def table(self, name: str) -> str:
        return f"{self.database}.{name}"

    def source(self, file_name: str) -> str:
        return f"{self.source_dir.rstrip('/')}/{file_name}"
