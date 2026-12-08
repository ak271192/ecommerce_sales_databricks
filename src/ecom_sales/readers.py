"""Readers for the three source datasets -> raw DataFrames.

Raw layer principles
--------------------
* Keep the data as delivered (no cleansing, no filtering). Customers and products
  are kept as strings so that bad values are never lost on read; typing happens in
  the enriched layer with ``try_cast``.
* Column names are standardised to snake_case (Delta-friendly).
* Lineage columns ``_source_file`` and ``_ingested_at`` are added.
* Missing / empty files or missing columns fail fast with a clear error.
"""

import os

import pandas as pd
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from ecom_sales.exceptions import DataSourceError
from ecom_sales.utils import add_ingestion_metadata, standardize_columns, validate_columns

CUSTOMER_COLUMNS = [
    "customer_id",
    "customer_name",
    "email",
    "phone",
    "address",
    "segment",
    "country",
    "city",
    "state",
    "postal_code",
    "region",
]

PRODUCT_COLUMNS = [
    "product_id",
    "category",
    "sub_category",
    "product_name",
    "state",
    "price_per_product",
]

# Orders.json is a JSON *array* with these keys. An explicit schema avoids a full
# inference pass over the file. Every field is read as a string, like the other
# raw tables: a badly typed value (e.g. ``"Quantity": 2.5``) is then kept as
# delivered instead of turning the whole record into NULLs, and typing happens in
# ``clean_orders`` with ``try_cast``. JSON numbers are kept as their exact source
# text ("0.30000000000000004"). Fields are matched by name, so column order in the
# file does not matter.
ORDER_SOURCE_FIELDS = [
    "Row ID",
    "Order ID",
    "Order Date",
    "Ship Date",
    "Ship Mode",
    "Customer ID",
    "Product ID",
    "Quantity",
    "Price",
    "Discount",
    "Profit",
]
_CORRUPT_RECORD = "_corrupt_record"
ORDERS_SOURCE_SCHEMA = StructType(
    [StructField(f, StringType()) for f in ORDER_SOURCE_FIELDS]
    + [StructField(_CORRUPT_RECORD, StringType())]
)

ORDER_COLUMNS = [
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
]


def _local_path(path: str) -> str:
    """pandas cannot read ``dbfs:/`` URIs; map them to the FUSE mount."""
    if path.startswith("dbfs:/"):
        return "/dbfs/" + path[len("dbfs:/"):].lstrip("/")
    return path


def _ensure_not_empty(df: DataFrame, path: str) -> DataFrame:
    if df.isEmpty():
        raise DataSourceError(f"Source file is empty: {path}")
    return df


def read_customers(spark: SparkSession, path: str) -> DataFrame:
    """Read Customer.xlsx.

    Spark has no built-in Excel reader, so the (small) workbook is read with
    pandas/openpyxl on the driver and converted. All values are read as strings so
    that e.g. postal codes keep their textual form. For very large workbooks use the
    ``com.crealytics:spark-excel`` library instead.
    """
    local = _local_path(path)
    if not os.path.exists(local):
        raise DataSourceError(f"Customer file not found: {path}")
    try:
        pdf = pd.read_excel(local, dtype=str, engine="openpyxl")
    except Exception as exc:  # corrupt / not an xlsx
        raise DataSourceError(f"Could not read customer file {path}: {exc}") from exc

    if pdf.empty:
        raise DataSourceError(f"Source file is empty: {path}")

    columns = [str(c) for c in pdf.columns]
    # Convert NaN -> None and build rows of plain Python strings.
    rows = [
        tuple(None if pd.isna(v) else str(v) for v in record)
        for record in pdf.itertuples(index=False, name=None)
    ]
    schema = StructType([StructField(c, StringType()) for c in columns])
    df = standardize_columns(spark.createDataFrame(rows, schema=schema))
    validate_columns(df, CUSTOMER_COLUMNS, f"Customers ({path})")
    return add_ingestion_metadata(df.select(*CUSTOMER_COLUMNS), path)


def read_products(spark: SparkSession, path: str) -> DataFrame:
    """Read Products.csv (header row, quoted fields may contain commas)."""
    try:
        df = (
            spark.read.option("header", True)
            .option("quote", '"')
            .option("escape", '"')
            .option("mode", "PERMISSIVE")
            .csv(path)  # no schema => every column is a string (no positional mapping risk)
        )
    except AnalysisException as exc:
        raise DataSourceError(f"Could not read product file {path}: {exc}") from exc

    df = standardize_columns(df)
    validate_columns(df, PRODUCT_COLUMNS, f"Products ({path})")
    _ensure_not_empty(df, path)
    return add_ingestion_metadata(df.select(*PRODUCT_COLUMNS), path)


def read_orders(spark: SparkSession, path: str) -> DataFrame:
    """Read Orders.json (a multi-line JSON array of order lines).

    A file that is not valid JSON (e.g. truncated during transfer) raises
    ``DataSourceError`` rather than loading as a row of NULLs.
    """
    try:
        df = (
            spark.read.option("multiLine", True)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", _CORRUPT_RECORD)
            .schema(ORDERS_SOURCE_SCHEMA)
            .json(path)
        )
        # Spark refuses a query on a raw JSON file that references only the corrupt
        # record column, so one real column is selected alongside it.
        corrupt = (
            df.select(_CORRUPT_RECORD, ORDER_SOURCE_FIELDS[0])
            .where(F.col(_CORRUPT_RECORD).isNotNull())
            .limit(1)
            .collect()
        )
    except AnalysisException as exc:
        raise DataSourceError(f"Could not read orders file {path}: {exc}") from exc
    if corrupt:
        snippet = corrupt[0][_CORRUPT_RECORD][:200]
        raise DataSourceError(f"Orders file {path} is not valid JSON near: {snippet!r}")

    df = standardize_columns(df.drop(_CORRUPT_RECORD))
    validate_columns(df, ORDER_COLUMNS, f"Orders ({path})")
    _ensure_not_empty(df, path)
    return add_ingestion_metadata(df.select(*ORDER_COLUMNS), path)
