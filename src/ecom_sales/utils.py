"""Generic DataFrame helpers."""

import re
from typing import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ecom_sales.exceptions import SchemaValidationError


def to_snake_case(name: str) -> str:
    """'Sub-Category' -> 'sub_category', 'Price per product' -> 'price_per_product'."""
    name = re.sub(r"[^0-9a-zA-Z]+", "_", name.strip())
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)  # camelCase -> camel_Case
    return re.sub(r"_+", "_", name).strip("_").lower()


def standardize_columns(df: DataFrame) -> DataFrame:
    """Rename all columns to snake_case (Delta does not allow spaces by default).

    Raises SchemaValidationError if two source columns map to the same name
    (e.g. ``Product ID`` and ``product_id``); otherwise a later select would fail
    with an unclear "ambiguous reference" error.
    """
    names = [to_snake_case(c) for c in df.columns]
    clashes = sorted({n for n in names if names.count(n) > 1})
    if clashes:
        sources = [c for c, n in zip(df.columns, names) if n in clashes]
        raise SchemaValidationError(
            f"Columns {sources} all map to {clashes} after standardising names"
        )
    return df.toDF(*names)


def validate_columns(df: DataFrame, required: Iterable[str], context: str) -> None:
    """Raise SchemaValidationError if any required column is missing."""
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise SchemaValidationError(
            f"{context}: missing required column(s) {missing}; found {sorted(df.columns)}"
        )


def add_ingestion_metadata(df: DataFrame, source_file: str) -> DataFrame:
    """Add lineage columns to a raw DataFrame."""
    return df.withColumn("_source_file", F.lit(source_file)).withColumn(
        "_ingested_at", F.current_timestamp()
    )


def trim_strings(df: DataFrame) -> DataFrame:
    """Trim every string column and turn empty strings into NULL."""
    cols = []
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            trimmed = F.trim(F.col(field.name))
            cols.append(F.when(trimmed == "", None).otherwise(trimmed).alias(field.name))
        else:
            cols.append(F.col(field.name))
    return df.select(*cols)
