"""Table writers."""

import logging

from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)


def write_table(df: DataFrame, table: str, table_format: str = "delta", mode: str = "overwrite") -> None:
    """Write ``df`` as a managed table.

    Full overwrite keeps every run idempotent (re-running the job gives the same
    result). For incremental loads, switch raw tables to append / Auto Loader and
    enriched tables to Delta MERGE on their business key.
    """
    writer = df.write.format(table_format).mode(mode)
    if table_format == "delta" and mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(table)
    logger.info("Wrote table %s (%s, mode=%s)", table, table_format, mode)
