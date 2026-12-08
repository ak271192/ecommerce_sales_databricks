"""Run the whole pipeline locally (Parquet tables instead of Delta) and print the
Task 5 SQL outputs.

    python scripts/run_local.py [--source-dir data] [--rows 20]

Requires Java 11 or 17 on PATH / JAVA_HOME.
"""

import argparse
import logging
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "src"))

from pyspark.sql import SparkSession  # noqa: E402

from ecom_sales import config as C  # noqa: E402
from ecom_sales import pipeline  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-dir", default=os.path.join(ROOT, "data"))
    parser.add_argument("--rows", type=int, default=20, help="rows to show per SQL output")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    spark = (
        SparkSession.builder.master("local[*]")
        .appName("ecom-sales-local")
        .config("spark.sql.warehouse.dir", os.path.join(ROOT, ".local_warehouse"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    cfg = C.PipelineConfig(source_dir=args.source_dir, database="ecommerce_sales", table_format="parquet")
    stats = pipeline.run_all(spark, cfg)
    print("\nRow counts / DQ stats")
    for key, value in stats.items():
        print(f"  {key:<24} {value:>8,}")

    for name, df in pipeline.sql_aggregates(spark, cfg).items():
        print(f"\n=== {name} ===")
        df.show(args.rows, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
