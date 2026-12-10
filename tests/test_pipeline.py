"""End-to-end tests: source files -> raw -> enriched -> aggregate -> SQL."""

import dataclasses
import json
import logging
import os
import subprocess
import sys
from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal
from unittest.mock import MagicMock

import pandas as pd
import pytest

from ecom_sales import config as C
from ecom_sales import pipeline
from ecom_sales.exceptions import DataQualityError, DataSourceError
from ecom_sales.writers import write_table

DATA_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data"))


def _write_sources(folder):
    pd.DataFrame(
        {
            "Customer ID": ["C1", "C2"],
            "Customer Name": ["Gary567 Hansen", None],
            "email": ["g@x.com", "n@x.com"],
            "phone": ["1", "2"],
            "address": ["a", "b"],
            "Segment": ["Consumer", "Corporate"],
            "Country": ["United States", "United States"],
            "City": ["Austin", "Dallas"],
            "State": ["Texas", "Texas"],
            "Postal Code": [73301, 75201],
            "Region": ["Central", "Central"],
        }
    ).to_excel(folder / C.CUSTOMERS_FILE, index=False)

    (folder / C.PRODUCTS_FILE).write_text(
        "Product ID,Category,Sub-Category,Product Name,State,Price per product\n"
        'P1,Furniture,Chairs,"Chair, Black",Texas,10\n'
        "P1,Furniture,Chairs,Chair Grey,Ohio,11\n"
        "P2,Technology,Phones,Phone,Texas,100\n"
    )

    def line(row_id, date, cust, prod, profit, qty=1):
        return {
            "Row ID": row_id, "Order ID": f"O{row_id}", "Order Date": date,
            "Ship Date": date, "Ship Mode": "Same Day", "Customer ID": cust,
            "Product ID": prod, "Quantity": qty, "Price": 10.0, "Discount": 0.0,
            "Profit": profit,
        }

    orders = [
        line(1, "1/1/2016", "C1", "P1", 10.004),
        line(2, "2/2/2016", "C1", "P2", -2.5),
        line(3, "3/3/2017", "C2", "P1", 0.30000000000000004),
        line(4, "4/4/2017", "C2", "P404", 4.0),  # product not in master
        line(5, "31/4/2017", "C2", "P2", 99.0),  # invalid date -> quarantine
    ]
    (folder / C.ORDERS_FILE).write_text(json.dumps(orders, indent=2))


@pytest.fixture
def landing(tmp_path):
    """A source folder holding the three small sample files. Tests may edit them
    before running the pipeline."""
    src = tmp_path / "landing"
    src.mkdir()
    _write_sources(src)
    return src


@pytest.fixture
def cfg(landing):
    # The sample has 1 bad line out of 5 (20%), so the quarantine limit is raised.
    return C.PipelineConfig(source_dir=str(landing), database="ecom_e2e",
                            table_format="parquet", max_quarantine_ratio=0.25)


def test_run_all_end_to_end(spark, cfg):
    stats = pipeline.run_all(spark, cfg)

    assert stats[C.RAW_CUSTOMERS] == 2
    assert stats[C.RAW_PRODUCTS] == 3
    assert stats[C.RAW_ORDERS] == 5
    assert stats[C.ENRICHED_CUSTOMERS] == 2
    assert stats[C.ENRICHED_PRODUCTS] == 2
    assert stats[C.ENRICHED_ORDERS] == 4
    assert stats[C.QUARANTINE_ORDERS] == 1
    assert stats["unknown_product_lines"] == 1
    # C2 has a NULL name in the source -> its two valid lines (3, 4) show "Unknown"
    assert stats["unknown_customer_lines"] == 2

    by_year = {
        r.order_year: r.total_profit
        for r in pipeline.sql_aggregates(spark, cfg)["profit_by_year"].collect()
    }
    assert by_year == {2016: Decimal("7.50"), 2017: Decimal("4.30")}

    customer = spark.table(cfg.table(C.ENRICHED_CUSTOMERS)).filter("customer_id = 'C1'").collect()[0]
    assert customer.customer_name == "Gary Hansen"


def test_run_all_is_idempotent(spark, cfg):
    first = pipeline.run_all(spark, cfg)
    second = pipeline.run_all(spark, cfg)
    assert first == second


def test_run_all_logs_quarantine_and_unknown_product_warnings(spark, cfg, caplog):
    with caplog.at_level(logging.WARNING, logger="ecom_sales.pipeline"):
        pipeline.run_all(spark, cfg)
    messages = [r.getMessage() for r in caplog.records]
    assert "1 order lines quarantined" in messages
    assert "1 order lines reference products missing from the product master" in messages


def test_run_all_when_every_order_fails_validation(spark, landing, cfg):
    orders = json.loads((landing / C.ORDERS_FILE).read_text())
    for o in orders:
        o["Quantity"] = 0
    (landing / C.ORDERS_FILE).write_text(json.dumps(orders))

    stats = pipeline.run_all(spark, dataclasses.replace(cfg, max_quarantine_ratio=1.0))

    assert stats[C.RAW_ORDERS] == 5
    assert stats[C.QUARANTINE_ORDERS] == 5
    assert stats[C.ENRICHED_ORDERS] == 0
    assert stats[C.AGG_PROFIT] == 0
    assert stats[C.ENRICHED_CUSTOMERS] == 2  # dimensions still built, with zero metrics
    assert all(df.count() == 0 for df in pipeline.sql_aggregates(spark, cfg).values())


def test_run_all_with_a_clean_delivery_quarantines_nothing(spark, landing, cfg, caplog):
    orders = json.loads((landing / C.ORDERS_FILE).read_text())
    (landing / C.ORDERS_FILE).write_text(json.dumps(orders[:4]))  # drop the bad line
    with caplog.at_level(logging.WARNING, logger="ecom_sales.pipeline"):
        stats = pipeline.run_all(spark, dataclasses.replace(cfg, max_quarantine_ratio=0.0))
    assert stats[C.QUARANTINE_ORDERS] == 0
    assert not any("quarantined" in r.getMessage() for r in caplog.records)


def test_run_local_script_can_be_run_twice(landing, tmp_path):
    """Each run starts a new Spark session, whose catalog does not know the tables
    left on disk by the previous run."""
    script = os.path.join(os.path.dirname(DATA_DIR), "scripts", "run_local.py")
    cmd = [sys.executable, script, "--source-dir", str(landing), "--rows", "1",
           "--warehouse-dir", str(tmp_path / "warehouse"), "--max-quarantine-ratio", "0.5"]
    for attempt in (1, 2):
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        assert result.returncode == 0, f"run {attempt} failed:\n{result.stderr[-2000:]}"
        assert "profit_by_year" in result.stdout


def test_default_quarantine_limit_is_five_percent():
    assert C.PipelineConfig(source_dir="/x").max_quarantine_ratio == 0.05


def test_run_all_fails_when_too_many_lines_are_quarantined(spark, cfg):
    strict = dataclasses.replace(cfg, max_quarantine_ratio=0.1)  # sample: 1 of 5 = 20%
    with pytest.raises(DataQualityError, match=r"1 of 5 order lines \(20\.0%\)"):
        pipeline.run_all(spark, strict)
    # The quarantine table is still written so the bad lines can be investigated.
    assert spark.table(cfg.table(C.QUARANTINE_ORDERS)).count() == 1


def _persisted_rdd_count(spark):
    return spark.sparkContext._jsc.getPersistentRDDs().size()


@pytest.fixture
def written_plans(monkeypatch):
    """Record the physical plan of every DataFrame the pipeline writes."""
    plans = {}
    real_write = pipeline.write_table

    def spy(df, table, *args, **kwargs):
        plans[table.split(".")[-1]] = df._jdf.queryExecution().executedPlan().toString()
        real_write(df, table, *args, **kwargs)

    monkeypatch.setattr(pipeline, "write_table", spy)
    return plans


@pytest.mark.parametrize(
    "table",
    [C.ENRICHED_CUSTOMERS, C.ENRICHED_PRODUCTS, C.QUARANTINE_ORDERS, C.ENRICHED_ORDERS],
)
def test_each_step_cleans_the_order_lines_only_once(spark, cfg, written_plans, table):
    # Every table a step writes must read one stored copy of the checked lines;
    # otherwise each write (and the quarantine-ratio count) repeats the dedupe,
    # windows and joins.
    pipeline.build_raw_tables(spark, cfg)
    pipeline.build_enriched_dimensions(spark, cfg)
    pipeline.build_enriched_orders(spark, cfg)

    assert "InMemoryTableScan" in written_plans[table]
    assert _persisted_rdd_count(spark) == 0  # the stored copy is released


def test_stored_order_lines_are_released_when_the_quarantine_limit_stops_the_job(spark, cfg):
    strict = dataclasses.replace(cfg, max_quarantine_ratio=0.1)
    pipeline.build_raw_tables(spark, strict)
    pipeline.build_enriched_dimensions(spark, strict)
    with pytest.raises(DataQualityError):
        pipeline.build_enriched_orders(spark, strict)
    assert _persisted_rdd_count(spark) == 0


def test_run_all_quarantines_lines_priced_far_above_the_list_price(spark, landing, cfg):
    orders = json.loads((landing / C.ORDERS_FILE).read_text())
    orders[0]["Price"] = 10.0 * 1000  # P1 lists at 10-11: decimal point lost
    (landing / C.ORDERS_FILE).write_text(json.dumps(orders))

    stats = pipeline.run_all(spark, dataclasses.replace(cfg, max_quarantine_ratio=0.5))

    assert stats[C.QUARANTINE_ORDERS] == 2
    errors = [r.dq_errors for r in spark.table(cfg.table(C.QUARANTINE_ORDERS))
              .filter("row_id = 1").collect()]
    assert errors == [["price far above list price"]]


def test_run_all_fails_fast_on_a_truncated_orders_file(spark, landing, cfg):
    text = (landing / C.ORDERS_FILE).read_text()
    (landing / C.ORDERS_FILE).write_text(text[: len(text) // 2])
    with pytest.raises(DataSourceError, match="not valid JSON"):
        pipeline.run_all(spark, cfg)


# --------------------------------------------------------------------------
# Config and writers
# --------------------------------------------------------------------------
@pytest.mark.parametrize("source_dir", ["/Volumes/main/ecom/landing", "/Volumes/main/ecom/landing/"])
def test_config_source_path_ignores_trailing_slash(source_dir):
    cfg = C.PipelineConfig(source_dir=source_dir)
    assert cfg.source(C.ORDERS_FILE) == "/Volumes/main/ecom/landing/Orders.json"


def test_config_table_supports_catalog_and_schema():
    cfg = C.PipelineConfig(source_dir="/x", database="main.ecommerce")
    assert cfg.table(C.AGG_PROFIT) == "main.ecommerce.agg_profit"


@pytest.mark.parametrize(
    "table_format, mode, expect_overwrite_schema",
    [("delta", "overwrite", True), ("delta", "append", False), ("parquet", "overwrite", False)],
)
def test_write_table_sets_overwrite_schema_only_for_delta_overwrite(
    table_format, mode, expect_overwrite_schema
):
    # Delta is not available locally, so the DataFrameWriter is mocked.
    df = MagicMock()
    writer = df.write.format.return_value.mode.return_value
    writer.option.return_value = writer

    write_table(df, "db.t", table_format, mode)

    df.write.format.assert_called_once_with(table_format)
    df.write.format.return_value.mode.assert_called_once_with(mode)
    if expect_overwrite_schema:
        writer.option.assert_called_once_with("overwriteSchema", "true")
    else:
        writer.option.assert_not_called()
    writer.saveAsTable.assert_called_once_with("db.t")


# --------------------------------------------------------------------------
# Integration: the real files from the shared drive (skipped if not present)
# --------------------------------------------------------------------------
def _real_files_present():
    return all(
        os.path.exists(os.path.join(DATA_DIR, f))
        for f in (C.CUSTOMERS_FILE, C.PRODUCTS_FILE, C.ORDERS_FILE)
    )


@pytest.mark.integration
@pytest.mark.skipif(not _real_files_present(), reason="source files not in data/")
def test_real_data_reconciles_with_independent_python_calculation(spark):
    cfg = C.PipelineConfig(source_dir=DATA_DIR, database="ecom_real", table_format="parquet")
    stats = pipeline.run_all(spark, cfg)

    with open(os.path.join(DATA_DIR, C.ORDERS_FILE)) as fh:
        source_orders = json.load(fh)
    products = pd.read_csv(os.path.join(DATA_DIR, C.PRODUCTS_FILE))
    customers = pd.read_excel(os.path.join(DATA_DIR, C.CUSTOMERS_FILE))

    # Lines the pipeline must quarantine, identified without Spark: profit outside
    # [-5 x price, price], or a unit price over 20x the product's highest list price.
    list_price = products.groupby("Product ID")["Price per product"].max().to_dict()

    def implausible(o):
        if o["Profit"] > o["Price"] or o["Profit"] < -5 * o["Price"]:
            return True
        lp = list_price.get(o["Product ID"])
        return lp is not None and o["Price"] > 20 * lp * o["Quantity"]

    kept = [o for o in source_orders if not implausible(o)]

    # Expected profit by year: round each kept line half-up to 2 dp, then sum.
    expected = defaultdict(Decimal)
    for o in kept:
        year = int(o["Order Date"].split("/")[2])
        expected[year] += Decimal(str(o["Profit"])).quantize(Decimal("0.01"), ROUND_HALF_UP)

    assert stats[C.RAW_ORDERS] == len(source_orders)
    assert stats[C.QUARANTINE_ORDERS] == len(source_orders) - len(kept) == 31
    assert stats[C.ENRICHED_ORDERS] == len(kept)
    assert stats[C.ENRICHED_CUSTOMERS] == customers["Customer ID"].nunique()
    assert stats[C.ENRICHED_PRODUCTS] == products["Product ID"].nunique()
    known = set(products["Product ID"])
    assert stats["unknown_product_lines"] == sum(o["Product ID"] not in known for o in kept)

    results = pipeline.sql_aggregates(spark, cfg)
    actual = {r.order_year: r.total_profit for r in results["profit_by_year"].collect()}
    assert actual == dict(expected)

    grand_total = sum(expected.values())
    for name, df in results.items():
        assert sum(r.total_profit for r in df.collect()) == grand_total, name
