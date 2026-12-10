"""Shared fixtures: a local SparkSession and builders for raw test data."""

import os
import sys
from datetime import date  # noqa: F401  (re-exported for tests)

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

RAW_ORDERS_DDL = (
    "row_id long, order_id string, order_date string, ship_date string, ship_mode string, "
    "customer_id string, product_id string, quantity long, price double, discount double, "
    "profit double"
)
# Orders as read_orders delivers them: every value a string.
RAW_STRING_ORDERS_DDL = ", ".join(f"{c.split()[0]} string" for c in RAW_ORDERS_DDL.split(", "))
RAW_CUSTOMERS_DDL = (
    "customer_id string, customer_name string, email string, phone string, address string, "
    "segment string, country string, city string, state string, postal_code string, "
    "region string"
)
RAW_PRODUCTS_DDL = (
    "product_id string, category string, sub_category string, product_name string, "
    "state string, price_per_product string"
)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("ecom-sales-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def order(
    row_id=1,
    order_id=None,
    order_date="21/8/2016",
    ship_date="25/8/2016",
    ship_mode="Standard Class",
    customer_id="C1",
    product_id="P1",
    quantity=1,
    price=10.0,
    discount=0.0,
    profit=1.0,
):
    """One raw order line (tuple in RAW_ORDERS_DDL order) with sensible defaults.

    Unless given, each line gets its own order_id (from row_id), so lines that
    differ in customer, date or ship mode do not form an inconsistent order.
    """
    if order_id is None:
        order_id = f"CA-2016-{row_id}"
    return (
        row_id, order_id, order_date, ship_date, ship_mode, customer_id,
        product_id, quantity, price, discount, profit,
    )


def string_order(**fields):
    """One raw order line as read_orders delivers it (every value a string)."""
    return tuple(None if v is None else str(v) for v in order(**fields))


def customer(customer_id="C1", customer_name="Alice Smith", country="United States", **kw):
    values = {
        "email": "Alice@Example.com",
        "phone": "555-0100",
        "address": "1 Main St",
        "segment": "Consumer",
        "city": "Austin",
        "state": "Texas",
        "postal_code": "73301",
        "region": "Central",
    }
    values.update(kw)
    return (
        customer_id, customer_name, values["email"], values["phone"], values["address"],
        values["segment"], country, values["city"], values["state"],
        values["postal_code"], values["region"],
    )


def product(product_id="P1", category="Furniture", sub_category="Chairs",
            product_name="Chair A", state="Texas", price_per_product="10.0"):
    return (product_id, category, sub_category, product_name, state, price_per_product)


@pytest.fixture
def make_orders(spark):
    return lambda rows: spark.createDataFrame(rows, RAW_ORDERS_DDL)


@pytest.fixture
def make_string_orders(spark):
    return lambda rows: spark.createDataFrame(rows, RAW_STRING_ORDERS_DDL)


@pytest.fixture
def ansi_mode(spark, request):
    """Set Spark's ANSI mode for one test and restore it afterwards.

    On by default (as on Databricks serverless). To run a test with it both off
    and on: ``@pytest.mark.parametrize("ansi_mode", [False, True], indirect=True)``.
    """
    key = "spark.sql.ansi.enabled"
    previous = spark.conf.get(key)
    enabled = getattr(request, "param", True)
    spark.conf.set(key, str(enabled).lower())
    yield enabled
    spark.conf.set(key, previous)


@pytest.fixture
def make_customers(spark):
    return lambda rows: spark.createDataFrame(rows, RAW_CUSTOMERS_DDL)


@pytest.fixture
def make_products(spark):
    return lambda rows: spark.createDataFrame(rows, RAW_PRODUCTS_DDL)
