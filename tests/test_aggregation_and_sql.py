from decimal import Decimal

import pytest

from ecom_sales.aggregation import AGG_KEYS, build_profit_aggregate
from ecom_sales.exceptions import SchemaValidationError
from ecom_sales.sql_queries import PROFIT_QUERIES, get_query, run_profit_queries

ENRICHED_DDL = (
    "order_year int, category string, sub_category string, customer_id string, "
    "customer_name string, quantity long, profit decimal(18,2)"
)

D = Decimal


@pytest.fixture
def enriched(spark):
    rows = [
        # year, category,     sub_cat,    cust, name,    qty, profit
        (2016, "Furniture", "Chairs", "C1", "Alice", 1, D("10.10")),
        (2016, "Furniture", "Chairs", "C1", "Alice", 2, D("-3.05")),
        (2016, "Furniture", "Tables", "C1", "Alice", 1, D("5.00")),
        (2016, "Technology", "Phones", "C2", "Bob", 4, D("20.00")),
        (2017, "Furniture", "Chairs", "C1", "Alice", 1, D("1.11")),
        (2017, "Unknown", "Unknown", "C2", "Bob", 1, D("-7.50")),
        (2017, "Technology", "Phones", "C3", "Alice", 1, D("2.22")),  # same name, other id
    ]
    return spark.createDataFrame(rows, ENRICHED_DDL)


@pytest.fixture
def agg_view(spark, enriched):
    build_profit_aggregate(enriched).createOrReplaceTempView("agg_profit_test")
    return "agg_profit_test"


# ----------------------------------------------------------- aggregate -------
def test_aggregate_grain_and_sums(enriched):
    out = {
        tuple(r[k] for k in AGG_KEYS): r
        for r in build_profit_aggregate(enriched).collect()
    }
    assert len(out) == 6  # the two 2016/Furniture/Chairs/C1 lines collapse
    chairs = out[(2016, "Furniture", "Chairs", "C1", "Alice")]
    assert chairs.total_profit == D("7.05")
    assert chairs.total_quantity == 3
    assert chairs.order_line_count == 2
    assert out[(2017, "Unknown", "Unknown", "C2", "Bob")].total_profit == D("-7.50")


def test_aggregate_type_and_total_is_preserved(enriched):
    agg = build_profit_aggregate(enriched)
    assert dict(agg.dtypes)["total_profit"] == "decimal(18,2)"
    assert sum(r.total_profit for r in agg.collect()) == sum(r.profit for r in enriched.collect())


def test_aggregate_requires_columns(spark):
    with pytest.raises(SchemaValidationError):
        build_profit_aggregate(spark.createDataFrame([(1,)], "order_year int"))


# ----------------------------------------------------------------- SQL -------
def test_profit_by_year(spark, agg_view):
    rows = spark.sql(get_query("profit_by_year", agg_view)).collect()
    assert [(r.order_year, r.total_profit) for r in rows] == [(2016, D("32.05")), (2017, D("-4.17"))]


def test_profit_by_year_and_category(spark, agg_view):
    rows = spark.sql(get_query("profit_by_year_category", agg_view)).collect()
    assert [(r.order_year, r.category, r.total_profit) for r in rows] == [
        (2016, "Furniture", D("12.05")),
        (2016, "Technology", D("20.00")),
        (2017, "Furniture", D("1.11")),
        (2017, "Technology", D("2.22")),
        (2017, "Unknown", D("-7.50")),
    ]


def test_profit_by_customer_keeps_same_name_customers_apart(spark, agg_view):
    rows = spark.sql(get_query("profit_by_customer", agg_view)).collect()
    assert [(r.customer_id, r.customer_name, r.total_profit) for r in rows] == [
        ("C1", "Alice", D("13.16")),
        ("C2", "Bob", D("12.50")),
        ("C3", "Alice", D("2.22")),
    ]


def test_profit_by_customer_and_year(spark, agg_view):
    rows = spark.sql(get_query("profit_by_customer_year", agg_view)).collect()
    assert [(r.customer_id, r.order_year, r.total_profit) for r in rows] == [
        ("C1", 2016, D("12.05")),
        ("C1", 2017, D("1.11")),
        ("C2", 2016, D("20.00")),
        ("C2", 2017, D("-7.50")),
        ("C3", 2017, D("2.22")),
    ]


def test_every_sql_output_reconciles_to_total_profit(spark, agg_view, enriched):
    expected = sum(r.profit for r in enriched.collect())
    results = run_profit_queries(spark, agg_view)
    assert set(results) == set(PROFIT_QUERIES)
    for name, df in results.items():
        assert sum(r.total_profit for r in df.collect()) == expected, name


def test_get_query_unknown_name_raises():
    with pytest.raises(KeyError, match="Unknown query"):
        get_query("profit_by_planet", "t")


def test_aggregate_and_queries_on_empty_input(spark):
    empty = spark.createDataFrame([], ENRICHED_DDL)
    agg = build_profit_aggregate(empty)
    assert agg.count() == 0
    agg.createOrReplaceTempView("agg_profit_empty")
    results = run_profit_queries(spark, "agg_profit_empty")
    assert set(results) == set(PROFIT_QUERIES)
    assert all(df.count() == 0 for df in results.values())


def test_get_query_accepts_catalog_schema_table_names():
    sql = get_query("profit_by_year", "main.ecommerce.agg_profit")
    assert "FROM main.ecommerce.agg_profit" in sql
