import pytest

from ecom_sales.exceptions import SchemaValidationError
from ecom_sales.utils import standardize_columns, to_snake_case, trim_strings, validate_columns


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("Customer ID", "customer_id"),
        ("Sub-Category", "sub_category"),
        ("Price per product", "price_per_product"),
        ("Postal Code", "postal_code"),
        ("email", "email"),
        ("  Row ID ", "row_id"),
        ("orderDate", "order_date"),
        ("CustomerID", "customer_id"),
        ("\ufeffProduct ID", "product_id"),  # byte-order mark from an Excel CSV export
        ("Price (USD)", "price_usd"),
    ],
)
def test_to_snake_case(raw, expected):
    assert to_snake_case(raw) == expected


def test_standardize_columns(spark):
    df = spark.createDataFrame([(1, "a")], "`Row ID` int, `Sub-Category` string")
    assert standardize_columns(df).columns == ["row_id", "sub_category"]


def test_standardize_columns_rejects_names_that_clash(spark):
    df = spark.createDataFrame([(1, 2)], "`Customer ID` int, `customer_id` int")
    with pytest.raises(SchemaValidationError, match="Customer ID"):
        standardize_columns(df)


def test_validate_columns_passes_when_present(spark):
    df = spark.createDataFrame([(1, 2)], "a int, b int")
    validate_columns(df, ["a"], "ctx")  # no exception


def test_validate_columns_lists_missing_columns(spark):
    df = spark.createDataFrame([(1,)], "a int")
    with pytest.raises(SchemaValidationError, match=r"ctx: missing required column\(s\) \['b', 'c'\]"):
        validate_columns(df, ["a", "b", "c"], "ctx")


def test_trim_strings_trims_and_nulls_blanks_but_keeps_other_types(spark):
    df = spark.createDataFrame([("  x ", "   ", None, 5)], "a string, b string, c string, n int")
    row = trim_strings(df).collect()[0]
    assert (row.a, row.b, row.c, row.n) == ("x", None, None, 5)
