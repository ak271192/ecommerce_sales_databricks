import json

import pandas as pd
import pytest

from ecom_sales.exceptions import DataSourceError, SchemaValidationError
from ecom_sales.readers import (
    CUSTOMER_COLUMNS,
    ORDER_COLUMNS,
    PRODUCT_COLUMNS,
    _local_path,
    read_customers,
    read_orders,
    read_products,
)

METADATA = ["_source_file", "_ingested_at"]


@pytest.fixture
def products_csv(tmp_path):
    return tmp_path / "Products.csv"


@pytest.fixture
def orders_json(tmp_path):
    return tmp_path / "Orders.json"


@pytest.fixture
def customers_xlsx(tmp_path):
    return tmp_path / "Customer.xlsx"


# ---------------------------------------------------------------- products ---
def test_read_products_handles_quoted_commas_and_standardises_columns(spark, products_csv):
    products_csv.write_text(
        "Product ID,Category,Sub-Category,Product Name,State,Price per product\n"
        'FUR-CH-1,Furniture,Chairs,"Leather Task Chair, Black",New York,81.882\n'
        'OFF-BI-2,Office Supplies,Binders,"12"" Ring Binder",Texas,4.25\n'
    )
    df = read_products(spark, str(products_csv))

    assert df.columns == PRODUCT_COLUMNS + METADATA
    rows = {r.product_id: r for r in df.collect()}
    assert rows["FUR-CH-1"].product_name == "Leather Task Chair, Black"
    assert rows["FUR-CH-1"].price_per_product == "81.882"  # raw stays string
    assert rows["OFF-BI-2"].product_name == '12" Ring Binder'
    assert rows["OFF-BI-2"].sub_category == "Binders"
    assert rows["FUR-CH-1"]._source_file == str(products_csv)


def test_read_products_missing_column_raises(spark, products_csv):
    products_csv.write_text("Product ID,Product Name\nP1,Chair\n")
    with pytest.raises(SchemaValidationError, match="category"):
        read_products(spark, str(products_csv))


def test_read_products_header_only_file_raises(spark, products_csv):
    products_csv.write_text("Product ID,Category,Sub-Category,Product Name,State,Price per product\n")
    with pytest.raises(DataSourceError, match="empty"):
        read_products(spark, str(products_csv))


def test_read_products_header_with_byte_order_mark(spark, products_csv):
    products_csv.write_text(
        "Product ID,Category,Sub-Category,Product Name,State,Price per product\n"
        "P1,Furniture,Chairs,Chair,Texas,10\n",
        encoding="utf-8-sig",  # Excel's "CSV UTF-8" export adds a BOM
    )
    df = read_products(spark, str(products_csv))
    assert df.columns[0] == "product_id"
    assert df.collect()[0].product_id == "P1"


def test_read_products_columns_clashing_after_snake_case_raise(spark, products_csv):
    products_csv.write_text(
        "Product ID,product_id,Category,Sub-Category,Product Name,State,Price per product\n"
        "P1,P1,Furniture,Chairs,Chair,Texas,10\n"
    )
    with pytest.raises(SchemaValidationError, match="product_id"):
        read_products(spark, str(products_csv))


def test_read_products_missing_file_raises(spark, products_csv):  # never written
    with pytest.raises(DataSourceError):
        read_products(spark, str(products_csv))


# ------------------------------------------------------------------ orders ---
def _write_orders(path, records):
    path.write_text(json.dumps(records, indent=2))


def test_read_orders_reads_multiline_json_array_as_exact_strings(spark, orders_json):
    _write_orders(
        orders_json,
        [
            {
                "Row ID": 1, "Order ID": "CA-2016-122581", "Order Date": "21/8/2016",
                "Ship Date": "25/8/2016", "Ship Mode": "Standard Class",
                "Customer ID": "JK-15370", "Product ID": "FUR-CH-10002961",
                "Quantity": 7, "Price": 573.17, "Discount": 0.3, "Profit": 0.30000000000000004,
            },
            {
                "Row ID": 2, "Order ID": "CA-2017-117485", "Order Date": "23/9/2017",
                "Ship Date": "29/9/2017", "Ship Mode": "Standard Class",
                "Customer ID": "BD-11320", "Product ID": "TEC-AC-10004659",
                "Quantity": 4, "Price": 291.96, "Discount": 0, "Profit": 102.19,
            },
        ],
    )
    df = read_orders(spark, str(orders_json))

    assert df.columns == ORDER_COLUMNS + METADATA
    # Raw keeps every value as delivered; typing happens in clean_orders.
    assert all(t == "string" for c, t in df.dtypes if c in ORDER_COLUMNS)
    assert df.count() == 2
    first = df.filter("row_id = '1'").collect()[0]
    assert (first.customer_id, first.quantity, first.discount) == ("JK-15370", "7", "0.3")
    assert first.profit == "0.30000000000000004"  # exact source text, no float rounding


def test_read_orders_missing_field_becomes_null_not_error(spark, orders_json):
    _write_orders(orders_json, [{"Row ID": 1, "Order ID": "X"}])
    row = read_orders(spark, str(orders_json)).collect()[0]
    assert row.order_id == "X" and row.profit is None


def test_read_orders_badly_typed_value_keeps_the_rest_of_the_record(spark, orders_json):
    _write_orders(orders_json, [{"Row ID": 7, "Order ID": "X", "Quantity": 2.5, "Price": "abc"}])
    row = read_orders(spark, str(orders_json)).collect()[0]
    assert (row.row_id, row.order_id, row.quantity, row.price) == ("7", "X", "2.5", "abc")


@pytest.mark.parametrize(
    "text",
    [
        '[{"Row ID": 1, "Order ID": "X"',  # truncated during transfer
        '[{"Row ID": 1, "Order ID": "X"}, oops]',
        "this is not json",
    ],
)
def test_read_orders_malformed_json_raises(spark, orders_json, text):
    orders_json.write_text(text)
    with pytest.raises(DataSourceError, match="not valid JSON"):
        read_orders(spark, str(orders_json))


def test_read_orders_empty_array_raises(spark, orders_json):
    orders_json.write_text("[]")
    with pytest.raises(DataSourceError, match="empty"):
        read_orders(spark, str(orders_json))


def test_read_orders_single_object_is_read_as_one_line(spark, orders_json):
    orders_json.write_text(json.dumps({"Row ID": 1, "Order ID": "X", "Quantity": 3}))
    rows = read_orders(spark, str(orders_json)).collect()
    assert [(r.row_id, r.order_id, r.quantity) for r in rows] == [("1", "X", "3")]


def test_read_orders_missing_file_raises(spark, orders_json):  # never written
    with pytest.raises(DataSourceError):
        read_orders(spark, str(orders_json))


# --------------------------------------------------------------- customers ---
def _customer_frame(**overrides):
    data = {
        "Customer ID": ["PW-19240", "EM-13810"],
        "Customer Name": ["Pierre Wener", None],
        "email": ["a@b.com", "c@d.com"],
        "phone": ["421.580.0902x9815", "7185624866"],
        "address": ["001 Jones Ridges\nJohnsonfort, FL", "2 Elm"],
        "Segment": ["Consumer", "Corporate"],
        "Country": ["United States", "United States"],
        "City": ["Louisville", "New York City"],
        "State": ["Colorado", "New York"],
        "Postal Code": [80027, 10009],
        "Region": ["West", "East"],
    }
    data.update(overrides)
    return pd.DataFrame(data)


def test_read_customers_reads_xlsx_as_strings_and_keeps_nulls(spark, customers_xlsx):
    _customer_frame().to_excel(customers_xlsx, index=False)

    df = read_customers(spark, str(customers_xlsx))

    assert df.columns == CUSTOMER_COLUMNS + METADATA
    assert all(t == "string" for c, t in df.dtypes if c in CUSTOMER_COLUMNS)
    rows = {r.customer_id: r for r in df.collect()}
    assert rows["PW-19240"].postal_code == "80027"
    assert rows["EM-13810"].customer_name is None  # NaN -> NULL, not the string "nan"
    assert rows["PW-19240"].address == "001 Jones Ridges\nJohnsonfort, FL"


def test_read_customers_missing_column_raises(spark, customers_xlsx):
    _customer_frame().drop(columns=["Country"]).to_excel(customers_xlsx, index=False)
    with pytest.raises(SchemaValidationError, match="country"):
        read_customers(spark, str(customers_xlsx))


def test_read_customers_missing_file_raises(spark, customers_xlsx):  # never written
    with pytest.raises(DataSourceError, match="not found"):
        read_customers(spark, str(customers_xlsx))


def test_read_customers_corrupt_file_raises(spark, customers_xlsx):
    customers_xlsx.write_text("this is not an excel file")
    with pytest.raises(DataSourceError, match="Could not read"):
        read_customers(spark, str(customers_xlsx))


def test_read_customers_header_only_file_raises(spark, customers_xlsx):
    _customer_frame().iloc[0:0].to_excel(customers_xlsx, index=False)
    with pytest.raises(DataSourceError, match="empty"):
        read_customers(spark, str(customers_xlsx))


def test_read_customers_reads_only_the_first_sheet(spark, customers_xlsx):
    with pd.ExcelWriter(customers_xlsx) as xl:
        _customer_frame().to_excel(xl, sheet_name="Customers", index=False)
        _customer_frame(**{"Customer ID": ["ZZ-1", "ZZ-2"]}).to_excel(
            xl, sheet_name="Old", index=False
        )
    ids = sorted(r.customer_id for r in read_customers(spark, str(customers_xlsx)).collect())
    assert ids == ["EM-13810", "PW-19240"]


@pytest.mark.parametrize(
    "path, expected",
    [
        ("dbfs:/landing/Customer.xlsx", "/dbfs/landing/Customer.xlsx"),
        ("dbfs:///landing/Customer.xlsx", "/dbfs/landing/Customer.xlsx"),
        ("/Volumes/main/ecom/landing/Customer.xlsx", "/Volumes/main/ecom/landing/Customer.xlsx"),
    ],
)
def test_local_path_maps_dbfs_uris_to_the_fuse_mount(path, expected):
    assert _local_path(path) == expected
