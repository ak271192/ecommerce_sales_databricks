from datetime import date
from decimal import Decimal

import pytest
from conftest import customer, order, product

from ecom_sales.cleaning import clean_orders
from ecom_sales.enrichment import (
    ENRICHED_ORDER_COLUMNS,
    enrich_customers,
    enrich_orders,
    enrich_products,
)
from ecom_sales.exceptions import SchemaValidationError


@pytest.fixture
def orders_clean(make_orders):
    rows = [
        order(row_id=1, order_id="O1", order_date="1/1/2016", ship_date="2/1/2016",
              customer_id="C1", product_id="P1", quantity=2, price=20.0, profit=5.555),
        order(row_id=2, order_id="O1", order_date="1/1/2016", ship_date="2/1/2016",
              customer_id="C1", product_id="P2", quantity=1, price=10.0, profit=-1.0),
        order(row_id=3, order_id="O2", order_date="5/3/2017", ship_date="9/3/2017",
              customer_id="C1", product_id="P1", quantity=3, price=30.0, profit=2.0),
        order(row_id=4, order_id="O3", order_date="7/7/2017", ship_date="9/7/2017",
              customer_id="C2", product_id="P9", quantity=1, price=50.0, profit=10.0),
    ]
    valid, rejected = clean_orders(make_orders(rows))
    assert rejected.count() == 0
    return valid


# ------------------------------------------------------------ customers ------
def test_enrich_customers_cleans_and_adds_metrics(make_customers, orders_clean):
    customers = make_customers([
        customer("C1", "Gary567 Hansen", email="  Gary@Mail.COM "),
        customer("C2", "  Bob Jones "),
        customer("C3", "No Orders Yet"),
    ])
    out = {r.customer_id: r for r in enrich_customers(customers, orders_clean).collect()}

    c1 = out["C1"]
    assert c1.customer_name == "Gary Hansen"
    assert c1.customer_name_raw == "Gary567 Hansen"
    assert c1.email == "gary@mail.com"
    assert c1.country == "United States"
    assert c1.total_orders == 2  # O1 and O2
    assert c1.total_order_lines == 3
    assert c1.total_quantity == 6
    assert c1.total_sales == Decimal("60.00")
    assert c1.total_profit == Decimal("6.56")  # 5.56 - 1.00 + 2.00 (lines rounded first)
    assert (c1.first_order_date, c1.last_order_date) == (date(2016, 1, 1), date(2017, 3, 5))

    assert out["C2"].customer_name == "Bob Jones"

    c3 = out["C3"]  # customers without orders are kept with zero metrics
    assert (c3.total_orders, c3.total_quantity, c3.total_profit) == (0, 0, Decimal("0.00"))
    assert c3.first_order_date is None


def test_enrich_customers_one_row_per_id_and_drops_null_ids(make_customers, orders_clean):
    customers = make_customers([
        customer("C1", None),
        customer("c1", "Alice Smith"),  # same id after upper-casing; named row wins
        customer(None, "Orphan"),
        customer("  ", "Blank Id"),
    ])
    rows = enrich_customers(customers, orders_clean).collect()
    assert [(r.customer_id, r.customer_name) for r in rows] == [("C1", "Alice Smith")]


def test_enrich_customers_keeps_null_name(make_customers, orders_clean):
    rows = enrich_customers(make_customers([customer("C1", None)]), orders_clean).collect()
    assert rows[0].customer_name is None


def test_enrich_customers_nulls_corrupted_phones_but_keeps_the_customer(make_customers,
                                                                         orders_clean):
    customers = make_customers([
        customer("C1", phone="#ERROR!"),
        customer("C2", phone="-4998"),
        customer("C3", phone=" (674)013-3817x46967 "),
    ])
    out = {r.customer_id: r.phone for r in enrich_customers(customers, orders_clean).collect()}
    assert out == {"C1": None, "C2": None, "C3": "(674)013-3817x46967"}


@pytest.mark.parametrize(
    "country, postal_code, expected",
    [
        ("United States", "2149", "02149"),  # Massachusetts: leading zero lost in Excel
        ("United States", "8701", "08701"),  # New Jersey
        ("United States", "501", "00501"),
        ("United States", "80027", "80027"),
        ("United States", "80027-1234", "80027-1234"),  # ZIP+4 kept
        ("United States", "ABC12", "ABC12"),  # not digits: not guessed
        ("Canada", "1234", "1234"),  # other countries have other formats
        ("United States", None, None),
    ],
)
def test_enrich_customers_restores_leading_zeros_in_us_postal_codes(make_customers,
                                                                    orders_clean, country,
                                                                    postal_code, expected):
    customers = make_customers([customer("C1", country=country, postal_code=postal_code)])
    assert enrich_customers(customers, orders_clean).collect()[0].postal_code == expected


# ------------------------------------------------------------- products ------
def test_enrich_products_dedupes_ids_deterministically(make_products, orders_clean):
    products = make_products([
        product("P1", product_name="Zeta Chair", state="Texas", price_per_product="9.5"),
        product("P1", product_name="Alpha Chair", state="Ohio", price_per_product="12.0"),
        product("P2", "Technology", "Phones", "Phone X", "Utah", "not-a-number"),
        product("P3", "Office Supplies", "Paper", "Paper", "Utah", "1"),
    ])
    out = {r.product_id: r for r in enrich_products(products, orders_clean).collect()}

    assert set(out) == {"P1", "P2", "P3"}
    assert out["P1"].product_name == "Alpha Chair"
    assert out["P1"].source_row_count == 2
    assert out["P1"].price_per_product == 12.0
    assert out["P2"].price_per_product is None  # bad number -> NULL, no failure
    assert out["P1"].total_quantity == 5
    assert out["P1"].total_orders == 2
    assert out["P1"].total_profit == Decimal("7.56")
    assert out["P3"].total_quantity == 0


def test_enrich_products_requires_columns(spark, orders_clean):
    with pytest.raises(SchemaValidationError):
        enrich_products(spark.createDataFrame([("P1",)], "product_id string"), orders_clean)


# --------------------------------------------------------------- orders ------
@pytest.fixture
def make_dims(make_customers, make_products):
    """Build (enriched_customers, enriched_products) from raw rows and clean orders."""

    def build(orders, customers=(customer("C1"),), products=(product("P1"),)):
        return (
            enrich_customers(make_customers(list(customers)), orders),
            enrich_products(make_products(list(products)), orders),
        )

    return build


@pytest.fixture
def dims(make_dims, orders_clean):
    return make_dims(
        orders_clean,
        customers=[
            customer("C1", "Alice Smith", country="United States"),
            customer("C2", "Bob@ Jones", country="Canada"),
        ],
        products=[
            product("P1", "Furniture", "Chairs", "Chair A"),
            product("P1", "Furniture", "Chairs", "Chair B"),  # duplicate id
            product("P2", "Technology", "Phones", "Phone"),
            # P9 (ordered by C2) is missing from the product master
        ],
    )


def test_enrich_orders_columns_and_types(orders_clean, dims):
    out = enrich_orders(orders_clean, *dims)
    assert out.columns == ENRICHED_ORDER_COLUMNS
    types = dict(out.dtypes)
    assert types["profit"] == "decimal(18,2)"
    assert types["order_date"] == "date"
    assert types["order_year"] == "int"


def test_enrich_orders_adds_customer_and_product_attributes(orders_clean, dims):
    out = {r.row_id: r for r in enrich_orders(orders_clean, *dims).collect()}
    r1 = out[1]
    assert (r1.customer_name, r1.country) == ("Alice Smith", "United States")
    assert (r1.category, r1.sub_category) == ("Furniture", "Chairs")
    assert r1.profit == Decimal("5.56")  # rounded to 2 dp
    assert (out[2].category, out[2].sub_category) == ("Technology", "Phones")
    assert (out[4].customer_name, out[4].country) == ("Bob Jones", "Canada")


def test_enrich_orders_keeps_orders_with_unknown_product(orders_clean, dims):
    row = enrich_orders(orders_clean, *dims).filter("row_id = 4").collect()[0]
    assert (row.category, row.sub_category) == ("Unknown", "Unknown")
    assert row.profit == Decimal("10.00")


def test_enrich_orders_keeps_orders_with_unknown_customer(orders_clean, dims, make_customers):
    _, products = dims
    only_c1 = enrich_customers(make_customers([customer("C1", "Alice Smith")]), orders_clean)
    row = enrich_orders(orders_clean, only_c1, products).filter("customer_id = 'C2'").collect()[0]
    assert (row.customer_name, row.country) == ("Unknown", "Unknown")


def test_enrich_orders_never_duplicates_or_drops_lines(orders_clean, dims):
    out = enrich_orders(orders_clean, *dims)
    assert out.count() == orders_clean.count()
    assert out.select("row_id").distinct().count() == orders_clean.count()
    total = lambda df: sum(r.profit for r in df.select("profit").collect())  # noqa: E731
    assert total(out) == total(orders_clean)


# --------------------------------------------------------------- edge cases --
def test_ids_that_differ_only_in_case_or_spaces_still_join(make_orders, make_dims):
    orders, _ = clean_orders(make_orders([order(customer_id=" c1 ", product_id="p1")]))
    customers, products = make_dims(
        orders, customers=[customer("C1 ", "Alice Smith")], products=[product(" P1")]
    )

    row = enrich_orders(orders, customers, products).collect()[0]
    assert (row.customer_name, row.category) == ("Alice Smith", "Furniture")
    assert customers.collect()[0].total_orders == 1
    assert products.collect()[0].total_orders == 1


def test_known_customer_without_a_name_is_labelled_unknown(orders_clean, make_dims):
    # The customer exists (country is kept) but its name is NULL in the source.
    customers, products = make_dims(
        orders_clean, customers=[customer("C1", None, country="Canada")]
    )
    row = enrich_orders(orders_clean, customers, products).filter("row_id = 1").collect()[0]
    assert (row.customer_name, row.country) == ("Unknown", "Canada")


def test_order_with_unknown_customer_and_unknown_product_is_kept(make_orders, make_dims):
    orders, _ = clean_orders(make_orders([order(customer_id="C404", product_id="P404")]))
    customers, products = make_dims(orders)  # only C1 and P1 exist

    rows = enrich_orders(orders, customers, products).collect()
    assert len(rows) == 1
    r = rows[0]
    assert (r.customer_name, r.country, r.category, r.sub_category) == ("Unknown",) * 4
    assert r.profit == Decimal("1.00")


@pytest.mark.parametrize("price", ["$10.00", "1,234.5", "ten", "", None])
def test_product_price_that_is_not_a_plain_number_becomes_null(make_products, orders_clean,
                                                                price):
    out = enrich_products(make_products([product("P1", price_per_product=price)]), orders_clean)
    assert out.collect()[0].price_per_product is None


def test_enrichment_with_no_valid_orders(make_orders, make_dims):
    orders, rejected = clean_orders(make_orders([order(quantity=0)]))
    assert orders.count() == 0 and rejected.count() == 1

    customers, products = make_dims(orders)
    c = customers.collect()[0]
    assert (c.total_orders, c.total_sales, c.first_order_date) == (0, Decimal("0.00"), None)
    assert products.collect()[0].total_quantity == 0
    assert enrich_orders(orders, customers, products).count() == 0
