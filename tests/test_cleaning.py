from datetime import date, timedelta
from decimal import Decimal

import pytest
from conftest import order, product, string_order
from pyspark.sql import functions as F

from ecom_sales.cleaning import (
    clean_orders,
    clean_person_name,
    clean_phone,
    parse_source_date,
    to_money,
)
from ecom_sales.exceptions import SchemaValidationError


def _apply(spark, fn, values, ddl):
    df = spark.createDataFrame([(v,) for v in values], f"v {ddl}")
    return [r.out for r in df.select(fn(F.col("v")).alias("out")).collect()]


# ------------------------------------------------------------- names ---------
# Inputs are real values from Customer.xlsx.
NAME_CASES = [
    ("Gary567 Hansen", "Gary Hansen"),
    ("Pete@#$ Takahito", "Pete Takahito"),
    ("Tam&^*ara Willing___)ham", "Tamara Willingham"),
    ("       Kristi;'[]na Nunn", "Kristina Nunn"),
    ("Beth Tho098-.,;;mpson", "Beth Thompson"),
    ("Rich.-=%&*ard Eichhorn", "Richard Eichhorn"),
    ("[]-=;''Becky Pak", "Becky Pak"),
    ("5467Ben Wallace", "Ben Wallace"),
    ("Paul  4567Van Hugh", "Paul Van Hugh"),
    ("Jason Fortune-", "Jason Fortune"),
    # noise with spaces inside a word: the word is re-joined
    ("Victo 3456ria Brennan", "Victoria Brennan"),
    ("Tho   12 =-.mas Boland", "Thomas Boland"),
    ("Ad.       ..am Hart", "Adam Hart"),
    ("Craig M 876olinari", "Craig Molinari"),
    ("Rick Wi 4567@#$lson", "Rick Wilson"),
    ("Brosin34a Hoffman 09", "Brosina Hoffman"),
    # documented limitation: a digit that replaced a letter cannot be recovered
    ("Bi1l Stewart", "Bil Stewart"),
    (" Elpida Rittenbach ", "Elpida Rittenbach"),
    # legitimate punctuation and accents are preserved
    ("Mary O'Rourke", "Mary O'Rourke"),
    ("Corey-Lock", "Corey-Lock"),
    ("Peter Bühler", "Peter Bühler"),
    ("Neil Französisch", "Neil Französisch"),
    # initials keep their full stop; stray full stops are noise
    ("J. R. Smith", "J. R. Smith"),
    ("Smith J.", "Smith J."),
    ("Hoffman. 09", "Hoffman"),
    ("Ann\t\nLee", "Ann Lee"),
    # documented limitation: noise before a lower-case word joins the two words
    ("mary 12smith", "marysmith"),
    # nothing left -> NULL
    ("12345 !!", None),
    ("", None),
    (None, None),
]


@pytest.mark.parametrize("raw, expected", NAME_CASES)
def test_clean_person_name(spark, raw, expected):
    assert _apply(spark, clean_person_name, [raw], "string") == [expected]


# ------------------------------------------------------------- phones --------
# Inputs are real values from Customer.xlsx unless noted.
PHONE_CASES = [
    # valid numbers are kept exactly as delivered, whatever the format
    ("(674)013-3817x46967", "(674)013-3817x46967"),
    ("016.495.1634x0752", "016.495.1634x0752"),
    ("001-234-567-8901x2345", "001-234-567-8901x2345"),
    ("7258076391", "7258076391"),
    ("+1-202-555-0143", "+1-202-555-0143"),  # not in the data, but valid
    ("563679462", "563679462"),  # 9 digits: maybe a lost leading 0, not guessed
    # spreadsheet error codes: the number was lost on export
    ("#ERROR!", None),
    ("#VALUE!", None),
    ("#REF!", None),
    ("#N/A", None),
    ("#NAME?", None),
    # a number like 555-1234 evaluated as a subtraction
    ("-4998", None),
    ("-6181", None),
    # too few digits to be a phone number
    ("123", None),
    ("x1234", None),
    ("", None),
    (None, None),
]


@pytest.mark.parametrize("raw, expected", PHONE_CASES)
def test_clean_phone(spark, raw, expected):
    assert _apply(spark, clean_phone, [raw], "string") == [expected]


# ------------------------------------------------------------- money ---------
@pytest.mark.parametrize(
    "raw, expected",
    [
        (63.69, Decimal("63.69")),
        (0.30000000000000004, Decimal("0.30")),  # float noise found in Orders.json
        (2.675, Decimal("2.68")),  # binary 2.67499999... must still round half-up
        (-1.005, Decimal("-1.01")),  # half-up rounds away from zero
        (-16438.0, Decimal("-16438.00")),
        (12.3456, Decimal("12.35")),
        (9999999999999998.0, Decimal("9999999999999998.00")),  # largest that fits
        (None, None),
        # cannot be represented -> NULL (and quarantined by clean_orders)
        (float("nan"), None),
        (float("inf"), None),
        (float("-inf"), None),
        (1e17, None),
        (-1e17, None),
    ],
)
def test_to_money_rounds_to_two_decimals(spark, raw, expected):
    assert _apply(spark, to_money, [raw], "double") == [expected]


def test_to_money_type_is_decimal_18_2(spark):
    df = spark.createDataFrame([(1.0,)], "v double").select(to_money(F.col("v")).alias("m"))
    assert dict(df.dtypes)["m"] == "decimal(18,2)"


# ------------------------------------------------------------- dates ---------
@pytest.mark.parametrize(
    "raw, expected",
    [
        ("21/8/2016", date(2016, 8, 21)),
        ("6/10/2016", date(2016, 10, 6)),  # day first, not month first
        ("1/1/2014", date(2014, 1, 1)),
        ("01/02/2017", date(2017, 2, 1)),  # zero padded also accepted
        (" 3/11/2015 ", date(2015, 11, 3)),
        ("2016-08-21", None),
        ("32/1/2016", None),
        ("29/2/2015", None),  # not a leap year
        ("not a date", None),
        (None, None),
        ("29/2/2016", date(2016, 2, 29)),  # leap year
        ("1/1/2000", date(2000, 1, 1)),  # earliest valid date
        ("31/12/1999", None),
        ("1/1/0000", None),  # year 0: data-entry error, not an order
        ("1/1/20166", None),
        ("21/8/16", None),  # two-digit year
        ("21/8/2016 10:30", None),  # time part not expected
        ("21-8-2016", None),
    ],
)
def test_parse_source_date(spark, raw, expected):
    assert _apply(spark, parse_source_date, [raw], "string") == [expected]


# ------------------------------------------------------------- orders --------
def test_clean_orders_types_and_derives_year(make_orders):
    valid, rejected = clean_orders(
        make_orders([order(order_id=" ca-2016-122581 ", customer_id="jk-15370 ", price=573.17,
                           profit=63.694)])
    )
    assert rejected.count() == 0
    row = valid.collect()[0]
    assert row.order_id == "CA-2016-122581"
    assert row.customer_id == "JK-15370"
    assert row.order_date == date(2016, 8, 21)
    assert row.ship_date == date(2016, 8, 25)
    assert row.order_year == 2016
    assert row.profit == Decimal("63.69")
    types = dict(valid.dtypes)
    assert types["profit"] == "decimal(18,2)"
    assert types["order_date"] == "date"
    assert "dq_errors" not in valid.columns


def test_order_year_comes_from_order_date_not_order_id(make_orders):
    # 7 source rows have an order_id year prefix that disagrees with order_date.
    valid, _ = clean_orders(make_orders([order(order_id="CA-2015-1", order_date="2/1/2016",
                                               ship_date="3/1/2016")]))
    assert valid.collect()[0].order_year == 2016


@pytest.mark.parametrize(
    "bad_fields, error",
    [
        ({"order_date": "31/2/2016"}, "order_date is invalid"),
        ({"order_date": "25/8/2016", "ship_date": "21/8/2016"}, "ship_date before order_date"),
        ({"quantity": 0}, "quantity is null or <= 0"),
        ({"quantity": -2}, "quantity is null or <= 0"),
        ({"discount": 1.5}, "discount not in [0, 1]"),
        ({"discount": -0.1}, "discount not in [0, 1]"),
        ({"price": -1.0}, "price is null or < 0"),
        ({"profit": None}, "profit is null"),
        ({"customer_id": "   "}, "customer_id is null"),
        ({"product_id": None}, "product_id is null"),
        ({"order_id": ""}, "order_id is null"),
        ({"row_id": None}, "row_id is null"),
    ],
)
def test_clean_orders_quarantines_bad_rows(make_orders, bad_fields, error):
    good = order(row_id=1)
    bad = order(**{"row_id": 2, **bad_fields})
    valid, rejected = clean_orders(make_orders([good, bad]))

    assert [r.row_id for r in valid.collect()] == [1]
    rows = rejected.collect()
    assert len(rows) == 1
    assert error in rows[0].dq_errors
    assert "_rejected_at" in rejected.columns


def test_clean_orders_collects_every_broken_rule(make_orders):
    _, rejected = clean_orders(make_orders([order(order_date="bad", quantity=0, profit=None)]))
    errors = set(rejected.collect()[0].dq_errors)
    assert errors == {"order_date is invalid", "quantity is null or <= 0", "profit is null"}


def test_clean_orders_negative_profit_and_missing_ship_date_are_valid(make_orders):
    valid, rejected = clean_orders(make_orders([order(profit=-14.92, ship_date=None)]))
    assert rejected.count() == 0
    assert valid.collect()[0].profit == Decimal("-14.92")


def test_clean_orders_removes_exact_duplicates_only(make_orders):
    rows = [
        order(row_id=1, order_id="O1", product_id="P1"),
        order(row_id=1, order_id="O1", product_id="P1"),  # exact duplicate
        order(row_id=2, order_id="O1", product_id="P1"),  # same order+product, new line
    ]
    valid, _ = clean_orders(make_orders(rows))
    assert sorted(r.row_id for r in valid.collect()) == [1, 2]


def test_clean_orders_works_with_ansi_mode(ansi_mode, make_orders):
    """Databricks serverless runs with ANSI mode on, where bad casts raise."""
    valid, rejected = clean_orders(make_orders([order(row_id=1), order(row_id=2, order_date="xx")]))
    assert valid.count() == 1
    assert rejected.count() == 1


def test_clean_orders_missing_columns_raises(spark):
    with pytest.raises(SchemaValidationError):
        clean_orders(spark.createDataFrame([(1,)], "row_id long"))


def test_parse_source_date_rejects_future_dates(spark):
    tomorrow = date.today() + timedelta(days=1)
    today = date.today()
    fmt = "{d.day}/{d.month}/{d.year}"
    out = _apply(spark, parse_source_date, [fmt.format(d=today), fmt.format(d=tomorrow)], "string")
    assert out == [today, None]


# ------------------------------------------------------- order boundaries ----
@pytest.mark.parametrize(
    "fields",
    [
        {"discount": 0.0},
        {"discount": 1.0},
        {"price": 0.0, "profit": 0.0},
        {"quantity": 1},
        {"order_date": "21/8/2016", "ship_date": "21/8/2016"},  # shipped same day
        {"order_date": "29/2/2016", "ship_date": "1/3/2016"},
    ],
)
def test_clean_orders_boundary_values_are_valid(make_orders, fields):
    valid, rejected = clean_orders(make_orders([order(**fields)]))
    assert rejected.count() == 0
    assert valid.count() == 1


# ----------------------------------------------- values that cannot be used --
@pytest.mark.parametrize(
    "bad_fields, error",
    [
        ({"quantity": "2.5"}, "quantity is not a whole number"),
        ({"quantity": "three"}, "quantity is not a whole number"),
        ({"row_id": "1a"}, "row_id is not a whole number"),
        ({"price": "$10.00"}, "price is not a valid amount"),
        ({"price": "NaN"}, "price is not a valid amount"),
        ({"price": "1e17"}, "price is not a valid amount"),
        ({"profit": "Infinity"}, "profit is not a valid amount"),
        ({"discount": "10%"}, "discount is not a number"),
        ({"ship_date": "not a date"}, "ship_date is invalid"),
        ({"ship_date": "1/1/9999"}, "ship_date is invalid"),
        ({"order_date": "1/1/0000"}, "order_date is invalid"),
    ],
)
@pytest.mark.parametrize("ansi_mode", [False, True], indirect=True)
def test_clean_orders_quarantines_values_that_cannot_be_converted(
    ansi_mode, make_string_orders, bad_fields, error
):
    rows = [string_order(row_id=1), string_order(**{"row_id": 2, **bad_fields})]
    valid, rejected = clean_orders(make_string_orders(rows))
    assert [r.row_id for r in valid.collect()] == [1]
    errors = [r.dq_errors for r in rejected.select("dq_errors").collect()]
    assert len(errors) == 1 and error in errors[0]


def test_clean_orders_numeric_strings_are_converted(make_string_orders):
    rows = [string_order(quantity=" 3 ", price="573.17", profit="0.30000000000000004")]
    valid, rejected = clean_orders(make_string_orders(rows))
    assert rejected.count() == 0
    row = valid.collect()[0]
    assert (row.quantity, row.price, row.profit) == (3, Decimal("573.17"), Decimal("0.30"))


def test_clean_orders_huge_price_does_not_fail_the_job_under_ansi(ansi_mode, make_orders):
    valid, rejected = clean_orders(
        make_orders([order(row_id=1), order(row_id=2, price=1e17), order(row_id=3, profit=-1e17)])
    )
    assert valid.count() == 1
    assert rejected.count() == 2


def test_clean_orders_blank_ship_date_is_missing_not_invalid(make_orders):
    valid, rejected = clean_orders(make_orders([order(ship_date="   ")]))
    assert rejected.count() == 0
    assert valid.collect()[0].ship_date is None


# ------------------------------------------------------------ duplicates ----
@pytest.mark.parametrize(
    "first, second",
    [
        ({"price": 10.001}, {"price": 10.004}),  # both round to 10.00
        ({"order_id": "ca-1 "}, {"order_id": "CA-1"}),  # same after trim + upper-case
    ],
)
def test_clean_orders_does_not_merge_lines_that_only_match_after_cleansing(
    make_orders, first, second
):
    # The source disagrees with itself, so neither line may be silently dropped:
    # both are quarantined for review.
    valid, rejected = clean_orders(make_orders([order(**first), order(**second)]))
    assert valid.count() == 0
    errors = [r.dq_errors for r in rejected.select("dq_errors").collect()]
    assert errors == [["row_id is not unique"]] * 2


def test_clean_orders_quarantines_conflicting_lines_with_the_same_row_id(make_orders):
    rows = [
        order(row_id=1, quantity=1),
        order(row_id=1, quantity=5),  # same row_id, different data: which one is right?
        order(row_id=1, quantity=5),  # exact duplicate of the line above
        order(row_id=2),
    ]
    valid, rejected = clean_orders(make_orders(rows))
    assert [r.row_id for r in valid.collect()] == [2]
    errors = [r.dq_errors for r in rejected.select("dq_errors").collect()]
    assert errors == [["row_id is not unique"]] * 2


def test_clean_orders_output_has_no_helper_columns(make_orders):
    valid, rejected = clean_orders(make_orders([order(row_id=1), order(row_id=2, quantity=0)]))
    assert not [c for c in valid.columns if c.startswith("_")]
    assert [c for c in rejected.columns if c.startswith("_")] == ["_rejected_at"]


# ------------------------------------------------- implausible amounts -------
# Real examples from Orders.json: the decimal point was lost (54.04 -> 5404).
@pytest.mark.parametrize(
    "price, profit, error",
    [
        (203.52, 5404.0, "profit greater than price"),  # row 3111
        (249.75, 445.0, "profit greater than price"),  # row 4395
        (56.57, -7426.0, "loss more than 5x price"),  # row 9686
        (224.94, -16438.0, "loss more than 5x price"),  # row 4111
        (0.0, 1.0, "profit greater than price"),
        (0.0, -3.0, "loss more than 5x price"),  # free item at a loss: needs review
    ],
)
def test_clean_orders_quarantines_implausible_profit(make_orders, price, profit, error):
    valid, rejected = clean_orders(make_orders([order(row_id=1), order(row_id=2, price=price,
                                                                       profit=profit)]))
    assert [r.row_id for r in valid.collect()] == [1]
    assert [r.dq_errors for r in rejected.select("dq_errors").collect()] == [[error]]


@pytest.mark.parametrize(
    "price, profit",
    [
        (100.0, 100.0),  # profit equal to price: the limit, still valid
        (100.0, -500.0),  # loss of exactly 5x price: the limit, still valid
        (1.62, -4.47),  # worst genuine loss in the data (-2.76x)
        (0.0, 0.0),
    ],
)
def test_clean_orders_accepts_plausible_profit(make_orders, price, profit):
    valid, rejected = clean_orders(make_orders([order(price=price, profit=profit)]))
    assert rejected.count() == 0 and valid.count() == 1


# ------------------------------------------- price vs product list price -----
@pytest.mark.parametrize(
    "list_price, quantity, price, quarantined",
    [
        ("58.924", 4, 94278.0, True),  # row 6830: ~400x the list price
        ("10.0", 2, 400.0, False),  # 2 x 10.00 x 20 = exactly the limit
        ("10.0", 2, 400.02, True),  # just above 20x
        ("10.0", 2, 20.0, False),  # normal line
        ("10.0", 3, 150.0, False),  # 5x: the highest genuine ratio in the data
    ],
)
def test_clean_orders_checks_price_against_list_price(make_orders, make_products, list_price,
                                                       quantity, price, quarantined):
    products = make_products([product("P1", price_per_product=list_price)])
    valid, rejected = clean_orders(
        make_orders([order(product_id="P1", quantity=quantity, price=price, profit=0.0)]),
        products,
    )
    errors = [r.dq_errors for r in rejected.select("dq_errors").collect()]
    assert errors == ([["price far above list price"]] if quarantined else [])
    assert valid.count() == (0 if quarantined else 1)


def test_list_price_check_uses_highest_price_of_duplicate_products(make_orders, make_products):
    products = make_products([
        product("P1", product_name="A", price_per_product="1.0"),
        product(" p1 ", product_name="B", price_per_product="10.0"),  # same id after cleansing
    ])
    valid, _ = clean_orders(make_orders([order(product_id="P1", quantity=1, price=150.0,
                                               profit=0.0)]), products)
    assert valid.count() == 1  # 15x the highest list price: within the limit


@pytest.mark.parametrize("list_price", ["not-a-number", None, "0"])
def test_list_price_check_skips_products_without_a_usable_price(make_orders, make_products,
                                                                list_price):
    products = make_products([product("P1", price_per_product=list_price)])
    valid, rejected = clean_orders(make_orders([order(product_id="P1", price=99999.0,
                                                      profit=0.0)]), products)
    assert rejected.count() == 0


def test_list_price_check_skips_unknown_products_and_needs_the_product_table(make_orders,
                                                                             make_products):
    line = order(product_id="P404", quantity=1, price=99999.0, profit=0.0)
    valid, _ = clean_orders(make_orders([line]), make_products([product("P1")]))
    assert valid.count() == 1  # not in the master: kept, labelled Unknown later
    valid, _ = clean_orders(make_orders([order(product_id="P1", price=99999.0, profit=0.0)]))
    assert valid.count() == 1  # no product table given: check not applied


# ---------------------------------------------------------- ship mode -------
@pytest.mark.parametrize("ship_mode", ["Standard Class", "Second Class", "First Class",
                                       "Same Day", "  Same Day "])
def test_clean_orders_accepts_known_ship_modes(make_orders, ship_mode):
    valid, rejected = clean_orders(make_orders([order(ship_mode=ship_mode)]))
    assert rejected.count() == 0
    assert valid.collect()[0].ship_mode == ship_mode.strip()


@pytest.mark.parametrize("ship_mode", ["Standrd Class", "standard class", "Express", "", None])
def test_clean_orders_quarantines_unknown_ship_modes(make_orders, ship_mode):
    _, rejected = clean_orders(make_orders([order(ship_mode=ship_mode)]))
    assert [r.dq_errors for r in rejected.select("dq_errors").collect()] == [
        ["ship_mode not recognised"]
    ]


# -------------------------------------------------- order consistency -------
@pytest.mark.parametrize(
    "second_line",
    [
        {"customer_id": "C2"},
        {"order_date": "22/8/2016", "ship_date": "25/8/2016"},
        {"ship_mode": "Same Day"},
    ],
)
def test_clean_orders_quarantines_every_line_of_an_inconsistent_order(make_orders,
                                                                      second_line):
    rows = [
        order(row_id=1, order_id="O1", product_id="P1"),
        order(**{"row_id": 2, "order_id": "O1", "product_id": "P2", **second_line}),
        order(row_id=3, order_id="O2"),
    ]
    valid, rejected = clean_orders(make_orders(rows))
    assert [r.row_id for r in valid.collect()] == [3]
    errors = {r.row_id: r.dq_errors for r in rejected.select("row_id", "dq_errors").collect()}
    assert errors == {1: ["order_id has conflicting customer, date or ship mode"],
                      2: ["order_id has conflicting customer, date or ship mode"]}


def test_clean_orders_lines_of_one_order_may_differ_in_product_and_amounts(make_orders):
    rows = [
        order(row_id=1, order_id="O1", product_id="P1", quantity=1, price=10.0),
        order(row_id=2, order_id="O1", product_id="P2", quantity=3, price=99.0, discount=0.2),
    ]
    valid, rejected = clean_orders(make_orders(rows))
    assert rejected.count() == 0 and valid.count() == 2
