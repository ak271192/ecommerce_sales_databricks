"""Data-quality rules and cleansing.

Data-quality issues found when profiling the source data (see README):

* Customer names contain injected digits / symbols (``Gary567 Hansen``,
  ``Tam&^*ara Willing___)ham``), stray whitespace, and 8 are NULL.
* Order dates are ``d/M/yyyy`` strings without zero padding (``6/10/2016``).
* Profit values carry floating-point noise (``0.30000000000000004``).
"""

from typing import List, Optional, Tuple

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from ecom_sales.config import (
    EARLIEST_VALID_DATE,
    MAX_LOSS_TO_PRICE,
    MAX_PRICE_TO_LIST_PRICE,
    SHIP_MODES,
    SOURCE_DATE_FORMAT,
)
from ecom_sales.utils import validate_columns

# Rounding target for monetary values.
MONEY_TYPE = "decimal(18,2)"

# Smallest absolute value that no longer fits DECIMAL(18,2) (16 integer digits).
_MONEY_LIMIT = 1e16


# ---------------------------------------------------------------------------
# Column-level cleansing
# ---------------------------------------------------------------------------
def clean_person_name(col: Column) -> Column:
    """Best-effort clean-up of a person's name.

    1. Noise injected *inside* a word is removed together with any spaces around
       it: a run of non-letters that contains at least one digit/symbol, sits after
       a letter and is followed by a lower-case letter (``Victo 3456ria`` ->
       ``Victoria``, ``Tho   12 =-.mas`` -> ``Thomas``). A run followed by an
       upper-case letter starts a new word, so the space survives
       (``Paul  4567Van Hugh`` -> ``Paul Van Hugh``).
    2. An apostrophe or hyphen is kept only when the value has a letter directly
       on both sides (``O'Rourke``, ``Corey-Lock``). Otherwise it is treated as noise
       (``Jason Fortune-``).
    3. A full stop is kept only after a single capital letter that stands on its
       own, at the end of the value or before a space (initials: ``J. R. Smith``).
    4. Every remaining character that is not a (Unicode) letter, whitespace,
       apostrophe, hyphen or kept full stop is removed. Accented letters (``Bühler``)
       are kept.
    5. Whitespace is collapsed and trimmed; an empty result becomes NULL.

    Known limitations: digits that *replace* letters cannot be recovered
    (``Bi1l`` -> ``Bil``, ``Maribeth 5chnelling`` -> ``Maribethchnelling``), and
    because step 1 relies on capital letters, an all-lower-case name with noise
    between two words is joined (``mary 12smith`` -> ``marysmith``).
    The original value is kept in ``customer_name_raw`` and ``customer_id`` remains
    the business key; the name is only descriptive.
    """
    s = F.regexp_replace(col, r"(?<=\p{L})[^\p{L}]*[^\p{L}\s'\-][^\p{L}]*(?=\p{Ll})", "")
    s = F.regexp_replace(s, r"(?<!\p{L})['\-]|['\-](?!\p{L})", "")
    s = F.regexp_replace(s, r"(?<!(?<!\p{L})\p{Lu})\.|\.(?!\s|$)", "")
    s = F.regexp_replace(s, r"[^\p{L}\s'\-.]", "")
    s = F.trim(F.regexp_replace(s, r"\s+", " "))
    return F.when(s == "", F.lit(None).cast("string")).otherwise(s)


# Fewer digits than this cannot be a phone number (local numbers have 7).
_MIN_PHONE_DIGITS = 7


def clean_phone(col: Column) -> Column:
    """Return NULL for phone values that were corrupted in the spreadsheet; keep
    every other value exactly as delivered (formats vary widely and are valid).

    Corrupted means:
    * a spreadsheet error code such as ``#ERROR!``, ``#VALUE!`` or ``#N/A``: the
      value was evaluated as a formula and the number was lost;
    * a negative number such as ``-4998``: ``555-1234`` was evaluated as a
      subtraction;
    * fewer than 7 digits in total.

    Nine-digit values (``563679462``) are kept: they may have lost a leading zero,
    but restoring it would be a guess. The original value stays in the raw table.
    """
    s = F.trim(col)
    digits = F.length(F.regexp_replace(s, r"\D", ""))
    corrupted = (
        s.startswith("#")
        | s.rlike(r"^-\d+$")
        | (digits < _MIN_PHONE_DIGITS)
    )
    return F.when(~corrupted, s)


def clean_us_postal_code(postal_code: Column, country: Column) -> Column:
    """Restore leading zeros that Excel dropped from US ZIP codes (``2149`` ->
    ``02149``; ZIP codes in New England and New Jersey start with 0). Only 3- or
    4-digit values in the United States are changed; everything else is kept."""
    lost_zeros = (country == "United States") & postal_code.rlike(r"^\d{3,4}$")
    return F.when(lost_zeros, F.lpad(postal_code, 5, "0")).otherwise(postal_code)


def to_money(col: Column) -> Column:
    """Round a double to 2 decimal places (HALF_UP) as an exact DECIMAL(18,2).

    The double is first cast to a wide DECIMAL(38,12), which absorbs binary
    floating-point noise (``2.675`` is stored as ``2.67499999...`` and would round
    down as a double) without a second, lossy rounding step. DECIMAL is used so that
    later SUMs are exact.

    NaN, +/-Infinity and values too large for DECIMAL(18,2) become NULL. Without
    this guard the cast raises under ANSI mode and fails the whole job.
    """
    fits = F.abs(col) < F.lit(_MONEY_LIMIT)  # false for NaN and Infinity
    return F.when(fits, F.round(col.cast("decimal(38,12)"), 2)).cast(MONEY_TYPE)


def parse_source_date(col: Column) -> Column:
    """Parse ``d/M/yyyy`` strings. Unparseable values, and dates before
    ``EARLIEST_VALID_DATE`` or after today, become NULL instead of failing, which
    also holds when ANSI mode is on (default on Databricks serverless)."""
    parsed = F.try_to_timestamp(F.trim(col), F.lit(SOURCE_DATE_FORMAT)).cast("date")
    in_range = parsed.between(F.lit(EARLIEST_VALID_DATE).cast("date"), F.current_date())
    return F.when(in_range, parsed)


def _try_cast(name: str, data_type: str) -> Column:
    """Cast that returns NULL for a bad value instead of raising (also under ANSI)."""
    return F.expr(f"try_cast(`{name}` AS {data_type})")


def _supplied(name: str) -> Column:
    """True when the raw value is present and not blank."""
    v = F.trim(F.col(name).cast("string"))
    return v.isNotNull() & (v != "")


# ---------------------------------------------------------------------------
# Orders
# ---------------------------------------------------------------------------
ORDER_RAW_COLUMNS = [
    "row_id",
    "order_id",
    "order_date",
    "ship_date",
    "ship_mode",
    "customer_id",
    "product_id",
    "quantity",
    "price",
    "discount",
    "profit",
]

# (column, message) for values that were supplied but could not be converted.
# The typed column is then NULL; this rule says *why*.
_UNUSABLE_VALUE_RULES = [
    ("row_id", "row_id is not a whole number"),
    ("ship_date", "ship_date is invalid"),
    ("quantity", "quantity is not a whole number"),
    ("price", "price is not a valid amount"),
    ("discount", "discount is not a number"),
    ("profit", "profit is not a valid amount"),
]


def _unusable_flag(name: str) -> str:
    return f"_unusable_{name}"


def _dq_rules() -> List[Tuple[str, Column]]:
    """(error message, condition that flags a bad row) pairs."""
    rules = [
        ("row_id is null", F.col("row_id").isNull()),
        ("row_id is not unique", F.col("_row_id_count") > 1),
        ("order_id is null", F.col("order_id").isNull()),
        ("customer_id is null", F.col("customer_id").isNull()),
        ("product_id is null", F.col("product_id").isNull()),
        ("order_date is invalid", F.col("order_date").isNull()),
        ("ship_date before order_date", F.col("ship_date") < F.col("order_date")),
        ("quantity is null or <= 0", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
        ("price is null or < 0", F.col("price").isNull() | (F.col("price") < 0)),
        (
            "discount not in [0, 1]",
            F.col("discount").isNull() | (F.col("discount") < 0) | (F.col("discount") > 1),
        ),
        ("profit is null", F.col("profit").isNull()),
        (
            "ship_mode not recognised",
            F.col("ship_mode").isNull() | ~F.col("ship_mode").isin(*SHIP_MODES),
        ),
        ("order_id has conflicting customer, date or ship mode", F.col("_order_conflict")),
        # Implausible amounts: in the source these have lost their decimal point.
        ("profit greater than price", F.col("profit") > F.col("price")),
        (
            f"loss more than {MAX_LOSS_TO_PRICE}x price",
            F.col("profit") < -MAX_LOSS_TO_PRICE * F.col("price"),
        ),
        (
            "price far above list price",
            F.col("price")
            > F.col("_list_price") * F.col("quantity") * MAX_PRICE_TO_LIST_PRICE,
        ),
    ]
    rules += [(msg, F.col(_unusable_flag(name))) for name, msg in _UNUSABLE_VALUE_RULES]
    return rules


def _list_prices(products_raw: Optional[DataFrame]) -> Optional[DataFrame]:
    """Highest usable list price per product_id (duplicate product rows can carry
    different prices; the highest keeps the check lenient)."""
    if products_raw is None:
        return None
    validate_columns(products_raw, ["product_id", "price_per_product"], "clean_orders(products)")
    price = F.expr("try_cast(trim(price_per_product) AS DOUBLE)")
    return (
        products_raw.select(F.upper(F.trim("product_id")).alias("product_id"),
                            price.alias("_list_price"))
        .where(F.col("_list_price") > 0)
        .groupBy("product_id")
        .agg(F.max("_list_price").alias("_list_price"))
    )


def _distinct_count(name: str, window: Window) -> Column:
    return F.size(F.collect_set(name).over(window))


def clean_orders(
    orders_raw: DataFrame, products_raw: Optional[DataFrame] = None
) -> Tuple[DataFrame, DataFrame]:
    """Type, standardise and validate order lines (see ``check_orders``).

    Returns:
        (valid_orders, rejected_orders). Rejected rows carry a ``dq_errors`` array
        with every rule they broke, so they can be written to a quarantine table
        rather than silently dropped.
    """
    return split_checked_orders(check_orders(orders_raw, products_raw))


def check_orders(orders_raw: DataFrame, products_raw: Optional[DataFrame] = None) -> DataFrame:
    """Type, standardise and validate order lines.

    Returns every line with a ``dq_errors`` array (empty when the line is valid).
    This is the expensive step (dedupe, two windows, a join), so a caller that needs
    both the valid and the rejected lines should persist the result once and then
    call ``split_checked_orders``.

    Rules:
        * Exact duplicate rows (as delivered, before any cleansing) are removed.
        * IDs are trimmed and upper-cased; blank strings become NULL.
        * Numbers are converted with ``try_cast``: a value that cannot be converted
          (``"2.5"`` as a quantity, ``NaN``, an amount too large for DECIMAL(18,2))
          is quarantined with a message naming the column, never silently nulled.
        * Dates parsed from ``d/M/yyyy``; ``order_year`` is derived from
          ``order_date`` (not from the order_id prefix, which disagrees for a
          few rows). A ship_date that is present but unparseable is quarantined;
          a missing ship_date is allowed.
        * ``price`` and ``profit`` rounded to 2 dp as DECIMAL(18,2).
        * ``row_id`` must be unique: if two different lines share one, both are
          quarantined because there is no basis for choosing between them.
        * ``ship_mode`` must be one of ``SHIP_MODES``.
        * All lines of one ``order_id`` must share the customer, order date and
          ship mode; otherwise every line of that order is quarantined.
        * Amounts must be plausible: profit not above price and not below
          ``-MAX_LOSS_TO_PRICE`` x price; if ``products_raw`` is given, the unit
          price may not exceed ``MAX_PRICE_TO_LIST_PRICE`` x the product's list
          price (products missing from the master, or without a usable price,
          are not checked).
    """
    validate_columns(orders_raw, ORDER_RAW_COLUMNS, "clean_orders")

    # Exact duplicates (e.g. a file delivered twice) are removed on the values as
    # delivered, so lines that only become equal after cleansing (" ca-1" vs "CA-1",
    # 10.001 vs 10.004 -> 10.00) are not merged. Distinct lines that share an
    # order_id + product_id are kept: they have their own row_id and are legitimate
    # separate order lines in this data set.
    raw = orders_raw.select(*ORDER_RAW_COLUMNS).dropDuplicates()

    def _id(name: str) -> Column:
        v = F.upper(F.trim(F.col(name).cast("string")))
        return F.when(v == "", F.lit(None).cast("string")).otherwise(v).alias(name)

    typed_values = {
        "row_id": _try_cast("row_id", "bigint"),
        "ship_date": parse_source_date(F.col("ship_date").cast("string")),
        "quantity": _try_cast("quantity", "bigint"),
        "price": to_money(_try_cast("price", "double")),
        "discount": _try_cast("discount", "double"),
        "profit": to_money(_try_cast("profit", "double")),
    }
    flags = [
        (_supplied(name) & typed_values[name].isNull()).alias(_unusable_flag(name))
        for name, _ in _UNUSABLE_VALUE_RULES
    ]

    typed = raw.select(
        typed_values["row_id"].alias("row_id"),
        _id("order_id"),
        parse_source_date(F.col("order_date").cast("string")).alias("order_date"),
        typed_values["ship_date"].alias("ship_date"),
        F.trim(F.col("ship_mode")).alias("ship_mode"),
        _id("customer_id"),
        _id("product_id"),
        typed_values["quantity"].alias("quantity"),
        typed_values["price"].alias("price"),
        typed_values["discount"].alias("discount"),
        typed_values["profit"].alias("profit"),
        *flags,
    ).withColumn("order_year", F.year("order_date"))

    output_columns = [c for c in typed.columns if not c.startswith("_")]

    by_order = Window.partitionBy("order_id")
    typed = typed.withColumn(
        "_row_id_count",
        F.when(F.col("row_id").isNotNull(), F.count(F.lit(1)).over(Window.partitionBy("row_id"))),
    ).withColumn(
        "_order_conflict",
        F.col("order_id").isNotNull()
        & (
            (_distinct_count("customer_id", by_order) > 1)
            | (_distinct_count("order_date", by_order) > 1)
            | (_distinct_count("ship_mode", by_order) > 1)
        ),
    )

    list_prices = _list_prices(products_raw)
    if list_prices is None:
        typed = typed.withColumn("_list_price", F.lit(None).cast("double"))
    else:
        typed = typed.join(F.broadcast(list_prices), "product_id", "left")

    errors = F.array(*[F.when(cond, F.lit(msg)) for msg, cond in _dq_rules()])
    return typed.withColumn("dq_errors", F.filter(errors, lambda e: e.isNotNull())).select(
        *output_columns, "dq_errors"
    )


def split_checked_orders(flagged: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Split the output of ``check_orders`` into (valid, rejected) order lines."""
    valid = flagged.filter(F.size("dq_errors") == 0).drop("dq_errors")
    rejected = flagged.filter(F.size("dq_errors") > 0).withColumn(
        "_rejected_at", F.current_timestamp()
    )
    return valid, rejected
