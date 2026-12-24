"""Contract tests for cardinality-safe dimension enrichment."""

from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql.types import StringType, StructField, StructType

from commerce_lakehouse.orders import (
    OrderQualityError,
    build_order_fact,
    enrich_order_lines,
)
from commerce_lakehouse.schemas import ORDERS

pytestmark = pytest.mark.unit

ORDER_TYPES = (
    "row_id bigint, order_id string, order_date date, ship_date date, "
    "ship_mode string, customer_id string, product_id string, quantity int, "
    "price decimal(20,2), discount decimal(18,9), profit decimal(20,2), order_year int"
)
FACT_TYPES = {
    **dict(part.split(" ", 1) for part in ORDER_TYPES.split(", ")),
    "customer_name": "string",
    "customer_country": "string",
    "product_category": "string",
    "product_subcategory": "string",
    "customer_matched": "boolean",
    "customer_name_missing": "boolean",
    "customer_country_missing": "boolean",
    "product_matched": "boolean",
    "product_classification_missing": "boolean",
}
CUSTOMER_TYPES = "customer_id string, customer_name string, country string"
PRODUCT_TYPES = "product_id string, product_category string, product_subcategory string"


def order_line(row_id=1, customer_id="C-1", product_id="P-1", profit="1.23"):
    return (
        row_id, "ORDER-1", date(2020, 12, 31), date(2021, 1, 2), "Standard",
        customer_id, product_id, 2, Decimal("12.34"), Decimal("0.125"),
        Decimal(profit), 2020,
    )


@pytest.fixture
def dimensions(spark):
    customers = spark.createDataFrame(
        [("C-1", "Example Customer", "Example Country")], CUSTOMER_TYPES
    )
    products = spark.createDataFrame(
        [("P-1", "Furniture", "Chairs")], PRODUCT_TYPES
    )
    return customers, products


def typed_orders(spark, *lines):
    return spark.createDataFrame(list(lines), ORDER_TYPES)


def test_fact_exact_contract_and_matched_attributes(spark, dimensions):
    orders = typed_orders(spark, order_line())
    fact = enrich_order_lines(orders, *dimensions)

    assert dict(fact.dtypes) == FACT_TYPES
    assert fact.columns == list(FACT_TYPES)
    row = fact.first()
    assert (row.customer_name, row.customer_country) == (
        "Example Customer", "Example Country"
    )
    assert (row.product_category, row.product_subcategory) == ("Furniture", "Chairs")
    assert (row.customer_matched, row.product_matched) == (True, True)
    assert row.customer_name_missing is False
    assert row.customer_country_missing is False
    assert row.product_classification_missing is False
    assert row.price == Decimal("12.34")
    assert row.profit == Decimal("1.23")


def test_all_match_combinations_keep_order_keys_and_signed_profit(spark, dimensions):
    records = [
        order_line(1, "C-1", "P-1", "1.23"),
        order_line(2, "C-2", "P-1", "-2.34"),
        order_line(3, "C-1", "P-2", "3.45"),
        order_line(4, "C-2", "P-2", "0.00"),
    ]
    fact = enrich_order_lines(typed_orders(spark, *records), *dimensions)
    rows = fact.orderBy("row_id").collect()
    assert len(rows) == 4
    assert sum(row.profit for row in rows) == Decimal("2.34")
    for row, original in zip(rows, records, strict=True):
        assert tuple(row[name] for name in FACT_TYPES if name in ORDER_TYPES_FIELDS) == original

    assert rows[1].customer_matched is False
    assert rows[1].customer_name is None and rows[1].customer_country is None
    assert rows[1].customer_name_missing and rows[1].customer_country_missing
    assert rows[1].product_matched is True
    for row in rows[2:]:
        assert row.product_matched is False
        assert row.product_classification_missing is True
        assert (row.product_category, row.product_subcategory) == ("Unknown", "Unknown")
    assert rows[2].customer_matched is True and rows[3].customer_matched is False


ORDER_TYPES_FIELDS = tuple(FACT_TYPES)[:12]


def test_customer_missing_attributes_are_distinct_from_missing_customer(spark, dimensions):
    customers = spark.createDataFrame(
        [("C-1", None, "Example Country"), ("C-2", "Example Customer", None)],
        CUSTOMER_TYPES,
    )
    fact = enrich_order_lines(
        typed_orders(spark, order_line(1), order_line(2, customer_id="C-2")),
        customers,
        dimensions[1],
    )
    first, second = fact.orderBy("row_id").collect()
    assert first.customer_matched and second.customer_matched
    assert first.customer_name is None and first.customer_name_missing
    assert not first.customer_country_missing
    assert second.customer_country is None and second.customer_country_missing
    assert not second.customer_name_missing


def test_partial_classification_preserves_known_category_or_subcategory(spark, dimensions):
    products = spark.createDataFrame(
        [("P-1", "Furniture", None), ("P-2", None, "Chairs")], PRODUCT_TYPES
    )
    fact = enrich_order_lines(
        typed_orders(spark, order_line(1), order_line(2, product_id="P-2")),
        dimensions[0],
        products,
    )
    first, second = fact.orderBy("row_id").collect()
    assert first.product_matched and second.product_matched
    assert first.product_classification_missing and second.product_classification_missing
    assert (first.product_category, first.product_subcategory) == ("Furniture", "Unknown")
    assert (second.product_category, second.product_subcategory) == ("Unknown", "Chairs")


@pytest.mark.parametrize("dimension", ["customer", "product"])
def test_repeated_dimension_keys_fail_before_the_join(spark, dimensions, dimension):
    customers, products = dimensions
    if dimension == "customer":
        customers = customers.unionByName(customers)
    else:
        products = products.unionByName(products)
    with pytest.raises(OrderQualityError, match=f"{dimension}_id"):
        enrich_order_lines(typed_orders(spark, order_line()), customers, products).collect()


@pytest.mark.parametrize("dimension", ["customer", "product"])
def test_normalized_dimension_key_collision_is_rejected(spark, dimensions, dimension):
    customers, products = dimensions
    if dimension == "customer":
        customers = customers.unionByName(
            spark.createDataFrame([(" C-1 ", "Different", "Country")], CUSTOMER_TYPES)
        )
    else:
        products = products.unionByName(
            spark.createDataFrame([(" P-1 ", "Other", "Other")], PRODUCT_TYPES)
        )
    with pytest.raises(OrderQualityError, match=f"{dimension}_id"):
        enrich_order_lines(typed_orders(spark, order_line()), customers, products).collect()


@pytest.mark.parametrize("dimension", ["customer", "product"])
def test_invalid_dimension_key_is_rejected_even_if_unreferenced(spark, dimensions, dimension):
    customers, products = dimensions
    if dimension == "customer":
        customers = customers.unionByName(
            spark.createDataFrame([(None, "Example", "Country")], CUSTOMER_TYPES)
        )
    else:
        products = products.unionByName(
            spark.createDataFrame([(" \t ", "Other", "Other")], PRODUCT_TYPES)
        )
    with pytest.raises(OrderQualityError, match=f"{dimension}_id"):
        enrich_order_lines(typed_orders(spark, order_line()), customers, products).collect()


@pytest.mark.parametrize("dimension", ["customer", "product"])
def test_empty_dimension_is_rejected(spark, dimensions, dimension):
    customers, products = dimensions
    if dimension == "customer":
        customers = customers.limit(0)
    else:
        products = products.limit(0)
    with pytest.raises(OrderQualityError, match="empty"):
        enrich_order_lines(typed_orders(spark, order_line()), customers, products).collect()


@pytest.mark.parametrize(
    ("category", "subcategory", "field"),
    [
        ("Unknown", "Chairs", "product_category"),
        ("Furniture", " Unknown ", "product_subcategory"),
    ],
)
def test_reserved_unknown_classification_collision_fails_for_review(
    spark, dimensions, category, subcategory, field
):
    products = spark.createDataFrame([("P-1", category, subcategory)], PRODUCT_TYPES)
    with pytest.raises(OrderQualityError, match=field):
        enrich_order_lines(
            typed_orders(spark, order_line()), dimensions[0], products
        ).collect()


def test_absent_required_dimension_column_is_reported(spark, dimensions):
    with pytest.raises(OrderQualityError, match="country"):
        enrich_order_lines(
            typed_orders(spark, order_line()), dimensions[0].drop("country"), dimensions[1]
        ).collect()


def test_combined_fact_normalizes_and_enriches_from_bronze(spark, dimensions):
    source = {
        "row_id": "1", "order_id": "ORDER-1", "order_date": "31/12/2020",
        "ship_date": "2/1/2021", "ship_mode": "Standard", "customer_id": " C-1 ",
        "product_id": " P-1 ", "quantity": "2", "price": "12.34",
        "discount": "0.125", "profit": "1.235",
    }
    schema = StructType(
        [StructField(name, StringType(), True) for name in ORDERS.bronze_columns]
    )
    raw = spark.createDataFrame([source], schema)
    row = build_order_fact(raw, *dimensions).first()
    assert row.row_id == 1
    assert row.order_year == 2020
    assert row.profit == Decimal("1.24")
    assert row.customer_matched and row.product_matched
    assert row.customer_id == "C-1" and row.product_id == "P-1"
