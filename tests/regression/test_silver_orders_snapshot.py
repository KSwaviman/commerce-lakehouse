"""Private full-fact reconciliation against independent Python source oracles.

Excel is read locally only as a test fixture: the real Bronze Excel ingestion
uses the Databricks native Excel reader. Never publish source rows or identities.
"""

import csv
import json
import os
from collections import defaultdict
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from commerce_lakehouse.aggregation import build_profit_aggregate
from commerce_lakehouse.dimensions import (
    build_customer_dimension,
    build_product_dimension,
)
from commerce_lakehouse.ingestion import read_bronze
from commerce_lakehouse.orders import build_order_fact
from commerce_lakehouse.schemas import CUSTOMERS, ORDERS, PRODUCTS
from commerce_lakehouse.sql_reporting import build_sql_reports, validate_sql_reports

pytestmark = pytest.mark.regression
RUN_AT = datetime(2026, 1, 1, tzinfo=UTC)
CENT = Decimal("0.01")
CUSTOMER_FIELDS = (
    "customer_id", "customer_name", "segment", "country",
    "city", "state", "postal_code", "region",
)


@pytest.fixture(scope="module")
def source_root():
    root = os.environ.get("COMMERCE_SOURCE_ROOT")
    if not root:
        pytest.skip("Set COMMERCE_SOURCE_ROOT for private source regression")
    return Path(root)


def _text(value):
    return str(value).strip() or None if value is not None else None


def _read_customer_fixture(path: Path):
    """Read the workbook privately; project out sensitive contact fields."""
    try:
        from openpyxl import load_workbook
    except ImportError:
        pytest.fail("Install the optional requirements-regression.txt dependency")
    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        values = workbook[CUSTOMERS.worksheet].values
        header = next(values)
        assert tuple(header) == CUSTOMERS.source_columns, "Unexpected workbook header"
        positions = {
            target: header.index(source)
            for source, target in CUSTOMERS.fields
            if target in CUSTOMER_FIELDS
        }
        return [
            {field: _text(row[positions[field]]) for field in CUSTOMER_FIELDS}
            for row in values
        ]
    finally:
        workbook.close()


@pytest.fixture(scope="module")
def customer_rows(source_root):
    return _read_customer_fixture(source_root / CUSTOMERS.filename)


@pytest.fixture(scope="module")
def fact(spark, source_root, customer_rows):
    # Read CSV/JSON via production Bronze readers, but use the local workbook
    # fixture adapter for Excel (native Databricks reader is unavailable here).
    schema = StructType([StructField(name, StringType(), True) for name in CUSTOMER_FIELDS])
    customers = build_customer_dimension(spark.createDataFrame(customer_rows, schema))
    products = build_product_dimension(
        read_bronze(
            spark, PRODUCTS, source_root / PRODUCTS.filename,
            run_id="fact-regression", ingested_at=RUN_AT,
        )
    )
    orders = read_bronze(
        spark, ORDERS, source_root / ORDERS.filename,
        run_id="fact-regression", ingested_at=RUN_AT,
    )
    result = build_order_fact(orders, customers, products).cache()
    try:
        yield result
    finally:
        result.unpersist()


def _product_classification_oracle(path: Path):
    attributes = defaultdict(lambda: (set(), set()))
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            category, subcategory = attributes[_text(row["Product ID"])]
            for values, field in ((category, "Category"), (subcategory, "Sub-Category")):
                known = _text(row[field])
                if known is not None:
                    values.add(known)
    resolved = {}
    for key, (category, subcategory) in attributes.items():
        assert len(category) <= 1 and len(subcategory) <= 1, "Classification conflict"
        resolved[key] = (next(iter(category), None), next(iter(subcategory), None))
    return resolved


def _fact_oracle(source_root: Path, customer_rows):
    customers = {record["customer_id"]: record for record in customer_rows}
    assert len(customers) == len(customer_rows), "Unexpected duplicate customer"
    products = _product_classification_oracle(source_root / PRODUCTS.filename)
    with (source_root / ORDERS.filename).open(encoding="utf-8-sig") as stream:
        raw = json.load(stream, parse_float=Decimal, parse_int=Decimal)

    expected = {}
    for row in raw:
        row_id = int(row["Row ID"])
        customer_id = _text(row["Customer ID"])
        product_id = _text(row["Product ID"])
        customer = customers.get(customer_id, {})
        name = customer.get("customer_name")
        country = customer.get("country")
        category, subcategory = products.get(product_id, (None, None))
        order_date = datetime.strptime(row["Order Date"], "%d/%m/%Y").date()
        expected[row_id] = {
            "row_id": row_id,
            "order_id": _text(row["Order ID"]),
            "order_date": order_date,
            "ship_date": datetime.strptime(row["Ship Date"], "%d/%m/%Y").date(),
            "ship_mode": _text(row["Ship Mode"]),
            "customer_id": customer_id,
            "product_id": product_id,
            "quantity": int(row["Quantity"]),
            "price": row["Price"].quantize(CENT),
            "discount": row["Discount"],
            "profit": row["Profit"].quantize(CENT, rounding=ROUND_HALF_UP),
            "order_year": order_date.year,
            "customer_name": name,
            "customer_country": country,
            "product_category": category or "Unknown",
            "product_subcategory": subcategory or "Unknown",
            "customer_matched": customer_id in customers,
            "customer_name_missing": name is None,
            "customer_country_missing": country is None,
            "product_matched": product_id in products,
            "product_classification_missing": category is None or subcategory is None,
        }
    assert len(expected) == len(raw), "Unexpected duplicate order line"
    return expected


def test_full_fact_matches_independent_source_oracle(fact, source_root, customer_rows):
    expected = _fact_oracle(source_root, customer_rows)
    actual = {row.row_id: row.asDict() for row in fact.collect()}
    # Do not include source values or full dictionary diffs in test failures.
    matched = actual == expected
    assert matched, "Fact differs from independent per-line source oracle"


def test_fact_reconciles_grain_profit_and_data_quality(fact):
    unmatched_product = ~F.col("product_matched")

    def count_if(condition):
        return F.sum(F.when(condition, 1).otherwise(0))

    stats = fact.agg(
        F.count("*").alias("lines"),
        F.countDistinct("row_id").alias("unique_lines"),
        F.countDistinct("order_id").alias("orders"),
        F.sum("profit").alias("profit_total"),
        count_if(unmatched_product).alias("product_missing"),
        F.countDistinct(F.when(unmatched_product, F.col("product_id"))).alias(
            "missing_product_ids"
        ),
        F.sum(F.when(unmatched_product, F.col("profit"))).alias("missing_product_profit"),
        count_if(~F.col("customer_matched")).alias("customer_missing"),
        count_if(F.col("customer_name_missing")).alias("name_missing"),
        count_if(F.col("profit") < 0).alias("loss_lines"),
        count_if(F.col("profit") == 0).alias("zero_lines"),
    ).first()
    assert tuple(stats) == (
        9994, 9994, 5009, Decimal("278417.03"), 204, 44,
        Decimal("1999.23"), 0, 137, 1870, 82,
    )


def test_fact_calendar_year_control_totals(fact):
    stats = (
        fact.groupBy("order_year").agg(F.count("*").alias("lines"), F.sum("profit"))
        .orderBy("order_year")
        .collect()
    )
    assert [tuple(row) for row in stats] == [
        (2014, 1993, Decimal("39185.75")),
        (2015, 2102, Decimal("63073.09")),
        (2016, 2587, Decimal("65073.23")),
        (2017, 3312, Decimal("111084.96")),
    ]


@pytest.fixture(scope="module")
def gold_aggregate(fact):
    result = build_profit_aggregate(fact).cache()
    try:
        yield result
    finally:
        result.unpersist()


def test_gold_matches_independent_source_group_oracle(gold_aggregate, source_root, customer_rows):
    # Group the independently parsed source oracle, not the actual Silver fact.
    # Include all groups and both measures, and keep source identities private.
    expected = {}
    for row in _fact_oracle(source_root, customer_rows).values():
        key = (
            row["order_year"], row["product_category"],
            row["product_subcategory"], row["customer_id"],
        )
        name, profit, count = expected.get(key, (row["customer_name"], Decimal("0.00"), 0))
        expected[key] = (name, profit + row["profit"], count + 1)

    actual = {}
    rows = gold_aggregate.collect()
    for row in rows:
        key = (row.order_year, row.product_category, row.product_subcategory, row.customer_id)
        actual[key] = (row.customer_name, row.total_profit, row.order_line_count)
    assert len(actual) == len(rows), "Duplicate Gold grain"
    matched = actual == expected
    assert matched, "Gold differs from independent source aggregation oracle"


def test_gold_snapshot_grain_and_control_totals(gold_aggregate):
    stats = gold_aggregate.agg(
        F.count("*"),
        F.sum("order_line_count"),
        F.sum("total_profit"),
    ).first()
    assert tuple(stats) == (8129, 9994, Decimal("278417.03"))


def test_gold_annual_and_unknown_control_totals(gold_aggregate):
    annual = (
        gold_aggregate.groupBy("order_year")
        .agg(F.sum("order_line_count"), F.sum("total_profit"))
        .orderBy("order_year")
        .collect()
    )
    assert [tuple(row) for row in annual] == [
        (2014, 1993, Decimal("39185.75")),
        (2015, 2102, Decimal("63073.09")),
        (2016, 2587, Decimal("65073.23")),
        (2017, 3312, Decimal("111084.96")),
    ]
    unknown = gold_aggregate.where(
        (F.col("product_category") == "Unknown") | (F.col("product_subcategory") == "Unknown")
    ).agg(F.sum("order_line_count"), F.sum("total_profit")).first()
    assert tuple(unknown) == (204, Decimal("1999.23"))


@pytest.fixture(scope="module")
def sql_reports(spark, gold_aggregate):
    from uuid import uuid4

    view = "gold_snapshot_" + uuid4().hex
    gold_aggregate.createOrReplaceTempView(view)
    try:
        yield build_sql_reports(spark, view)
    finally:
        spark.catalog.dropTempView(view)


@pytest.fixture(scope="module")
def source_report_oracle(source_root, customer_rows):
    return _fact_oracle(source_root, customer_rows)


@pytest.mark.parametrize(("report_name", "keys", "expected_count"), [
    ("profit_by_year", ("order_year",), 4),
    ("profit_by_year_category", ("order_year", "product_category"), 16),
    ("profit_by_customer", ("customer_id", "customer_name"), 793),
    ("profit_by_customer_year", ("customer_id", "order_year", "customer_name"), 2499),
])
def test_sql_report_matches_independent_source_oracle(
    sql_reports, source_report_oracle, report_name, keys, expected_count,
):
    # Independent Python grouping over raw-source-derived order lines, not
    # the SQL implementation or materialized Gold table.
    expected = defaultdict(lambda: Decimal("0.00"))
    for row in source_report_oracle.values():
        expected[tuple(row[key] for key in keys)] += row["profit"]

    rows = sql_reports[report_name].collect()
    actual = {tuple(row[key] for key in keys): row.total_profit for row in rows}
    assert len(rows) == len(actual) == expected_count
    matched = actual == dict(expected)
    assert matched, f"{report_name}: source oracle mismatch"
    assert sum(actual.values()) == Decimal("278417.03")


def test_sql_snapshot_passes_distributed_reconciliation(gold_aggregate, sql_reports):
    validate_sql_reports(gold_aggregate, sql_reports)
