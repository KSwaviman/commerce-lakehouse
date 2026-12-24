"""Executable acceptance tests for the Gold profit aggregate."""

from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from commerce_lakehouse.aggregation import (
    AggregationQualityError,
    build_profit_aggregate,
)

pytestmark = pytest.mark.unit

FACT_SCHEMA = (
    "row_id bigint, order_year int, product_category string, "
    "product_subcategory string, customer_id string, customer_name string, "
    "profit decimal(20,2)"
)
EXPECTED_TYPES = {
    "order_year": "int",
    "product_category": "string",
    "product_subcategory": "string",
    "customer_id": "string",
    "customer_name": "string",
    "total_profit": "decimal(38,2)",
    "order_line_count": "bigint",
}


def line(row_id=1, year=2020, category="Furniture", subcategory="Chairs",
         customer_id="C-1", customer_name="Example Customer", profit="1.23"):
    return (row_id, year, category, subcategory, customer_id, customer_name,
            Decimal(profit) if profit is not None else None)


def fact_frame(spark, *records):
    return spark.createDataFrame(list(records), FACT_SCHEMA)


def test_gold_exact_schema_and_value(spark):
    fact = fact_frame(spark, line()).withColumn("irrelevant", F.lit("ignored"))
    result = build_profit_aggregate(fact)
    assert dict(result.dtypes) == EXPECTED_TYPES
    assert result.columns == list(EXPECTED_TYPES)
    assert result.first().asDict() == {
        "order_year": 2020,
        "product_category": "Furniture",
        "product_subcategory": "Chairs",
        "customer_id": "C-1",
        "customer_name": "Example Customer",
        "total_profit": Decimal("1.23"),
        "order_line_count": 1,
    }


def test_each_grouping_dimension_changes_the_grain(spark):
    fact = fact_frame(
        spark,
        line(1, profit="1.23"),
        line(2, profit="-0.23"),
        line(3, year=2021, profit="2.00"),
        line(4, category="Office Supplies", profit="3.00"),
        line(5, subcategory="Tables", profit="4.00"),
        line(6, customer_id="C-2", profit="5.00"),
    )
    actual = {
        tuple(row[name] for name in tuple(EXPECTED_TYPES)[:4]):
        (row.total_profit, row.order_line_count)
        for row in build_profit_aggregate(fact).collect()
    }
    assert actual == {
        (2020, "Furniture", "Chairs", "C-1"): (Decimal("1.00"), 2),
        (2021, "Furniture", "Chairs", "C-1"): (Decimal("2.00"), 1),
        (2020, "Office Supplies", "Chairs", "C-1"): (Decimal("3.00"), 1),
        (2020, "Furniture", "Tables", "C-1"): (Decimal("4.00"), 1),
        (2020, "Furniture", "Chairs", "C-2"): (Decimal("5.00"), 1),
    }


def test_missing_customer_names_do_not_merge_distinct_ids(spark):
    fact = fact_frame(
        spark,
        line(1, customer_name=None),
        line(2, customer_name=None, customer_id="C-2"),
        line(3, customer_name=None),
    )
    rows = build_profit_aggregate(fact).orderBy("customer_id").collect()
    assert len(rows) == 2
    assert [row.customer_name for row in rows] == [None, None]
    assert [(row.customer_id, row.total_profit, row.order_line_count) for row in rows] == [
        ("C-1", Decimal("2.46"), 2), ("C-2", Decimal("1.23"), 1),
    ]


def test_distinct_ids_with_identical_names_are_separate(spark):
    fact = fact_frame(spark, line(1), line(2, customer_id="C-2"))
    rows = build_profit_aggregate(fact).collect()
    assert len(rows) == 2
    assert {row.customer_id for row in rows} == {"C-1", "C-2"}


def test_signed_zero_and_unknown_classification_are_retained(spark):
    fact = fact_frame(
        spark,
        line(1, profit="3.25"),
        line(2, profit="-3.25"),
        line(3, category="Unknown", subcategory="Unknown", profit="-9.99"),
        line(4, category="Unknown", subcategory="Unknown", profit="0.00"),
    )
    rows = {row.product_category: row for row in build_profit_aggregate(fact).collect()}
    assert rows["Furniture"].total_profit == Decimal("0.00")
    assert rows["Furniture"].order_line_count == 2
    assert rows["Unknown"].total_profit == Decimal("-9.99")
    assert rows["Unknown"].order_line_count == 2
    assert rows["Unknown"].product_subcategory == "Unknown"


def test_sum_uses_wide_exact_decimal_and_never_float(spark):
    fact = fact_frame(
        spark,
        line(1, profit="999999999999999999.99"),
        line(2, profit="999999999999999999.99"),
        line(3, profit="-0.01"),
    )
    row = build_profit_aggregate(fact).first()
    assert row.total_profit == Decimal("1999999999999999999.97")
    assert row.order_line_count == 3


def test_same_business_content_independent_of_input_order(spark):
    records = [line(1, profit="3.24"), line(2, profit="-1.00"), line(3, year=2021)]
    forward = build_profit_aggregate(fact_frame(spark, *records)).collect()
    reverse = build_profit_aggregate(fact_frame(spark, *reversed(records))).collect()
    assert set(forward) == set(reverse)


@pytest.mark.parametrize(
    "changes,field",
    [
        ({"row_id": None}, "row_id"),
        ({"row_id": 0}, "row_id"),
        ({"row_id": -1}, "row_id"),
        ({"year": None}, "order_year"),
        ({"year": 0}, "order_year"),
        ({"year": 10000}, "order_year"),
        ({"category": None}, "product_category"),
        ({"category": " \t "}, "product_category"),
        ({"subcategory": None}, "product_subcategory"),
        ({"subcategory": ""}, "product_subcategory"),
        ({"customer_id": None}, "customer_id"),
        ({"customer_id": "  "}, "customer_id"),
        ({"customer_id": " C-1 "}, "customer_id"),
        ({"profit": None}, "profit"),
        ({"customer_name": " "}, "customer_name"),
    ],
)
def test_invalid_fact_values_fail_closed(spark, changes, field):
    with pytest.raises(AggregationQualityError, match=field):
        build_profit_aggregate(fact_frame(spark, line(**changes))).collect()


def test_duplicate_fact_row_id_is_rejected_even_across_groups(spark):
    fact = fact_frame(spark, line(1), line(1, year=2021))
    with pytest.raises(AggregationQualityError, match="row_id"):
        build_profit_aggregate(fact).collect()


@pytest.mark.parametrize("conflicting_name", ["Other Customer", None])
def test_customer_display_name_dependency_is_enforced_across_groups(
    spark, conflicting_name
):
    fact = fact_frame(
        spark,
        line(1),
        line(2, year=2021, category="Other", customer_name=conflicting_name),
    )
    with pytest.raises(AggregationQualityError, match="customer_name"):
        build_profit_aggregate(fact).collect()


def test_empty_required_fact_is_rejected(spark):
    with pytest.raises(AggregationQualityError, match="empty"):
        build_profit_aggregate(fact_frame(spark)).collect()


def test_missing_fact_column_is_reported(spark):
    fact = fact_frame(spark, line()).drop("product_subcategory")
    with pytest.raises(AggregationQualityError, match="product_subcategory"):
        build_profit_aggregate(fact).collect()


def test_wrong_financial_type_is_rejected(spark):
    fact = fact_frame(spark, line()).withColumn("profit", F.col("profit").cast("double"))
    with pytest.raises(AggregationQualityError, match="profit"):
        build_profit_aggregate(fact).collect()


def test_ambiguous_consumed_column_is_rejected(spark):
    fact = fact_frame(spark, line()).select("*", F.col("profit").alias("PROFIT"))
    with pytest.raises(AggregationQualityError, match="profit"):
        build_profit_aggregate(fact).collect()
