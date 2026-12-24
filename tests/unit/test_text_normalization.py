"""Regression cases for Silver residual whitespace observed on Databricks."""

from decimal import Decimal

import pytest

from commerce_lakehouse.aggregation import (
    AggregationQualityError,
    build_profit_aggregate,
)
from commerce_lakehouse.text_normalization import (
    invalid_text,
    invalid_text_count,
    normalized_text,
)

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("raw,expected", [
    ("Example Customer", "Example Customer"),
    (" Example Customer", "Example Customer"),
    (" " * 13 + "Example Customer", "Example Customer"),
    (" " * 9 + "Example Customer" + " " * 7, "Example Customer"),
    ("Example Customer   ", "Example Customer"),
    (" \t\nExample  Customer\r\t ", "Example  Customer"),
    ("\u00a0\u2003Example Customer\u3000", "Example Customer"),
    ("\u2003 \t Éxample  Customer \u00a0 ", "Éxample  Customer"),
    ("A\u00a0B", "A\u00a0B"),
    ("", None),
    (" \t\u2003 ", None),
    (None, None),
])
def test_canonical_text_and_idempotence(spark, raw, expected):
    frame = spark.createDataFrame([(raw,)], "name string")
    canonical = frame.select(normalized_text("name"))
    assert canonical.first().name == expected
    assert canonical.select(normalized_text("name")).first().name == expected
    assert canonical.select(invalid_text("name", nullable=True)).first()[0] is False
    assert canonical.select(invalid_text("name")).first()[0] is (expected is None)
    assert frame.select(invalid_text("name", nullable=True)).first()[0] is (
        raw is not None and raw != expected
    )


def test_invalid_text_count_counts_rows_not_invalid_fields(spark):
    frame = spark.createDataFrame([
        ("  A", "B  ", 1), ("A", None, 2), (None, "\t", 3),
        ("A B", "C", 4), (None, None, 5),
    ], "a string, b string, n int")
    assert frame.agg(invalid_text_count(frame)).first()[0] == 2
    numeric = frame.select("n")
    assert numeric.agg(invalid_text_count(numeric)).first()[0] == 0


@pytest.mark.parametrize("name", [" " * 13 + "Example Customer", "Example Customer  ",
                                  "\u2003Example Customer\u00a0"])
def test_gold_still_rejects_residual_name_whitespace(spark, name):
    fact = spark.createDataFrame(
        [(1, 2020, "Furniture", "Chairs", "C-1", name, Decimal("1.23"))],
        "row_id bigint, order_year int, product_category string, product_subcategory string, "
        "customer_id string, customer_name string, profit decimal(20,2)",
    )
    with pytest.raises(AggregationQualityError, match="customer_name"):
        build_profit_aggregate(fact)
    result = build_profit_aggregate(fact.withColumn("customer_name", normalized_text("customer_name")))
    assert result.select("customer_name", "total_profit").first() == ("Example Customer", Decimal("1.23"))
