"""Executable requirements for the four Spark SQL reporting outputs."""

from decimal import Decimal
from unittest.mock import Mock
from uuid import uuid4

import pytest
from pyspark.sql import functions as F

from commerce_lakehouse.sql_reporting import (
    ReportingQualityError,
    build_sql_reports,
    validate_sql_reports,
)

pytestmark = pytest.mark.unit
SCHEMA = (
    "order_year int, product_category string, product_subcategory string, "
    "customer_id string, customer_name string, total_profit decimal(38,2), "
    "order_line_count bigint"
)
KEYS = {
    "profit_by_year": ("order_year",),
    "profit_by_year_category": ("order_year", "product_category"),
    "profit_by_customer": ("customer_id", "customer_name"),
    "profit_by_customer_year": ("customer_id", "order_year", "customer_name"),
}


@pytest.fixture(scope="module")
def gold(spark):
    raw = [
        (2020, "Furniture", "Chairs", "C1", "Same Name", "5.20", 2),
        (2020, "Furniture", "Tables", "C1", "Same Name", "-1.20", 1),
        (2021, "Furniture", "Chairs", "C1", "Same Name", "2.00", 1),
        (2020, "Office Supplies", "Paper", "C2", "Same Name", "3.00", 1),
        (2021, "Unknown", "Unknown", "C3", None, "-2.00", 2),
        (2021, "Unknown", "Unknown", "C4", None, "0.00", 1),
    ]
    return spark.createDataFrame(
        [(*row[:5], Decimal(row[5]), row[6]) for row in raw], SCHEMA
    )


@pytest.fixture
def reports(spark, gold):
    name = "gold_test_" + uuid4().hex
    gold.createOrReplaceTempView(name)
    try:
        yield lambda: build_sql_reports(spark, name)
    finally:
        spark.catalog.dropTempView(name)


def test_four_reports_use_spark_sql():
    spark = Mock()
    result = build_sql_reports(spark, "commerce.gold.agg_profit")
    assert list(result) == list(KEYS)
    assert spark.sql.call_count == 4
    assert all("commerce" in call.args[0] and "agg_profit" in call.args[0]
               for call in spark.sql.call_args_list)
    assert all("group by" in call.args[0].lower() for call in spark.sql.call_args_list)


@pytest.mark.parametrize("name", [
    "", "gold.agg_profit", "commerce.gold.agg_profit; DROP TABLE x",
    "commerce.gold.a-b", "commerce.gold.agg_profit -- x", "commerce..agg_profit",
])
def test_invalid_source_identifier_is_rejected_before_query(name):
    spark = Mock()
    with pytest.raises(ValueError, match="identifier"):
        build_sql_reports(spark, name)
    spark.sql.assert_not_called()


def test_exact_report_schema_and_order(reports):
    reports = reports()
    assert list(reports) == list(KEYS)
    for name, keys in KEYS.items():
        assert reports[name].columns == [*keys, "total_profit"]
        assert dict(reports[name].dtypes)["total_profit"] == "decimal(38,2)"


def test_yearly_profit(reports):
    reports = reports()
    assert [tuple(row) for row in reports["profit_by_year"].collect()] == [
        (2020, Decimal("7.00")), (2021, Decimal("0.00")),
    ]


def test_year_category_profit_and_unknown_retention(reports):
    reports = reports()
    assert [tuple(row) for row in reports["profit_by_year_category"].collect()] == [
        (2020, "Furniture", Decimal("4.00")),
        (2020, "Office Supplies", Decimal("3.00")),
        (2021, "Furniture", Decimal("2.00")),
        (2021, "Unknown", Decimal("-2.00")),
    ]


def test_customer_report_keeps_distinct_ids_and_nullable_names(reports):
    reports = reports()
    assert [tuple(row) for row in reports["profit_by_customer"].collect()] == [
        ("C1", "Same Name", Decimal("6.00")),
        ("C2", "Same Name", Decimal("3.00")),
        ("C3", None, Decimal("-2.00")),
        ("C4", None, Decimal("0.00")),
    ]


def test_customer_year_report(reports):
    reports = reports()
    assert [tuple(row) for row in reports["profit_by_customer_year"].collect()] == [
        ("C1", 2020, "Same Name", Decimal("4.00")),
        ("C1", 2021, "Same Name", Decimal("2.00")),
        ("C2", 2020, "Same Name", Decimal("3.00")),
        ("C3", 2021, None, Decimal("-2.00")),
        ("C4", 2021, None, Decimal("0.00")),
    ]


def test_all_correct_reports_reconcile(gold, reports):
    reports = reports()
    validate_sql_reports(gold, reports)
    assert all(frame.agg(F.sum("total_profit")).first()[0] == Decimal("7.00")
               for frame in reports.values())


@pytest.mark.parametrize("fault", [
    "missing_report", "extra_report", "wrong_schema", "missing_group",
    "duplicate_group", "same_total_wrong_distribution", "null_profit",
])
def test_validation_rejects_inconsistent_outputs(gold, reports, fault):
    reports = reports()
    name = "profit_by_year"
    frame = reports[name]
    if fault == "missing_report":
        del reports[name]
    elif fault == "extra_report":
        reports["extra"] = frame
    elif fault == "wrong_schema":
        reports[name] = frame.withColumnRenamed("total_profit", "profit")
    elif fault == "missing_group":
        reports[name] = frame.limit(1)
    elif fault == "duplicate_group":
        reports[name] = frame.unionByName(frame.limit(1))
    elif fault == "same_total_wrong_distribution":
        reports[name] = frame.withColumn("total_profit", (
            F.col("total_profit") + F.when(F.col("order_year") == 2020, 1).otherwise(-1)
        ).cast("decimal(38,2)"))
    else:
        reports[name] = frame.withColumn("total_profit", F.lit(None).cast("decimal(38,2)"))
    with pytest.raises(ReportingQualityError):
        validate_sql_reports(gold, reports)


def test_exact_large_decimal_sum(spark):
    amount = Decimal("999999999999999999.99")
    frame = spark.createDataFrame([
        (2020, "A", "X", "C1", None, amount, 1),
        (2020, "A", "Y", "C1", None, amount, 1),
    ], SCHEMA)
    name = "gold_test_" + uuid4().hex
    frame.createOrReplaceTempView(name)
    try:
        reports = build_sql_reports(spark, name)
        validate_sql_reports(frame, reports)
        assert reports["profit_by_year"].first().total_profit == Decimal("1999999999999999999.98")
    finally:
        spark.catalog.dropTempView(name)
