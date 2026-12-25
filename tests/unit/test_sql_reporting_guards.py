"""Additional defensive reporting tests; original RED tests remain unchanged."""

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
    "order_year int, product_category string, customer_id string, "
    "customer_name string, total_profit decimal(38,2)"
)


def _reports(spark, frame):
    name = "gold_guard_" + uuid4().hex
    frame.createOrReplaceTempView(name)
    return build_sql_reports(spark, name)


def test_non_string_identifier_rejected():
    spark = Mock()
    with pytest.raises(ValueError, match="identifier"):
        build_sql_reports(spark, None)
    spark.sql.assert_not_called()


@pytest.mark.parametrize("fault", ["missing", "ambiguous", "wrong_type"])
def test_invalid_gold_schema_rejected(spark, fault):
    gold = spark.createDataFrame([(2020, "A", "C1", None, Decimal("1.00"))], SCHEMA)
    reports = _reports(spark, gold)
    if fault == "missing":
        invalid = gold.drop("customer_id")
    elif fault == "ambiguous":
        invalid = gold.withColumn("CUSTOMER_ID_ALIAS", F.col("customer_id")).select(
            "*", F.col("CUSTOMER_ID_ALIAS").alias("CUSTOMER_ID")
        )
    else:
        invalid = gold.withColumn("total_profit", F.col("total_profit").cast("double"))
    with pytest.raises(ReportingQualityError, match="invalid schema"):
        validate_sql_reports(invalid, reports)


@pytest.mark.parametrize("field", ["order_year", "product_category", "customer_id", "total_profit"])
def test_null_mandatory_gold_fields_rejected(spark, field):
    gold = spark.createDataFrame([(2020, "A", "C1", None, Decimal("1.00"))], SCHEMA)
    reports = _reports(spark, gold)
    invalid = gold.withColumn(field, F.lit(None).cast(gold.schema[field].dataType))
    with pytest.raises(ReportingQualityError, match="null mandatory"):
        validate_sql_reports(invalid, reports)


def test_empty_gold_snapshot_rejected(spark):
    gold = spark.createDataFrame([], SCHEMA)
    with pytest.raises(ReportingQualityError, match="empty input"):
        validate_sql_reports(gold, _reports(spark, gold))


def test_gold_decimal_overflow_rejected(spark):
    amount = Decimal("999999999999999999999999999999999999.99")
    gold = spark.createDataFrame([
        (2020, "A", "C1", None, amount),
        (2021, "A", "C1", None, amount),
    ], SCHEMA)
    with pytest.raises(ReportingQualityError, match="overflow"):
        validate_sql_reports(gold, _reports(spark, gold))


def test_inconsistent_customer_name_is_not_hidden_by_sql_max(spark):
    gold = spark.createDataFrame([
        (2020, "A", "C1", "Name A", Decimal("1.00")),
        (2020, "B", "C1", "Name B", Decimal("2.00")),
    ], SCHEMA)
    with pytest.raises(ReportingQualityError, match="profit_by_customer"):
        validate_sql_reports(gold, _reports(spark, gold))
