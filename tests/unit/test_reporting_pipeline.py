"""Read-only reporting sequencing and bounded cloud acceptance controls."""

from decimal import Decimal
from unittest.mock import Mock, call, patch

import pytest
from pyspark.sql import functions as F

from commerce_lakehouse import reporting_pipeline as pipeline
from commerce_lakehouse.config import PipelineConfig
from commerce_lakehouse.sql_reporting import ReportingQualityError

pytestmark = pytest.mark.unit
CONFIG = PipelineConfig()
MODULE = "commerce_lakehouse.reporting_pipeline"


def test_verified_gold_precedes_queries_and_reconciliation():
    spark = Mock()
    actual = Mock()
    prepared = Mock(
        target_table=CONFIG.table("gold", "agg_profit"),
        silver_run_id="silver-1", bronze_run_id="bronze-1",
        source_rows=10, target_rows=5, total_profit=Decimal("12.34"),
    )
    reports = {"example": Mock()}
    calls = Mock()
    calls.verify.return_value = ("gold-1", prepared, actual)
    calls.build.return_value = reports
    with (
        patch(f"{MODULE}.verified_gold", calls.verify),
        patch(f"{MODULE}.build_sql_reports", calls.build),
        patch(f"{MODULE}.validate_sql_reports", calls.validate),
    ):
        result = pipeline.run_reporting(spark, CONFIG)
    assert calls.mock_calls == [
        call.verify(spark, CONFIG),
        call.build(spark, prepared.target_table),
        call.validate(actual, reports),
    ]
    assert (result.gold_run_id, result.silver_run_id, result.bronze_run_id) == (
        "gold-1", "silver-1", "bronze-1",
    )
    assert (result.source_rows, result.gold_rows, result.total_profit) == (
        10, 5, Decimal("12.34"),
    )
    assert result.reports is reports
    spark.assert_not_called()
    assert spark.mock_calls == []


def test_failed_gold_gate_never_executes_sql():
    with (
        patch(f"{MODULE}.verified_gold", side_effect=RuntimeError("stale lineage")),
        patch(f"{MODULE}.build_sql_reports") as build,
        patch(f"{MODULE}.validate_sql_reports") as validate,
    ):
        with pytest.raises(RuntimeError, match="stale lineage"):
            pipeline.run_reporting(Mock(), CONFIG)
    build.assert_not_called()
    validate.assert_not_called()


def test_failed_reconciliation_prevents_success_result():
    prepared = Mock(target_table=CONFIG.table("gold", "agg_profit"))
    with (
        patch(f"{MODULE}.verified_gold", return_value=("gold", prepared, Mock())),
        patch(f"{MODULE}.build_sql_reports", return_value={}),
        patch(f"{MODULE}.validate_sql_reports", side_effect=ReportingQualityError("bad report")),
    ):
        with pytest.raises(ReportingQualityError, match="bad report"):
            pipeline.run_reporting(Mock(), CONFIG)


@pytest.fixture(scope="module")
def report(spark):
    return spark.createDataFrame([
        ("C1", None, Decimal("4.00")),
        ("C2", "Synthetic", Decimal("-1.00")),
    ], "customer_id string, customer_name string, total_profit decimal(38,2)")


def test_report_control_exact_and_order_independent(report):
    first = pipeline.snapshot_report_control(report, 2, Decimal("3.00"))
    second = pipeline.snapshot_report_control(
        report.orderBy(F.col("customer_id").desc()), 2, Decimal("3.00"),
    )
    assert (first.rows, first.total_profit, len(first.fingerprint)) == (2, Decimal("3.00"), 64)
    assert first == second


def test_report_fingerprint_changes_even_when_profit_unchanged(report):
    altered = report.withColumn("customer_name", F.coalesce("customer_name", F.lit("")))
    first = pipeline.snapshot_report_control(report, 2, Decimal("3.00"))
    second = pipeline.snapshot_report_control(altered, 2, Decimal("3.00"))
    assert first.fingerprint != second.fingerprint


@pytest.mark.parametrize(("rows", "profit"), [
    (1, Decimal("3.00")), (3, Decimal("3.00")), (2, Decimal("3.01")),
])
def test_report_control_rejects_wrong_counts_or_profit(report, rows, profit):
    with pytest.raises(ReportingQualityError, match="snapshot control"):
        pipeline.snapshot_report_control(report, rows, profit)


@pytest.mark.parametrize("rows", [0, -1, 100001])
def test_report_control_rejects_unbounded_requests(rows):
    frame = Mock()
    with pytest.raises(ValueError, match="bounded"):
        pipeline.snapshot_report_control(frame, rows, Decimal("3.00"))
    assert frame.mock_calls == []


def test_report_control_rejects_null_profit(report):
    invalid = report.withColumn("total_profit", F.lit(None).cast("decimal(38,2)"))
    with pytest.raises(ReportingQualityError, match="snapshot control"):
        pipeline.snapshot_report_control(invalid, 2, Decimal("3.00"))


def test_read_only_reporting_wires_real_sql_to_verified_snapshot(spark):
    from uuid import uuid4

    gold = spark.createDataFrame([
        (2020, "A", "C1", "Synthetic", Decimal("4.00")),
        (2021, "Unknown", "C2", None, Decimal("-1.00")),
    ], "order_year int, product_category string, customer_id string, "
       "customer_name string, total_profit decimal(38,2)")
    name = "verified_gold_" + uuid4().hex
    gold.createOrReplaceTempView(name)
    prepared = Mock(
        target_table=name, silver_run_id="silver", bronze_run_id="bronze",
        source_rows=2, target_rows=2, total_profit=Decimal("3.00"),
    )
    try:
        with patch(f"{MODULE}.verified_gold", return_value=("gold", prepared, gold)):
            result = pipeline.run_reporting(spark, CONFIG)
        assert result.source_table == name
        assert set(result.reports) == {
            "profit_by_year", "profit_by_year_category",
            "profit_by_customer", "profit_by_customer_year",
        }
        for report in result.reports.values():
            control = pipeline.snapshot_report_control(report, 2, Decimal("3.00"))
            assert control.rows == 2
    finally:
        spark.catalog.dropTempView(name)
