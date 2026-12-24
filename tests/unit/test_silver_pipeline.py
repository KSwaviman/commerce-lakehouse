"""Verify publication gates and failure handling without requiring Delta locally."""

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from pyspark.sql import functions as F

from commerce_lakehouse import silver_pipeline as pipeline
from commerce_lakehouse.config import PipelineConfig

pytestmark = pytest.mark.unit
CONFIG = PipelineConfig()
MODULE = "commerce_lakehouse.silver_pipeline"


@pytest.fixture
def expected(spark):
    return spark.createDataFrame([(1, "example"), (2, None)], "id long, label string")


def test_reconcile_accepts_same_values_in_different_order(expected):
    pipeline.reconcile_table(expected.orderBy(F.col("id").desc()), expected, 2, "test")


def test_reconcile_rejects_same_count_but_changed_value(expected):
    actual = expected.withColumn("label", F.lit("changed"))
    with pytest.raises(pipeline.SilverPublicationError, match="business values"):
        pipeline.reconcile_table(actual, expected, 2, "test")


def test_reconcile_rejects_duplicate_substitution(expected, spark):
    actual = spark.createDataFrame([(1, "example"), (1, "example")], expected.schema)
    with pytest.raises(pipeline.SilverPublicationError, match="business values"):
        pipeline.reconcile_table(actual, expected, 2, "test")


def test_reconcile_rejects_wrong_schema(expected):
    with pytest.raises(pipeline.SilverPublicationError, match="schema"):
        pipeline.reconcile_table(expected.drop("label"), expected, 2, "test")


def test_reconcile_rejects_wrong_count(expected):
    with pytest.raises(pipeline.SilverPublicationError, match="row count"):
        pipeline.reconcile_table(expected.limit(1), expected, 2, "test")


@pytest.mark.parametrize("table_type", ["EXTERNAL", "VIEW"])
def test_target_protection_rejects_nonmanaged_tables(expected, table_type):
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    spark.catalog.getTable.return_value = SimpleNamespace(
        isTemporary=False, tableType=table_type
    )
    with pytest.raises(pipeline.SilverPublicationError, match="managed"):
        pipeline.check_target(spark, "test", expected)


def test_target_protection_rejects_incompatible_schema(expected):
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    spark.catalog.getTable.return_value = SimpleNamespace(
        isTemporary=False, tableType="MANAGED"
    )
    spark.table.return_value = expected.drop("label")
    with pytest.raises(pipeline.SilverPublicationError, match="schema"):
        pipeline.check_target(spark, "test", expected)


def test_latest_success_not_used_when_newer_run_failed(spark):
    events = spark.createDataFrame([
        ("old", "bronze", "SUCCEEDED", 1),
        ("new", "bronze", "FAILED", 2),
    ], "run_id string, stage string, status string, event_at long")
    mock = Mock()
    mock.table.return_value = events
    with pytest.raises(pipeline.SilverPublicationError, match="latest stage"):
        pipeline.latest_successful_run(mock, CONFIG, "bronze")


def test_latest_success_requires_one_start_and_terminal_event(spark):
    events = spark.createDataFrame([
        ("new", "bronze", "STARTED", 1),
        ("new", "bronze", "SUCCEEDED", 2),
        ("new", "bronze", "SUCCEEDED", 3),
    ], "run_id string, stage string, status string, event_at long")
    mock = Mock()
    mock.table.return_value = events
    with pytest.raises(pipeline.SilverPublicationError, match="inconsistent"):
        pipeline.latest_successful_run(mock, CONFIG, "bronze")


def test_latest_success_returns_exact_run_id(spark):
    events = spark.createDataFrame([
        ("old", "bronze", "FAILED", 1),
        ("new", "bronze", "STARTED", 2),
        ("new", "bronze", "SUCCEEDED", 3),
        ("silver", "silver", "STARTED", 4),
    ], "run_id string, stage string, status string, event_at long")
    mock = Mock()
    mock.table.return_value = events
    assert pipeline.latest_successful_run(mock, CONFIG, "bronze") == "new"


@pytest.fixture
def prepared():
    return pipeline.PreparedSilver(
        "bronze-1",
        tuple((CONFIG.table("silver", n), Mock(), count)
              for n, count in zip(pipeline.SILVER_TABLES, (2, 3, 4), strict=True)),
        Decimal("12.34"),
    )


def test_successful_publication_preflights_all_targets_and_audits_lineage(prepared):
    spark = Mock()
    with (
        patch(f"{MODULE}.prepare_silver", return_value=prepared),
        patch(f"{MODULE}._audit_run") as audit,
        patch(f"{MODULE}.check_target") as check,
        patch(f"{MODULE}._publish") as publish,
        patch(f"{MODULE}._append") as detail,
    ):
        def verify_preflight(*args):
            assert check.call_count == 3

        publish.side_effect = verify_preflight
        result = pipeline.run_silver(spark, CONFIG)
    assert result.bronze_run_id == "bronze-1"
    assert result.total_profit == Decimal("12.34")
    assert [item.rows for item in result.tables] == [2, 3, 4]
    assert publish.call_count == detail.call_count == 3
    assert all(call.args[3][1] == "bronze-1" for call in detail.call_args_list)
    assert audit.call_args_list[0].args[3:] == ("STARTED", "validate", 0)
    assert audit.call_args_list[-1].args[3:] == ("SUCCEEDED", "complete", 9)


def test_validation_failure_prevents_any_publication():
    spark = Mock()
    error = pipeline.SilverPublicationError("bad input")
    with (
        patch(f"{MODULE}.prepare_silver", side_effect=error),
        patch(f"{MODULE}._audit_run") as audit,
        patch(f"{MODULE}._publish") as publish,
        pytest.raises(pipeline.SilverPublicationError),
    ):
        pipeline.run_silver(spark, CONFIG)
    publish.assert_not_called()
    assert audit.call_args.args[3:] == ("FAILED", "validate", 0, "SilverPublicationError")


def test_second_target_preflight_failure_prevents_all_writes(prepared):
    with (
        patch(f"{MODULE}.prepare_silver", return_value=prepared),
        patch(f"{MODULE}._audit_run"),
        patch(f"{MODULE}.check_target", side_effect=[None, RuntimeError("blocked")]),
        patch(f"{MODULE}._publish") as publish,
        pytest.raises(RuntimeError, match="blocked"),
    ):
        pipeline.run_silver(Mock(), CONFIG)
    publish.assert_not_called()


def test_partial_write_failure_is_audited_and_not_marked_success(prepared):
    with (
        patch(f"{MODULE}.prepare_silver", return_value=prepared),
        patch(f"{MODULE}.check_target"),
        patch(f"{MODULE}._audit_run") as audit,
        patch(f"{MODULE}._append") as detail,
        patch(f"{MODULE}._publish", side_effect=[None, RuntimeError("write failed")]),
        pytest.raises(RuntimeError, match="write failed"),
    ):
        pipeline.run_silver(Mock(), CONFIG)
    assert detail.call_count == 1
    assert audit.call_args.args[3:] == ("FAILED", "publish", 2, "RuntimeError")
    assert all(call.args[3] != "SUCCEEDED" for call in audit.call_args_list)


def test_unavailable_initial_audit_blocks_business_writes():
    with (
        patch(f"{MODULE}._audit_run", side_effect=RuntimeError("audit unavailable")),
        patch(f"{MODULE}.prepare_silver") as prepare,
        patch(f"{MODULE}._publish") as publish,
        pytest.raises(RuntimeError, match="audit unavailable"),
    ):
        pipeline.run_silver(Mock(), CONFIG)
    prepare.assert_not_called()
    publish.assert_not_called()


def test_failure_audit_does_not_mask_original_exception():
    with (
        patch(f"{MODULE}._audit_run", side_effect=[None, RuntimeError("audit unavailable")]),
        patch(f"{MODULE}.prepare_silver", side_effect=ValueError("original failure")),
        pytest.raises(ValueError, match="original failure"),
    ):
        pipeline.run_silver(Mock(), CONFIG)


@pytest.fixture(scope="module")
def audited_bronze(spark):
    """Small in-memory Bronze and monitoring tables with valid lineage."""
    from datetime import UTC, datetime

    from commerce_lakehouse.bronze_pipeline import FILE_SCHEMA, RUN_SCHEMA
    from commerce_lakehouse.schemas import CUSTOMERS, ORDERS, PRODUCTS

    now = datetime(2026, 1, 1, tzinfo=UTC)
    source_rows = (
        (CUSTOMERS, [("C1", "Example", None, None, None, "Retail", "X", "Y", "Z", "123", "R")]),
        (PRODUCTS, [("P1", "Category", "Sub", "Example", "Z", "2.00"),
                    ("P1", "Category", "Sub", "Other", "Z", "3.00")]),
        (ORDERS, [("1", "O1", "1/1/2020", "2/1/2020", "Standard", "C1", "P1",
                   "1", "10.00", "0", "3.235"),
                  ("2", "O1", "1/1/2020", "2/1/2020", "Standard", "C1", "P404",
                   "1", "10.00", "0", "-1.00")]),
    )
    tables = {}
    file_events = []
    for contract, records in source_rows:
        name = CONFIG.table("bronze", contract.bronze_table)
        frame = spark.createDataFrame(
            records, ", ".join(f"{column} string" for column in contract.bronze_columns)
        ).select(
            "*",
            F.lit(contract.filename).alias("_source_file"),
            F.lit("a" * 64).alias("_source_sha256"),
            F.lit("bronze-1").alias("_run_id"),
            F.lit(now).cast("timestamp").alias("_ingested_at"),
        )
        tables[name] = frame
        file_events.append(("bronze-1", contract.filename, "a" * 64, name,
                            len(records), len(records), now))
    tables[CONFIG.table("monitoring", "ingestion_files")] = spark.createDataFrame(
        file_events, FILE_SCHEMA
    )
    tables[CONFIG.table("monitoring", "pipeline_runs")] = spark.createDataFrame([
        ("bronze-1", "bronze", "STARTED", now, "validate", None, 0, None),
        ("bronze-1", "bronze", "SUCCEEDED", now.replace(second=1), "complete", None, 5, None),
    ], RUN_SCHEMA)
    return tables


def test_prepared_silver_reconciles_real_transformations(audited_bronze):
    spark = Mock()
    spark.table.side_effect = audited_bronze.__getitem__
    result = pipeline.prepare_silver(spark, CONFIG)
    assert result.bronze_run_id == "bronze-1"
    assert [count for _, _, count in result.tables] == [1, 1, 2]
    assert result.total_profit == Decimal("2.24")
    rows = result.tables[-1][1].orderBy("row_id").select(
        "profit", "product_matched"
    ).collect()
    assert [tuple(row) for row in rows] == [(Decimal("3.24"), True), (Decimal("-1"), False)]


def test_bronze_mixed_lineage_is_rejected(audited_bronze):
    tables = dict(audited_bronze)
    name = CONFIG.table("bronze", "raw_products")
    tables[name] = tables[name].withColumn("_run_id", F.lit("different"))
    spark = Mock()
    spark.table.side_effect = tables.__getitem__
    with pytest.raises(pipeline.SilverPublicationError, match="lineage/count"):
        pipeline.verified_bronze(spark, CONFIG)


def test_bronze_missing_file_audit_is_rejected(audited_bronze):
    tables = dict(audited_bronze)
    name = CONFIG.table("monitoring", "ingestion_files")
    tables[name] = tables[name].limit(2)
    spark = Mock()
    spark.table.side_effect = tables.__getitem__
    with pytest.raises(pipeline.SilverPublicationError, match="three file"):
        pipeline.verified_bronze(spark, CONFIG)


def test_silver_preflight_rejects_residual_dimension_whitespace(audited_bronze):
    spark = Mock()
    spark.table.side_effect = audited_bronze.__getitem__
    original = pipeline.build_customer_dimension

    def residual(raw):
        return original(raw).withColumn("customer_name", F.lit("   Example"))

    with (
        patch(f"{MODULE}.build_customer_dimension", side_effect=residual),
        pytest.raises(pipeline.SilverPublicationError, match="non-normalized text"),
    ):
        pipeline.prepare_silver(spark, CONFIG)


def test_silver_postpublication_rejects_residual_text(spark):
    # Exact target-to-expected reconciliation can pass if BOTH contain the
    # same defect. Canonical representation is an additional independent gate.
    bad = spark.createDataFrame([("   Example",)], "customer_name string")
    mock = Mock()
    mock.table.return_value = bad
    with (
        patch(f"{MODULE}.reconcile_table") as reconcile,
        pytest.raises(pipeline.SilverPublicationError, match="after publication"),
    ):
        pipeline._publish(mock, "test", Mock(), 1)
    reconcile.assert_called_once()
