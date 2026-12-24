"""Gold lineage, reconciliation and publication tests using real Spark and mocks."""

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import Mock, patch

import pytest
from pyspark.sql import functions as F

from commerce_lakehouse import gold_pipeline as pipeline
from commerce_lakehouse.aggregation import build_profit_aggregate
from commerce_lakehouse.config import PipelineConfig
from commerce_lakehouse.silver_pipeline import PUBLICATION_SCHEMA, SILVER_TABLES

pytestmark = pytest.mark.unit
CONFIG = PipelineConfig()
MODULE = "commerce_lakehouse.gold_pipeline"
NOW = datetime(2026, 1, 1, tzinfo=UTC)
FACT_NAME = CONFIG.table("silver", "fact_orders_enriched")
DETAIL_NAME = CONFIG.table("monitoring", "silver_publications")
GOLD_NAME = CONFIG.table("gold", pipeline.GOLD_TABLE)


@pytest.fixture(scope="module")
def fact(spark):
    return spark.createDataFrame([
        (1, 2020, "A", "B", "C1", "Customer", Decimal("3.25")),
        (2, 2020, "A", "B", "C1", "Customer", Decimal("-1.01")),
        (3, 2021, "Unknown", "Unknown", "C2", None, Decimal("0.00")),
    ], "row_id bigint, order_year int, product_category string, product_subcategory string, "
       "customer_id string, customer_name string, profit decimal(20,2)")


@pytest.fixture(scope="module")
def aggregate(fact):
    return build_profit_aggregate(fact)


@pytest.fixture
def audited_silver(spark, fact):
    counts = dict(zip(SILVER_TABLES, (2, 1, 3), strict=True))
    tables = {
        CONFIG.table("silver", "dim_customers"): spark.range(2),
        CONFIG.table("silver", "dim_products"): spark.range(1),
        FACT_NAME: fact,
        DETAIL_NAME: spark.createDataFrame([
            ("silver-1", "bronze-1", CONFIG.table("silver", name), count, NOW)
            for name, count in counts.items()
        ], PUBLICATION_SCHEMA),
        CONFIG.table("monitoring", "pipeline_runs"): spark.createDataFrame([
            ("bronze-1", "bronze", "STARTED", 1, 0),
            ("bronze-1", "bronze", "SUCCEEDED", 2, 6),
            ("silver-1", "silver", "STARTED", 3, 0),
            ("silver-1", "silver", "SUCCEEDED", 4, 6),
        ], "run_id string, stage string, status string, event_at long, rows_written long"),
    }
    mock = Mock()
    mock.table.side_effect = tables.__getitem__
    return mock, tables


def test_prepare_gold_with_actual_spark_and_audits(audited_silver):
    spark, _ = audited_silver
    result = pipeline.prepare_gold(spark, CONFIG)
    assert (result.silver_run_id, result.bronze_run_id, result.target_table) == (
        "silver-1", "bronze-1", GOLD_NAME
    )
    assert (result.source_rows, result.target_rows, result.total_profit) == (
        3, 2, Decimal("2.24")
    )


@pytest.mark.parametrize("fault,match", [
    ("missing", "incomplete"),
    ("duplicate", "duplicate"),
    ("wrong_target", "incomplete"),
    ("stale", "stale"),
    ("zero_count", "invalid audited count"),
    ("null_count", "invalid audited count"),
    ("terminal", "terminal audit"),
    ("changed_fact", "audited row count"),
    ("changed_dimension", "audited row count"),
])
def test_verified_silver_rejects_invalid_publication(audited_silver, fault, match):
    spark, tables = audited_silver
    events = tables[DETAIL_NAME]
    if fault == "missing":
        tables[DETAIL_NAME] = events.limit(2)
    elif fault == "duplicate":
        tables[DETAIL_NAME] = events.unionByName(events.limit(1))
    elif fault == "wrong_target":
        tables[DETAIL_NAME] = events.withColumn("target_table", F.lit("wrong"))
    elif fault == "stale":
        tables[DETAIL_NAME] = events.withColumn("bronze_run_id", F.lit("older"))
    elif fault in ("zero_count", "null_count"):
        value = 0 if fault == "zero_count" else None
        tables[DETAIL_NAME] = events.withColumn("target_rows", F.lit(value).cast("long"))
    elif fault == "terminal":
        name = CONFIG.table("monitoring", "pipeline_runs")
        tables[name] = tables[name].withColumn("rows_written", F.lit(99))
    elif fault == "changed_fact":
        tables[FACT_NAME] = tables[FACT_NAME].limit(1)
    else:
        name = CONFIG.table("silver", "dim_products")
        tables[name] = tables[name].limit(0)
    with (
        patch(f"{MODULE}.latest_successful_run", side_effect=["bronze-1", "silver-1"]),
        pytest.raises(pipeline.GoldPublicationError, match=match),
    ):
        pipeline.verified_silver(spark, CONFIG)


def test_failed_upstream_prevents_gold(audited_silver):
    spark, tables = audited_silver
    name = CONFIG.table("monitoring", "pipeline_runs")
    tables[name] = tables[name].unionByName(tables[name].sparkSession.createDataFrame(
        [("silver-2", "silver", "FAILED", 5, 0)], tables[name].schema
    ))
    with pytest.raises(RuntimeError, match="latest stage"):
        pipeline.verified_silver(spark, CONFIG)


@pytest.mark.parametrize("fault", ["profit", "count", "duplicate", "empty", "null_profit", "zero_line"])
def test_verify_aggregate_rejects_invalid_totals(fact, aggregate, fault):
    if fault == "profit":
        bad = aggregate.withColumn("total_profit", F.lit(0).cast("decimal(38,2)"))
    elif fault == "count":
        bad = aggregate.withColumn("order_line_count", F.col("order_line_count") + 1)
    elif fault == "duplicate":
        bad = aggregate.unionByName(aggregate.limit(1))
    elif fault == "empty":
        bad = aggregate.limit(0)
    elif fault == "null_profit":
        bad = aggregate.withColumn("total_profit", F.lit(None).cast("decimal(38,2)"))
    else:
        bad = aggregate.withColumn("order_line_count", F.when(
            F.col("customer_id") == "C2", F.lit(0)
        ).otherwise(F.lit(3)).cast("long"))
    with pytest.raises(pipeline.GoldPublicationError, match="reconciliation"):
        pipeline.verify_aggregate(fact, bad, 3)


@pytest.fixture
def prepared():
    return pipeline.PreparedGold("silver-1", "bronze-1", GOLD_NAME, Mock(),
                                 3, 2, Decimal("2.24"))


def test_success_audits_both_upstream_runs_and_measures(prepared):
    with (
        patch(f"{MODULE}.prepare_gold", return_value=prepared),
        patch(f"{MODULE}.check_target") as check,
        patch(f"{MODULE}._publish") as publish,
        patch(f"{MODULE}._audit_run") as audit,
        patch(f"{MODULE}._append") as detail,
    ):
        publish.side_effect = lambda *_: check.assert_called_once()
        result = pipeline.run_gold(Mock(), CONFIG)
    assert result.total_profit == Decimal("2.24")
    assert result.target_rows == 2 and result.source_rows == 3
    assert detail.call_args.args[3][1:7] == (
        "silver-1", "bronze-1", GOLD_NAME, 3, 2, Decimal("2.24")
    )
    assert audit.call_args_list[0].args[3:] == ("STARTED", "validate", 0)
    assert audit.call_args_list[-1].args[3:] == ("SUCCEEDED", "complete", 2)


@pytest.mark.parametrize("failure,phase,rows", [
    ("prepare_gold", "validate", 0),
    ("check_target", "validate", 0),
    ("_publish", "publish", 0),
    ("_append", "audit", 2),
])
def test_failed_gate_never_marks_success(prepared, failure, phase, rows):
    with (
        patch(f"{MODULE}.prepare_gold", return_value=prepared) as prepare,
        patch(f"{MODULE}.check_target") as check,
        patch(f"{MODULE}._publish") as publish,
        patch(f"{MODULE}._audit_run") as audit,
        patch(f"{MODULE}._append") as append,
    ):
        {"prepare_gold": prepare, "check_target": check,
         "_publish": publish, "_append": append}[failure].side_effect = RuntimeError("blocked")
        with pytest.raises(RuntimeError, match="blocked"):
            pipeline.run_gold(Mock(), CONFIG)
    assert audit.call_args.args[3:] == ("FAILED", phase, rows, "RuntimeError")
    assert all(call.args[3] != "SUCCEEDED" for call in audit.call_args_list)
    if phase == "validate":
        publish.assert_not_called()


def test_initial_audit_failure_prevents_writes():
    with (
        patch(f"{MODULE}._audit_run", side_effect=RuntimeError("offline")),
        patch(f"{MODULE}.prepare_gold") as prepare,
        pytest.raises(RuntimeError, match="offline"),
    ):
        pipeline.run_gold(Mock(), CONFIG)
    prepare.assert_not_called()


def test_failure_audit_never_masks_original():
    with (
        patch(f"{MODULE}._audit_run", side_effect=[None, RuntimeError("offline")]),
        patch(f"{MODULE}.prepare_gold", side_effect=ValueError("original")),
        pytest.raises(ValueError, match="original"),
    ):
        pipeline.run_gold(Mock(), CONFIG)


def test_publish_writes_delta_then_reconciles(prepared):
    spark = Mock()
    with patch(f"{MODULE}.reconcile_table") as reconcile:
        pipeline._publish(spark, prepared)
    prepared.frame.write.format.assert_called_once_with("delta")
    prepared.frame.write.format.return_value.mode.assert_called_once_with("overwrite")
    prepared.frame.write.format.return_value.mode.return_value.saveAsTable.assert_called_once_with(
        GOLD_NAME
    )
    reconcile.assert_called_once_with(
        spark.table.return_value, prepared.frame, prepared.target_rows, GOLD_NAME
    )


@pytest.mark.parametrize("fault", ["none", "stale", "duplicate", "wrong_total", "terminal"])
def test_verified_gold_reads_only_current_audited_target(spark, prepared, fault):
    rows = [("gold-1", "silver-1", "bronze-1", GOLD_NAME, 3, 2, Decimal("2.24"), NOW)]
    if fault == "stale":
        rows[0] = ("gold-1", "old", *rows[0][2:])
    elif fault == "duplicate":
        rows *= 2
    elif fault == "wrong_total":
        rows[0] = (*rows[0][:6], Decimal("2.25"), NOW)
    events = spark.createDataFrame(rows, pipeline.GOLD_PUBLICATION_SCHEMA)
    mock = Mock()
    mock.table.return_value = events
    with (
        patch(f"{MODULE}.latest_successful_run", return_value="gold-1"),
        patch(f"{MODULE}.prepare_gold", return_value=prepared),
        patch(f"{MODULE}._terminal_rows", return_value=99 if fault == "terminal" else 2),
        patch(f"{MODULE}.check_target"),
        patch(f"{MODULE}.reconcile_table") as reconcile,
    ):
        if fault == "none":
            run, result, actual = pipeline.verified_gold(mock, CONFIG)
            assert (run, result, actual) == ("gold-1", prepared, events)
            reconcile.assert_called_once()
        else:
            with pytest.raises(pipeline.GoldPublicationError, match="audit"):
                pipeline.verified_gold(mock, CONFIG)
            reconcile.assert_not_called()


def test_audit_run_emits_standard_stage_schema_and_sanitized_error():
    from commerce_lakehouse.bronze_pipeline import RUN_SCHEMA

    spark = Mock()
    with patch(f"{MODULE}._append") as append:
        pipeline._audit_run(spark, CONFIG, "gold-1", "FAILED", "publish", 0, "RuntimeError")
    args = append.call_args.args
    assert args[:3] == (spark, CONFIG.table("monitoring", "pipeline_runs"), RUN_SCHEMA)
    row = args[3]
    assert row[:3] == ("gold-1", "gold", "FAILED")
    assert row[3].tzinfo is UTC
    assert row[4:] == ("publish", None, 0, "RuntimeError")


def test_append_uses_explicit_schema_and_delta_append():
    spark = Mock()
    schema = pipeline.GOLD_PUBLICATION_SCHEMA
    row = ("gold-1", "silver-1", "bronze-1", GOLD_NAME, 3, 2, Decimal("2.24"), NOW)
    table = CONFIG.table("monitoring", "gold_publications")
    pipeline._append(spark, table, schema, row)
    spark.createDataFrame.assert_called_once_with([row], schema)
    writer = spark.createDataFrame.return_value.write
    writer.format.assert_called_once_with("delta")
    writer.format.return_value.mode.assert_called_once_with("append")
    writer.format.return_value.mode.return_value.saveAsTable.assert_called_once_with(table)
