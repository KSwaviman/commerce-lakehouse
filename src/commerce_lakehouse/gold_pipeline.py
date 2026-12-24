"""Audited Gold snapshot publication; run serially with upstream writers."""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from commerce_lakehouse.aggregation import GOLD_GRAIN, build_profit_aggregate
from commerce_lakehouse.bronze_pipeline import RUN_SCHEMA
from commerce_lakehouse.config import PipelineConfig
from commerce_lakehouse.silver_pipeline import (
    SILVER_TABLES,
    check_target,
    latest_successful_run,
    reconcile_table,
)

logger = logging.getLogger(__name__)
GOLD_TABLE = "agg_profit"
GOLD_PUBLICATION_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("silver_run_id", StringType(), False),
    StructField("bronze_run_id", StringType(), False),
    StructField("target_table", StringType(), False),
    StructField("source_rows", LongType(), False),
    StructField("target_rows", LongType(), False),
    StructField("total_profit", DecimalType(38, 2), False),
    StructField("recorded_at", TimestampType(), False),
])


class GoldPublicationError(RuntimeError):
    """An upstream audit or Gold publication gate failed."""


@dataclass(frozen=True, slots=True)
class PreparedGold:
    silver_run_id: str
    bronze_run_id: str
    target_table: str
    frame: DataFrame
    source_rows: int
    target_rows: int
    total_profit: Decimal


@dataclass(frozen=True, slots=True)
class GoldRunResult:
    run_id: str
    silver_run_id: str
    bronze_run_id: str
    target_table: str
    source_rows: int
    target_rows: int
    total_profit: Decimal


def _append(spark, table, schema, row):
    spark.createDataFrame([row], schema).write.format("delta").mode("append").saveAsTable(table)


def _audit_run(spark, config, run_id, status, phase, rows, error_type=None):
    _append(
        spark, config.table("monitoring", "pipeline_runs"), RUN_SCHEMA,
        (run_id, "gold", status, datetime.now(UTC), phase, None, rows, error_type),
    )


def _terminal_rows(spark: SparkSession, config: PipelineConfig, stage: str, run_id: str):
    row = (
        spark.table(config.table("monitoring", "pipeline_runs"))
        .where((F.col("stage") == stage) & (F.col("run_id") == run_id)
               & (F.col("status") == "SUCCEEDED"))
        .select("rows_written").first()
    )
    return row.rows_written if row is not None else None


def verified_silver(spark: SparkSession, config: PipelineConfig):
    """Require a complete latest Silver audit tied to the current Bronze run.

    Silver business rows have no embedded run ID. Audit/count verification
    assumes exclusive writers; it cannot detect same-count external mutation.
    """
    bronze_run = latest_successful_run(spark, config, "bronze")
    silver_run = latest_successful_run(spark, config, "silver")
    events = (
        spark.table(config.table("monitoring", "silver_publications"))
        .where(F.col("run_id") == silver_run)
        .select("bronze_run_id", "target_table", "target_rows")
        .limit(len(SILVER_TABLES) + 1).collect()
    )
    names = {config.table("silver", name) for name in SILVER_TABLES}
    counts = {row.target_table: row.target_rows for row in events}
    if len(events) != len(names) or set(counts) != names:
        raise GoldPublicationError("Silver: incomplete or duplicate publication audit")
    if any(row.bronze_run_id != bronze_run or row.target_rows is None
           or row.target_rows <= 0 for row in events):
        raise GoldPublicationError("Silver: stale Bronze lineage or invalid audited count")
    if _terminal_rows(spark, config, "silver", silver_run) != sum(counts.values()):
        raise GoldPublicationError("Silver: terminal audit count mismatch")

    fact_name = config.table("silver", "fact_orders_enriched")
    fact = None
    for name in sorted(names):
        frame = spark.table(name)
        if frame.count() != counts[name]:
            raise GoldPublicationError(f"{name}: audited row count mismatch")
        if name == fact_name:
            fact = frame
    return silver_run, bronze_run, fact, counts[fact_name]


def verify_aggregate(fact: DataFrame, aggregate: DataFrame, source_rows: int):
    """Control totals independently computed from input and output."""
    source = fact.agg(
        F.count("*"), F.try_sum(F.col("profit").cast("decimal(38,2)"))
    ).first()
    target = aggregate.agg(
        F.count("*"), F.countDistinct(*GOLD_GRAIN),
        F.try_sum("order_line_count"), F.try_sum("total_profit"),
        F.count("total_profit"),
        F.count(F.when(F.col("order_line_count") > 0, 1)),
    ).first()
    if (source[0] != source_rows or source[1] is None or not target[0]
            or target[0] != target[1] or target[2] != source_rows
            or target[3] != source[1] or target[4] != target[0]
            or target[5] != target[0]):
        raise GoldPublicationError("Gold: grain, order-line count or profit reconciliation failed")
    return target[0], source[1]


def prepare_gold(spark: SparkSession, config: PipelineConfig) -> PreparedGold:
    silver_run, bronze_run, fact, source_rows = verified_silver(spark, config)
    aggregate = build_profit_aggregate(fact)
    target_rows, profit = verify_aggregate(fact, aggregate, source_rows)
    return PreparedGold(
        silver_run, bronze_run, config.table("gold", GOLD_TABLE),
        aggregate, source_rows, target_rows, profit,
    )


def _publish(spark, prepared):
    prepared.frame.write.format("delta").mode("overwrite").saveAsTable(prepared.target_table)
    reconcile_table(
        spark.table(prepared.target_table), prepared.frame,
        prepared.target_rows, prepared.target_table,
    )


def run_gold(spark: SparkSession, config: PipelineConfig) -> GoldRunResult:
    """Audit a full snapshot attempt and fail closed on any failed gate."""
    run_id = str(uuid4())
    phase = "validate"
    rows = 0
    _audit_run(spark, config, run_id, "STARTED", phase, rows)
    try:
        prepared = prepare_gold(spark, config)
        check_target(spark, prepared.target_table, prepared.frame)
        phase = "publish"
        _publish(spark, prepared)
        rows = prepared.target_rows
        phase = "audit"
        _append(
            spark, config.table("monitoring", "gold_publications"), GOLD_PUBLICATION_SCHEMA,
            (run_id, prepared.silver_run_id, prepared.bronze_run_id, prepared.target_table,
             prepared.source_rows, prepared.target_rows, prepared.total_profit, datetime.now(UTC)),
        )
        phase = "complete"
        _audit_run(spark, config, run_id, "SUCCEEDED", phase, rows)
    except Exception as error:
        try:
            _audit_run(spark, config, run_id, "FAILED", phase, rows, type(error).__name__)
        except Exception as audit_error:
            logger.error("Gold failure audit unavailable: %s", type(audit_error).__name__)
        raise
    return GoldRunResult(
        run_id, prepared.silver_run_id, prepared.bronze_run_id, prepared.target_table,
        prepared.source_rows, prepared.target_rows, prepared.total_profit,
    )


def verified_gold(spark: SparkSession, config: PipelineConfig):
    """Read the latest successful Gold and verify current lineage and exact content."""
    gold_run = latest_successful_run(spark, config, "gold")
    prepared = prepare_gold(spark, config)
    events = (
        spark.table(config.table("monitoring", "gold_publications"))
        .where(F.col("run_id") == gold_run)
        .select("silver_run_id", "bronze_run_id", "target_table",
                "source_rows", "target_rows", "total_profit").limit(2).collect()
    )
    expected = (prepared.silver_run_id, prepared.bronze_run_id, prepared.target_table,
                prepared.source_rows, prepared.target_rows, prepared.total_profit)
    if len(events) != 1 or tuple(events[0]) != expected:
        raise GoldPublicationError("Gold: incomplete, stale or inconsistent detail audit")
    if _terminal_rows(spark, config, "gold", gold_run) != prepared.target_rows:
        raise GoldPublicationError("Gold: terminal audit count mismatch")
    check_target(spark, prepared.target_table, prepared.frame)
    actual = spark.table(prepared.target_table)
    reconcile_table(actual, prepared.frame, prepared.target_rows, prepared.target_table)
    return gold_run, prepared, actual
