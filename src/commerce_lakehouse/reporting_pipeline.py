"""Read-only SQL reporting from verified Gold; no table or audit writes."""

from dataclasses import dataclass
from decimal import Decimal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commerce_lakehouse.config import PipelineConfig
from commerce_lakehouse.gold_pipeline import verified_gold
from commerce_lakehouse.sql_reporting import (
    ReportingQualityError,
    build_sql_reports,
    validate_sql_reports,
)


@dataclass(frozen=True, slots=True)
class ReportingResult:
    gold_run_id: str
    silver_run_id: str
    bronze_run_id: str
    source_table: str
    source_rows: int
    gold_rows: int
    total_profit: Decimal
    reports: dict[str, DataFrame]


@dataclass(frozen=True, slots=True)
class ReportControl:
    rows: int
    total_profit: Decimal
    fingerprint: str


def run_reporting(spark: SparkSession, config: PipelineConfig) -> ReportingResult:
    """Fail closed on stale lineage or incorrect reports before exposing results.

    Run serially with upstream writers. This is read-only, and the returned
    lineage identifies the published Gold snapshot, not a new audited write.
    """
    gold_run, prepared, actual = verified_gold(spark, config)
    reports = build_sql_reports(spark, prepared.target_table)
    validate_sql_reports(actual, reports)
    return ReportingResult(
        gold_run, prepared.silver_run_id, prepared.bronze_run_id,
        prepared.target_table, prepared.source_rows, prepared.target_rows,
        prepared.total_profit, reports,
    )


def snapshot_report_control(
    report: DataFrame, expected_rows: int, expected_profit: Decimal,
) -> ReportControl:
    """Bounded assessment acceptance fingerprint, not an unbounded data service."""
    if not 1 <= expected_rows <= 100_000:
        raise ValueError("Expected rows must be bounded between 1 and 100000")
    # Bound the collected hashes even if a malformed report has excess rows.
    # An extra row makes the count validation fail rather than hiding overflow.
    bounded = report.limit(expected_rows + 1)
    row_hash = F.sha2(
        F.to_json(F.struct(*report.columns), options={"ignoreNullFields": "false"}), 256,
    )
    metrics = bounded.select("total_profit", row_hash.alias("row_hash")).agg(
        F.count("*").alias("rows"),
        F.count("total_profit").alias("known_profit"),
        F.try_sum("total_profit").alias("total"),
        F.sha2(F.concat_ws("", F.sort_array(F.collect_list("row_hash"))), 256).alias("digest"),
    ).first()
    if (metrics.rows != expected_rows or metrics.known_profit != metrics.rows
            or metrics.total != expected_profit or metrics.digest is None):
        raise ReportingQualityError("report snapshot control: row count or exact profit mismatch")
    return ReportControl(metrics.rows, metrics.total, metrics.digest)
