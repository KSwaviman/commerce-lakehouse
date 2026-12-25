"""Orchestrate validated full-snapshot Bronze publication on Databricks."""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from commerce_lakehouse.config import PipelineConfig
from commerce_lakehouse.exceptions import IngestionError, SourceSchemaError
from commerce_lakehouse.ingestion import IngestionMetadata, read_bronze
from commerce_lakehouse.schemas import (
    METADATA_COLUMNS,
    SOURCE_CONTRACTS,
    SourceContract,
)
from commerce_lakehouse.source_validation import file_sha256, verify_snapshot_manifest

logger = logging.getLogger(__name__)

RUN_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("stage", StringType(), False),
    StructField("status", StringType(), False),
    StructField("event_at", TimestampType(), False),
    StructField("phase", StringType(), False),
    StructField("source_file", StringType(), True),
    StructField("rows_written", LongType(), False),
    StructField("error_type", StringType(), True),
])

FILE_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("source_file", StringType(), False),
    StructField("source_sha256", StringType(), False),
    StructField("target_table", StringType(), False),
    StructField("source_rows", LongType(), False),
    StructField("target_rows", LongType(), False),
    StructField("recorded_at", TimestampType(), False),
])


@dataclass(frozen=True, slots=True)
class BronzeFileResult:
    source_file: str
    source_sha256: str
    target_table: str
    source_rows: int
    target_rows: int


@dataclass(frozen=True, slots=True)
class BronzeRunResult:
    run_id: str
    files: tuple[BronzeFileResult, ...]


@dataclass(frozen=True, slots=True)
class PreparedSource:
    contract: SourceContract
    frame: DataFrame
    metadata: IngestionMetadata
    target_table: str
    row_count: int


def validate_bronze_schema(frame: DataFrame, contract: SourceContract) -> None:
    """Check ordered field names and exact data types (not storage nullability)."""
    expected = [
        *((name, "string") for name in contract.bronze_columns),
        *((name, "string") for name in METADATA_COLUMNS[:-1]),
        ("_ingested_at", "timestamp"),
    ]
    actual = [(field.name, field.dataType.simpleString()) for field in frame.schema]
    if actual != expected:
        raise SourceSchemaError(f"{contract.bronze_table}: incompatible Bronze schema")


def inspect_bronze(
    frame: DataFrame,
    contract: SourceContract,
    metadata: IngestionMetadata,
    *,
    expected_rows: int | None = None,
) -> int:
    """Verify schema, nonempty cardinality and complete run/file lineage."""
    validate_bronze_schema(frame, contract)
    valid = (
        (F.col("_source_file") == F.lit(metadata.source_file))
        & (F.col("_source_sha256") == F.lit(metadata.source_sha256))
        & (F.col("_run_id") == F.lit(metadata.run_id))
        & (F.col("_ingested_at") == F.lit(metadata.ingested_at).cast("timestamp"))
    )
    summary = frame.agg(
        F.count("*").alias("row_count"),
        F.sum(F.when(valid, 0).otherwise(1)).alias("invalid_lineage"),
    ).first()
    count = summary["row_count"]
    if count == 0:
        raise IngestionError(f"{contract.bronze_table}: empty Bronze snapshot")
    if summary["invalid_lineage"] != 0:
        raise IngestionError(f"{contract.bronze_table}: invalid or mixed lineage")
    if expected_rows is not None and count != expected_rows:
        raise IngestionError(
            f"{contract.bronze_table}: expected {expected_rows} rows, found {count}"
        )
    return count


def _append(spark, table: str, schema: StructType, row: tuple) -> None:
    spark.createDataFrame([row], schema).write.format("delta").mode("append").saveAsTable(table)


def _audit_run(
    spark: SparkSession,
    config: PipelineConfig,
    run_id: str,
    status: str,
    phase: str,
    source: str | None,
    rows_written: int,
    error_type: str | None = None,
) -> None:
    _append(
        spark, config.table("monitoring", "pipeline_runs"), RUN_SCHEMA,
        (run_id, "bronze", status, datetime.now(UTC), phase, source, rows_written, error_type),
    )


def _audit_file(
    spark: SparkSession, config: PipelineConfig, run_id: str, result: BronzeFileResult
) -> None:
    _append(
        spark, config.table("monitoring", "ingestion_files"), FILE_SCHEMA,
        (
            run_id, result.source_file, result.source_sha256, result.target_table,
            result.source_rows, result.target_rows, datetime.now(UTC),
        ),
    )


def _check_target(spark: SparkSession, prepared: PreparedSource) -> None:
    """Reject incompatible or nonmanaged existing tables before any overwrite."""
    if spark.catalog.tableExists(prepared.target_table):
        table = spark.catalog.getTable(prepared.target_table)
        if table.isTemporary or table.tableType.upper() != "MANAGED":
            raise IngestionError(f"{prepared.target_table}: expected a managed table")
        validate_bronze_schema(spark.table(prepared.target_table), prepared.contract)


def _publish(spark: SparkSession, prepared: PreparedSource) -> BronzeFileResult:
    prepared.frame.write.format("delta").mode("overwrite").saveAsTable(prepared.target_table)
    actual_count = inspect_bronze(
        spark.table(prepared.target_table), prepared.contract, prepared.metadata,
        expected_rows=prepared.row_count,
    )
    return BronzeFileResult(
        prepared.metadata.source_file, prepared.metadata.source_sha256,
        prepared.target_table, prepared.row_count, actual_count,
    )


def run_bronze(
    spark: SparkSession, config: PipelineConfig, *, manifest_path: Path | None = None,
) -> BronzeRunResult:
    """Prevalidate every input, overwrite dedicated Delta targets, audit outcome.

    Publication is atomic per table, not across the whole stage. A failed stage
    must be rerun from immutable sources before downstream consumption.
    Execute serially; do not run concurrent snapshots against the same targets.
    The assessment notebook always supplies the approved snapshot manifest.
    """
    run_id = str(uuid4())
    started_at = datetime.now(UTC)
    rows_written = 0
    phase = "validate"
    current_source: str | None = None
    prepared_sources: list[PreparedSource] = []
    results: list[BronzeFileResult] = []

    # An unavailable audit sink must prevent the run from writing business data.
    _audit_run(spark, config, run_id, "STARTED", phase, None, 0)
    try:
        manifest = None
        if manifest_path is not None:
            if config.source_root is None:
                raise IngestionError("Source root was not initialized")
            manifest = verify_snapshot_manifest(manifest_path, config.source_root)
        for contract in SOURCE_CONTRACTS:
            current_source = contract.filename
            path = config.source_path(contract)
            metadata = IngestionMetadata(
                path.name, file_sha256(path), run_id, started_at,
            )
            frame = read_bronze(
                spark, contract, path, run_id=run_id, ingested_at=started_at,
            )
            expected = manifest[contract.filename] if manifest is not None else None
            if expected is not None and metadata.source_sha256 != expected["sha256"]:
                raise IngestionError(f"{contract.filename}: source changed after admission")
            count = inspect_bronze(
                frame, contract, metadata,
                expected_rows=expected["rows"] if expected is not None else None,
            )
            prepared = PreparedSource(
                contract, frame, metadata,
                config.table("bronze", contract.bronze_table), count,
            )
            _check_target(spark, prepared)
            prepared_sources.append(prepared)

        if manifest_path is not None:
            # Detect changes during preparation, before the first overwrite.
            # This remains a best-effort check, not snapshot isolation.
            verify_snapshot_manifest(manifest_path, config.source_root)
        phase = "publish"
        for prepared in prepared_sources:
            current_source = prepared.contract.filename
            result = _publish(spark, prepared)
            rows_written += result.target_rows
            _audit_file(spark, config, run_id, result)
            results.append(result)

        phase = "complete"
        current_source = None
        _audit_run(spark, config, run_id, "SUCCEEDED", phase, None, rows_written)
    except Exception as error:
        # Log only operational context and exception class; do not mask the
        # original error if monitoring itself is unavailable.
        try:
            _audit_run(
                spark, config, run_id, "FAILED", phase, current_source,
                rows_written, type(error).__name__,
            )
        except Exception as audit_error:
            logger.error("Bronze failure audit unavailable: %s", type(audit_error).__name__)
        raise

    return BronzeRunResult(run_id, tuple(results))
