"""Source readers and canonical Bronze normalization using PySpark."""

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from commerce_lakehouse.exceptions import EmptySourceError, SourceParseError
from commerce_lakehouse.schemas import SourceContract, SourceFormat
from commerce_lakehouse.source_validation import (
    file_sha256,
    validate_columns,
    validate_csv,
    validate_json,
)


@dataclass(frozen=True, slots=True)
class IngestionMetadata:
    """Immutable lineage context injected into every Bronze row."""

    source_file: str
    source_sha256: str
    run_id: str
    ingested_at: datetime

    def __post_init__(self) -> None:
        if not self.source_file.strip() or not self.run_id.strip():
            raise ValueError("Source filename and run ID must not be blank")
        if len(self.source_sha256) != 64 or any(
            char not in "0123456789abcdef" for char in self.source_sha256
        ):
            raise ValueError("Source SHA-256 must be 64 lowercase hexadecimal characters")
        if self.ingested_at.utcoffset() is None:
            raise ValueError("Ingestion timestamp must be timezone-aware")


def _string_schema(columns: tuple[str, ...]) -> StructType:
    return StructType([StructField(name, StringType(), True) for name in columns])


def _spark_path(path: Path) -> str:
    """Use UC Volume paths in Databricks and file URIs on local Windows/Linux."""
    if path.is_absolute() and path.as_posix().startswith("/Volumes/"):
        return path.as_posix()
    return path.resolve().as_uri()


def _normalize_columns(
    frame: DataFrame, contract: SourceContract, metadata: IngestionMetadata
) -> DataFrame:
    """Map columns by exact source name and add typed lineage fields."""
    validate_columns(tuple(frame.columns), contract)
    source_fields = [
        F.col("`" + source.replace("`", "``") + "`").cast("string").alias(target)
        for source, target in contract.fields
    ]
    return frame.select(
        *source_fields,
        F.lit(metadata.source_file).alias("_source_file"),
        F.lit(metadata.source_sha256).alias("_source_sha256"),
        F.lit(metadata.run_id).alias("_run_id"),
        F.lit(metadata.ingested_at.astimezone(UTC)).cast("timestamp").alias("_ingested_at"),
    )


def normalize_source_frame(
    frame: DataFrame,
    contract: SourceContract,
    metadata: IngestionMetadata,
) -> DataFrame:
    """Validate and normalize an existing DataFrame without business cleanup."""
    normalized = _normalize_columns(frame, contract, metadata)
    if normalized.isEmpty():
        raise EmptySourceError(f"{contract.filename}: source contains no data rows")
    return normalized


def _read_csv(spark: SparkSession, contract: SourceContract, path: Path) -> tuple[DataFrame, int]:
    layout = validate_csv(path, contract)
    frame = (
        spark.read.schema(_string_schema(layout.columns))
        .options(
            header=True,
            enforceSchema=False,
            mode="FAILFAST",
            encoding="UTF-8",
            multiLine=True,
            quote='"',
            escape='"',
            ignoreLeadingWhiteSpace=False,
            ignoreTrailingWhiteSpace=False,
            unescapedQuoteHandling="RAISE_ERROR",
        )
        .csv(_spark_path(path))
    )
    return frame, layout.row_count


def _read_json(spark: SparkSession, contract: SourceContract, path: Path) -> tuple[DataFrame, int]:
    layout = validate_json(path, contract)
    frame = (
        spark.read.schema(_string_schema(layout.columns))
        .options(
            multiLine=True,
            mode="FAILFAST",
            allowSingleQuotes=False,
            allowNonNumericNumbers=False,
            allowUnquotedFieldNames=False,
        )
        .json(_spark_path(path))
    )
    return frame, layout.row_count


def _read_excel(spark: SparkSession, contract: SourceContract, path: Path) -> DataFrame:
    """Use the native Databricks Excel reader, without a pandas conversion."""
    if not contract.worksheet:
        raise SourceParseError(f"{contract.filename}: no worksheet configured")
    return (
        spark.read.format("excel")
        .options(
            headerRows=1,
            dataAddress=contract.worksheet,
            ignoreMissingSheet=False,
        )
        .load(_spark_path(path))
    )


def read_bronze(
    spark: SparkSession,
    contract: SourceContract,
    source_path: Path,
    *,
    run_id: str,
    ingested_at: datetime,
) -> DataFrame:
    """Read one immutable source snapshot into a validated Bronze DataFrame.

    The caller owns the Spark session and persists the returned frame.
    CSV/JSON structural counts are reconciled before the frame is returned.
    Excel requires a Databricks runtime with the native Excel data source.
    Do not modify landing files during or after validation until the write ends.
    """
    path = Path(source_path)
    checksum = file_sha256(path)
    metadata = IngestionMetadata(path.name, checksum, run_id, ingested_at)
    expected_count: int | None = None

    try:
        if contract.format == SourceFormat.CSV:
            frame, expected_count = _read_csv(spark, contract, path)
        elif contract.format == SourceFormat.JSON:
            frame, expected_count = _read_json(spark, contract, path)
        elif contract.format == SourceFormat.EXCEL:
            frame = _read_excel(spark, contract, path)
        else:
            raise SourceParseError(f"{contract.filename}: unsupported source format")

        normalized = _normalize_columns(frame, contract, metadata)
        # Reference every business field so CSV column pruning cannot turn
        # validation into a metadata-only or zero-column scan.
        counts = normalized.agg(
            F.count(F.lit(1)).alias("rows"),
            *[
                F.count(F.col(name)).alias(f"non_null_{index}")
                for index, name in enumerate(contract.bronze_columns)
            ],
        ).first()
        actual_count = counts["rows"]
    except PySparkException as exc:
        # Spark parser messages may include raw source values; keep the
        # domain error safe for operational logs and the public repository.
        raise SourceParseError(
            f"{contract.filename}: Spark read failed ({type(exc).__name__})"
        ) from None

    if actual_count == 0:
        raise EmptySourceError(f"{contract.filename}: source contains no data rows")
    if expected_count is not None and actual_count != expected_count:
        raise SourceParseError(
            f"{contract.filename}: Spark read {actual_count} records; "
            f"structural validation counted {expected_count}"
        )
    return normalized
