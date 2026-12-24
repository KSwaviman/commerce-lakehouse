"""Bronze ingestion public interfaces.

TDD RED milestone: the interfaces below intentionally raise NotImplementedError.
The next implementation increment must satisfy the tests without weakening them.
"""

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from commerce_lakehouse.schemas import SourceContract


@dataclass(frozen=True, slots=True)
class IngestionMetadata:
    """Immutable lineage context injected into every Bronze row."""

    source_file: str
    source_sha256: str
    run_id: str
    ingested_at: datetime


def normalize_source_frame(
    frame: DataFrame,
    contract: SourceContract,
    metadata: IngestionMetadata,
) -> DataFrame:
    """Validate the source schema and preserve all values as Bronze strings.

    Map fields by name, never position; add explicit lineage metadata;
    reject missing, unexpected or duplicate fields and empty inputs.
    """
    raise NotImplementedError("RED: implement source schema normalization")


def read_bronze(
    spark: SparkSession,
    contract: SourceContract,
    source_path: Path,
    *,
    run_id: str,
    ingested_at: datetime,
) -> DataFrame:
    """Read one contract-bound source, verify structure and return Bronze rows.

    Compute the original file SHA-256; parse via Spark's format-specific reader;
    map source fields and attach lineage metadata. Do not write target tables here.
    Native Excel reading is validated separately in Databricks.
    """
    raise NotImplementedError("RED: implement format-specific Bronze ingestion")
