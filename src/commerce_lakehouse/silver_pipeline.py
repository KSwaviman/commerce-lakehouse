"""Validated, audited full-snapshot Silver publication.

Requires serial execution against dedicated managed Delta targets. Each table
overwrite is atomic; the complete stage is not a multi-table transaction.
Downstream consumers must check the successful latest stage audit.
"""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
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

from commerce_lakehouse.bronze_pipeline import RUN_SCHEMA, validate_bronze_schema
from commerce_lakehouse.config import PipelineConfig
from commerce_lakehouse.dimensions import (
    build_customer_dimension,
    build_product_dimension,
)
from commerce_lakehouse.orders import enrich_order_lines, normalize_order_lines
from commerce_lakehouse.schemas import CUSTOMERS, ORDERS, PRODUCTS, SOURCE_CONTRACTS
from commerce_lakehouse.text_normalization import invalid_text_count

logger = logging.getLogger(__name__)

SILVER_TABLES = ("dim_customers", "dim_products", "fact_orders_enriched")
PUBLICATION_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("bronze_run_id", StringType(), False),
    StructField("target_table", StringType(), False),
    StructField("target_rows", LongType(), False),
    StructField("recorded_at", TimestampType(), False),
])


class SilverPublicationError(RuntimeError):
    """A Silver lineage, reconciliation or publication gate has failed."""


@dataclass(frozen=True, slots=True)
class SilverTableResult:
    target_table: str
    rows: int


@dataclass(frozen=True, slots=True)
class SilverRunResult:
    run_id: str
    bronze_run_id: str
    tables: tuple[SilverTableResult, ...]
    total_profit: Decimal


@dataclass(frozen=True, slots=True)
class PreparedSilver:
    bronze_run_id: str
    tables: tuple[tuple[str, DataFrame, int], ...]
    total_profit: Decimal


def _append(spark, table, schema, row):
    spark.createDataFrame([row], schema).write.format("delta").mode("append").saveAsTable(table)


def _audit_run(spark, config, run_id, status, phase, rows, error_type=None):
    _append(
        spark, config.table("monitoring", "pipeline_runs"), RUN_SCHEMA,
        (run_id, "silver", status, datetime.now(UTC), phase, None, rows, error_type),
    )


def latest_successful_run(spark: SparkSession, config: PipelineConfig, stage: str) -> str:
    """Reject incomplete/failed latest runs rather than silently using an old success."""
    latest = (
        spark.table(config.table("monitoring", "pipeline_runs"))
        .filter(F.col("stage") == stage)
        .orderBy(F.col("event_at").desc())
        .select("run_id", "status")
        .first()
    )
    if latest is None or latest.status != "SUCCEEDED" or not latest.run_id:
        raise SilverPublicationError(f"{stage}: latest stage run is not successful")
    events = (
        spark.table(config.table("monitoring", "pipeline_runs"))
        .filter((F.col("stage") == stage) & (F.col("run_id") == latest.run_id))
        .groupBy("status").count().collect()
    )
    if {row.status: row["count"] for row in events} != {"STARTED": 1, "SUCCEEDED": 1}:
        raise SilverPublicationError(f"{stage}: inconsistent run audit")
    return latest.run_id


def verified_bronze(spark: SparkSession, config: PipelineConfig):
    """Load the audited Bronze snapshot, verifying all three file-level lineages."""
    run_id = latest_successful_run(spark, config, "bronze")
    file_events = (
        spark.table(config.table("monitoring", "ingestion_files"))
        .filter(F.col("run_id") == run_id)
        .select("source_file", "source_sha256", "target_table", "source_rows", "target_rows")
        .limit(4).collect()
    )
    if len(file_events) != 3:
        raise SilverPublicationError("Bronze: expected exactly three file audit records")
    by_file = {row.source_file: row for row in file_events}
    if set(by_file) != {contract.filename for contract in SOURCE_CONTRACTS}:
        raise SilverPublicationError("Bronze: missing or duplicate file audit records")

    frames = {}
    counts = {}
    for contract in SOURCE_CONTRACTS:
        name = config.table("bronze", contract.bronze_table)
        audit = by_file[contract.filename]
        if (audit.target_table != name or audit.source_rows != audit.target_rows
                or audit.target_rows <= 0 or not audit.source_sha256):
            raise SilverPublicationError(f"{contract.bronze_table}: invalid file audit")
        frame = spark.table(name)
        validate_bronze_schema(frame, contract)
        lineage = frame.groupBy(
            "_run_id", "_source_file", "_source_sha256", "_ingested_at"
        ).count().limit(2).collect()
        if len(lineage) != 1:
            raise SilverPublicationError(f"{contract.bronze_table}: mixed or missing lineage")
        row = lineage[0]
        if (row["_run_id"] != run_id or row["_source_file"] != contract.filename
                or row["_source_sha256"] != audit.source_sha256
                or row["_ingested_at"] is None or row["count"] != audit.target_rows):
            raise SilverPublicationError(f"{contract.bronze_table}: lineage/count mismatch")
        frames[contract.bronze_table] = frame
        counts[contract.bronze_table] = row["count"]
    return run_id, frames, counts


def prepare_silver(spark: SparkSession, config: PipelineConfig) -> PreparedSilver:
    """Validate all outputs and financial/cardinality controls before any write."""
    bronze_run_id, raw, source_counts = verified_bronze(spark, config)
    customers = build_customer_dimension(raw[CUSTOMERS.bronze_table])
    products = build_product_dimension(raw[PRODUCTS.bronze_table])
    typed_orders = normalize_order_lines(raw[ORDERS.bronze_table])
    fact = enrich_order_lines(typed_orders, customers, products)
    c = customers.agg(
        F.count("*"), F.countDistinct("customer_id"), invalid_text_count(customers)
    ).first()
    p = products.agg(
        F.count("*"), F.countDistinct("product_id"), F.sum("source_record_count"),
        invalid_text_count(products)
    ).first()
    o = typed_orders.agg(F.count("*"), F.sum("profit")).first()
    f = fact.agg(
        F.count("*"), F.countDistinct("row_id"), F.sum("profit"), invalid_text_count(fact)
    ).first()
    if c[2] or p[3] or f[3]:
        raise SilverPublicationError("Silver: non-normalized text remains before publication")
    if c[0] != c[1] or c[0] != source_counts[CUSTOMERS.bronze_table]:
        raise SilverPublicationError("customer grain/count reconciliation failed")
    if p[0] != p[1] or p[2] != source_counts[PRODUCTS.bronze_table]:
        raise SilverPublicationError("product grain/source multiplicity reconciliation failed")
    if (o[0] != source_counts[ORDERS.bronze_table] or o[1] is None
            or f[0] != o[0] or f[1] != o[0] or f[2] != o[1]):
        raise SilverPublicationError("fact order grain/profit reconciliation failed")
    tables = tuple(
        (config.table("silver", name), frame, count)
        for name, frame, count in zip(
            SILVER_TABLES, (customers, products, fact), (c[0], p[0], f[0]), strict=True
        )
    )
    return PreparedSilver(bronze_run_id, tables, o[1])


def _schema(frame: DataFrame):
    return [(field.name, field.dataType.simpleString()) for field in frame.schema]


def check_target(spark: SparkSession, name: str, expected: DataFrame) -> None:
    """Do not overwrite a temporary, external, view or incompatible target."""
    if spark.catalog.tableExists(name):
        table = spark.catalog.getTable(name)
        if table.isTemporary or table.tableType.upper() != "MANAGED":
            raise SilverPublicationError(f"{name}: expected managed table")
        if _schema(spark.table(name)) != _schema(expected):
            raise SilverPublicationError(f"{name}: incompatible target schema")


def reconcile_table(actual: DataFrame, expected: DataFrame, count: int, name: str) -> None:
    """Exact, order-independent multiset comparison, including nulls/duplicates."""
    if _schema(actual) != _schema(expected):
        raise SilverPublicationError(f"{name}: published schema mismatch")
    if actual.count() != count:
        raise SilverPublicationError(f"{name}: published row count mismatch")
    if (actual.exceptAll(expected).limit(1).count()
            or expected.exceptAll(actual).limit(1).count()):
        raise SilverPublicationError(f"{name}: published business values mismatch")


def _publish(spark, name, expected, count):
    expected.write.format("delta").mode("overwrite").saveAsTable(name)
    actual = spark.table(name)
    reconcile_table(actual, expected, count, name)
    if actual.agg(invalid_text_count(actual)).first()[0]:
        raise SilverPublicationError(f"{name}: non-normalized text remains after publication")


def run_silver(spark: SparkSession, config: PipelineConfig) -> SilverRunResult:
    """Audit the attempt, prevalidate, publish, reconcile and audit success."""
    run_id = str(uuid4())
    rows = 0
    phase = "validate"
    completed = []
    _audit_run(spark, config, run_id, "STARTED", phase, rows)
    try:
        prepared = prepare_silver(spark, config)
        for name, frame, _ in prepared.tables:
            check_target(spark, name, frame)
        phase = "publish"
        for name, frame, count in prepared.tables:
            _publish(spark, name, frame, count)
            rows += count
            _append(
                spark, config.table("monitoring", "silver_publications"), PUBLICATION_SCHEMA,
                (run_id, prepared.bronze_run_id, name, count, datetime.now(UTC)),
            )
            completed.append(SilverTableResult(name, count))
        phase = "complete"
        _audit_run(spark, config, run_id, "SUCCEEDED", phase, rows)
    except Exception as error:
        try:
            _audit_run(spark, config, run_id, "FAILED", phase, rows, type(error).__name__)
        except Exception as audit_error:
            logger.error("Silver failure audit unavailable: %s", type(audit_error).__name__)
        raise
    return SilverRunResult(run_id, prepared.bronze_run_id, tuple(completed), prepared.total_profit)
