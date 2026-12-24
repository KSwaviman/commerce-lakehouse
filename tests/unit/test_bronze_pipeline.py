"""Unit tests for Bronze validation and failure-safe publication orchestration."""

from datetime import UTC, datetime
from unittest.mock import Mock, patch

import pytest
from pyspark.sql import functions as F

from commerce_lakehouse import bronze_pipeline as pipeline
from commerce_lakehouse.config import PipelineConfig
from commerce_lakehouse.exceptions import IngestionError, SourceSchemaError
from commerce_lakehouse.ingestion import IngestionMetadata
from commerce_lakehouse.schemas import PRODUCTS, SOURCE_CONTRACTS

pytestmark = pytest.mark.unit
NOW = datetime(2026, 1, 1, tzinfo=UTC)
HASH = "a" * 64
METADATA = IngestionMetadata(PRODUCTS.filename, HASH, "run-1", NOW)
MODULE = "commerce_lakehouse.bronze_pipeline"


@pytest.fixture
def valid_frame(spark):
    source = spark.createDataFrame(
        [("P1", "Category", "Sub-category", "Product", "State", "10.00")],
        list(PRODUCTS.bronze_columns),
    )
    return source.select(
        "*",
        F.lit(PRODUCTS.filename).alias("_source_file"),
        F.lit(HASH).alias("_source_sha256"),
        F.lit("run-1").alias("_run_id"),
        F.lit(NOW).cast("timestamp").alias("_ingested_at"),
    )


def test_valid_bronze_snapshot(valid_frame):
    assert pipeline.inspect_bronze(valid_frame, PRODUCTS, METADATA) == 1


def test_bronze_rejects_empty_snapshot(valid_frame):
    with pytest.raises(IngestionError, match="empty Bronze"):
        pipeline.inspect_bronze(valid_frame.limit(0), PRODUCTS, METADATA)


def test_bronze_rejects_count_mismatch(valid_frame):
    with pytest.raises(IngestionError, match="expected 2 rows"):
        pipeline.inspect_bronze(valid_frame, PRODUCTS, METADATA, expected_rows=2)


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("_source_file", "wrong.csv"),
        ("_source_sha256", "b" * 64),
        ("_run_id", "other-run"),
        ("_ingested_at", datetime(2025, 1, 1, tzinfo=UTC)),
        ("_source_sha256", None),
    ],
    ids=["wrong-file", "wrong-hash", "wrong-run", "wrong-time", "null-hash"],
)
def test_bronze_rejects_invalid_lineage(valid_frame, column, value):
    changed = valid_frame.withColumn(column, F.lit(value).cast(valid_frame.schema[column].dataType))
    with pytest.raises(IngestionError, match="invalid or mixed lineage"):
        pipeline.inspect_bronze(changed, PRODUCTS, METADATA)


def test_bronze_rejects_mixed_runs(valid_frame):
    changed = valid_frame.withColumn("_run_id", F.lit("other-run"))
    with pytest.raises(IngestionError, match="invalid or mixed lineage"):
        pipeline.inspect_bronze(valid_frame.unionByName(changed), PRODUCTS, METADATA)


@pytest.mark.parametrize(
    "change",
    [
        lambda frame: frame.drop("product_name"),
        lambda frame: frame.withColumn("additional", F.lit("x")),
        lambda frame: frame.select(*reversed(frame.columns)),
        lambda frame: frame.withColumn("price_per_product", F.lit(10)),
    ],
    ids=["missing", "extra", "reordered", "wrong-type"],
)
def test_bronze_rejects_schema_drift(valid_frame, change):
    with pytest.raises(SourceSchemaError):
        pipeline.validate_bronze_schema(change(valid_frame), PRODUCTS)


@pytest.fixture
def orchestration(tmp_path):
    config = PipelineConfig(catalog="commerce", source_root=tmp_path)
    spark = Mock()
    with (
        patch(f"{MODULE}.file_sha256", return_value=HASH),
        patch(f"{MODULE}.read_bronze") as reader,
        patch(f"{MODULE}.inspect_bronze", return_value=2),
        patch(f"{MODULE}._check_target"),
        patch(f"{MODULE}._publish") as publisher,
        patch(f"{MODULE}._audit_run") as audit,
        patch(f"{MODULE}._audit_file") as file_audit,
    ):
        publisher.side_effect = lambda _spark, prepared: pipeline.BronzeFileResult(
            prepared.contract.filename, HASH, prepared.target_table, 2, 2,
        )
        yield spark, config, reader, publisher, audit, file_audit


def test_pipeline_validates_every_source_before_publication(orchestration):
    spark, config, reader, publisher, audit, file_audit = orchestration
    original = publisher.side_effect

    def publish_after_validation(*args):
        assert reader.call_count == len(SOURCE_CONTRACTS)
        return original(*args)

    publisher.side_effect = publish_after_validation
    result = pipeline.run_bronze(spark, config)
    assert len(result.files) == publisher.call_count == file_audit.call_count == 3
    assert [call.args[3] for call in audit.call_args_list] == ["STARTED", "SUCCEEDED"]
    assert audit.call_args_list[-1].args[6] == 6


def test_validation_failure_prevents_all_publication(orchestration):
    spark, config, reader, publisher, audit, file_audit = orchestration
    reader.side_effect = [Mock(), SourceSchemaError("bad schema")]
    with pytest.raises(SourceSchemaError):
        pipeline.run_bronze(spark, config)
    publisher.assert_not_called()
    file_audit.assert_not_called()
    assert [call.args[3] for call in audit.call_args_list] == ["STARTED", "FAILED"]
    assert audit.call_args.args[5] == SOURCE_CONTRACTS[1].filename


def test_publish_failure_stops_remaining_tables(orchestration):
    spark, config, _, publisher, audit, file_audit = orchestration
    original = publisher.side_effect
    publisher.side_effect = [
        original(spark, Mock(contract=SOURCE_CONTRACTS[0], target_table="test")),
        IngestionError("write failed"),
    ]
    with pytest.raises(IngestionError):
        pipeline.run_bronze(spark, config)
    assert publisher.call_count == 2
    assert file_audit.call_count == 1
    assert audit.call_args.args[3] == "FAILED"
    assert audit.call_args.args[4] == "publish"
    assert audit.call_args.args[6] == 2


def test_start_audit_failure_blocks_ingestion(orchestration):
    spark, config, reader, publisher, audit, _ = orchestration
    audit.side_effect = OSError("audit unavailable")
    with pytest.raises(OSError, match="audit unavailable"):
        pipeline.run_bronze(spark, config)
    reader.assert_not_called()
    publisher.assert_not_called()


def test_failed_audit_does_not_mask_original_error(orchestration):
    spark, config, reader, _, audit, _ = orchestration
    reader.side_effect = SourceSchemaError("bad schema")
    audit.side_effect = [None, OSError("audit unavailable")]
    with pytest.raises(SourceSchemaError, match="bad schema"):
        pipeline.run_bronze(spark, config)
