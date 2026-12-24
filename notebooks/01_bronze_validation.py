# Databricks notebook source
# ruff: noqa: F821, E402
# MAGIC %md
# MAGIC # Bronze cloud integration checks

# COMMAND ----------
import sys
from pathlib import Path

dbutils.widgets.text("catalog", "commerce")
dbutils.widgets.text("repo_root", "")
catalog = dbutils.widgets.get("catalog").strip()
repo_root = dbutils.widgets.get("repo_root").strip()
if repo_root.startswith(("/Users/", "/Repos/", "/Shared/")):
    repo_root = "/Workspace" + repo_root
base = Path(repo_root) if repo_root else Path.cwd()
candidates = (base, *base.parents)
root = next(
    (candidate for candidate in candidates if (candidate / "src/commerce_lakehouse").is_dir()),
    None,
)
if root is None:
    raise RuntimeError("Set repo_root widget to the absolute Databricks Git folder path.")
sys.path.insert(0, str(root / "src"))
from commerce_lakehouse.config import PipelineConfig

config = PipelineConfig(catalog=catalog)
spark.conf.set("spark.sql.session.timeZone", "UTC")
print(f"Catalog: {config.catalog}")

# COMMAND ----------
import json
from decimal import Decimal

from pyspark.sql import functions as F

from commerce_lakehouse.bronze_pipeline import validate_bronze_schema
from commerce_lakehouse.schemas import SOURCE_CONTRACTS
from commerce_lakehouse.source_validation import file_sha256

manifest = json.loads((root / "docs/source_manifest.json").read_text(encoding="utf-8"))
run_ids = set()
passed = []

for contract in SOURCE_CONTRACTS:
    expected = manifest[contract.filename]
    path = config.source_path(contract)
    assert path.stat().st_size == expected["bytes"], f"{contract.filename}: unexpected byte count"
    assert file_sha256(path) == expected["sha256"], f"{contract.filename}: checksum mismatch"
    passed.append(f"{contract.filename}: original file integrity")

    frame = spark.table(config.table("bronze", contract.bronze_table))
    validate_bronze_schema(frame, contract)
    passed.append(f"{contract.bronze_table}: exact schema")

    assert frame.count() == expected["rows"], f"{contract.bronze_table}: wrong row count"
    passed.append(f"{contract.bronze_table}: exact snapshot row count")

    # Small private snapshot only: order-independent fingerprint over every
    # source-field value, including nulls and repeated rows; no raw values shown.
    row_hash = F.sha2(F.to_json(F.array(*[F.col(c) for c in contract.bronze_columns])), 256)
    digest = frame.select(row_hash.alias("row_hash")).agg(
        F.sha2(F.concat_ws("", F.sort_array(F.collect_list("row_hash"))), 256).alias("digest")
    ).first()["digest"]
    assert digest == expected["row_multiset_sha256"], (
        f"{contract.bronze_table}: exact field-value fingerprint mismatch"
    )
    passed.append(f"{contract.bronze_table}: all source-field values matched")

    metadata_rows = frame.select(
        "_source_file", "_source_sha256", "_run_id", "_ingested_at"
    ).distinct().limit(2).collect()
    assert len(metadata_rows) == 1, f"{contract.bronze_table}: mixed lineage"
    metadata = metadata_rows[0]
    assert metadata["_source_file"] == contract.filename
    assert metadata["_source_sha256"] == expected["sha256"]
    assert metadata["_run_id"] and metadata["_ingested_at"] is not None
    run_ids.add(metadata["_run_id"])
    passed.append(f"{contract.bronze_table}: matching source lineage")

assert len(run_ids) == 1, "Bronze tables belong to different runs"
run_id = next(iter(run_ids))
passed.append("All three tables share one run ID")

# COMMAND ----------
orders = spark.table(config.table("bronze", "raw_orders"))
profit = orders.agg(F.sum(F.col("profit").cast("decimal(20,2)"))).first()[0]
assert profit == Decimal("278417.03"), "Profit control total mismatch"
passed.append("Orders exact profit control total")

events = spark.table(config.table("monitoring", "pipeline_runs")).filter(
    (F.col("run_id") == run_id) & (F.col("stage") == "bronze")
)
assert events.filter(F.col("status") == "STARTED").count() == 1
assert events.filter(F.col("status") == "SUCCEEDED").count() == 1
assert events.filter(F.col("status") == "FAILED").count() == 0
assert events.filter(F.col("status") == "SUCCEEDED").first()["rows_written"] == 12638
passed.append("Run audit contains one successful terminal event")

file_events = spark.table(config.table("monitoring", "ingestion_files")).filter(
    F.col("run_id") == run_id
)
assert file_events.count() == 3
files = file_events.select("source_file", "source_rows", "target_rows", "source_sha256").collect()
assert {row["source_file"] for row in files} == set(manifest)
for row in files:
    expected = manifest[row["source_file"]]
    assert row["source_rows"] == row["target_rows"] == expected["rows"]
    assert row["source_sha256"] == expected["sha256"]
passed.append("All three file-level counts and checksums reconciled")

for check in passed:
    print(f"PASS | {check}")
print(f"Integration checks: {len(passed)} passed | run={run_id}")
