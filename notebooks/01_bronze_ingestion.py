# Databricks notebook source
# ruff: noqa: F821, E402
# 01 — Bronze snapshot ingestion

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
from commerce_lakehouse.bronze_pipeline import run_bronze

# No user-supplied business data is printed. Every run gets a fresh UUID.
result = run_bronze(spark, config, manifest_path=root / "docs/source_manifest.json")
print(f"Bronze run SUCCEEDED: {result.run_id}")
for file in result.files:
    print(f"{file.target_table}: {file.source_rows} -> {file.target_rows} rows")
