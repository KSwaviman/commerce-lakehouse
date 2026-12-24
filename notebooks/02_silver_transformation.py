# Databricks notebook source
# ruff: noqa: F821, E402
# 02 - Validate and publish complete Silver snapshot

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
from commerce_lakehouse.silver_pipeline import run_silver

result = run_silver(spark, config)
print(f"Silver run SUCCEEDED: {result.run_id}")
print(f"Upstream Bronze run: {result.bronze_run_id}")
for table in result.tables:
    print(f"{table.target_table}: {table.rows} rows")
print(f"Total profit: {result.total_profit}")
