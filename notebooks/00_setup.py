# Databricks notebook source
# ruff: noqa: F821, E402
# MAGIC %md
# MAGIC # 00 — Provision Commerce Lakehouse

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
print(f"Catalog: {config.catalog}")

# COMMAND ----------
from commerce_lakehouse.bootstrap import provision_namespace

provision_namespace(spark, config)
print("Schemas and landing volume are ready.")
print(f"Upload exactly three source files to: {config.source_root}")
