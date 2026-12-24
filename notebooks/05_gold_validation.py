# Databricks notebook source
# ruff: noqa: F821, E402
# 05 - Gold cloud acceptance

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
from decimal import Decimal

from pyspark.sql import functions as F

from commerce_lakehouse.gold_pipeline import verified_gold

gold_run, prepared, actual = verified_gold(spark, config)
passes = ["Latest Gold, Silver and Bronze lineage and detail audit",
          "Terminal row count and exact target schema/business values"]


def check(condition, label):
    if not condition:
        raise RuntimeError(f"Gold acceptance FAILED: {label}")
    passes.append(label)


check(prepared.target_rows == 8129, "Exact snapshot group count")
check(prepared.source_rows == 9994, "Exact source order-line count")
check(prepared.total_profit == Decimal("278417.03"), "Exact signed profit control total")
check(actual.columns == [
    "order_year", "product_category", "product_subcategory", "customer_id",
    "customer_name", "total_profit", "order_line_count",
], "Contracted Gold projection")
check(dict(actual.dtypes)["total_profit"] == "decimal(38,2)"
      and dict(actual.dtypes)["order_line_count"] == "bigint", "Exact measure types")

annual = actual.groupBy("order_year").agg(
    F.sum("order_line_count"), F.sum("total_profit")
).orderBy("order_year")
check([tuple(row) for row in annual.collect()] == [
    (2014, 1993, Decimal("39185.75")),
    (2015, 2102, Decimal("63073.09")),
    (2016, 2587, Decimal("65073.23")),
    (2017, 3312, Decimal("111084.96")),
], "Independent annual control totals")
unknown = actual.where(
    (F.col("product_category") == "Unknown") | (F.col("product_subcategory") == "Unknown")
).agg(F.sum("order_line_count"), F.sum("total_profit")).first()
check(tuple(unknown) == (204, Decimal("1999.23")), "Unknown classification retained")

# Bounded snapshot-only fingerprint, computed after the exact row-count gate.
row_hash = F.sha2(F.to_json(F.struct(*actual.columns),
                          options={"ignoreNullFields": "false"}), 256)
digest = actual.select(row_hash.alias("row_hash")).agg(
    F.sha2(F.concat_ws("", F.sort_array(F.collect_list("row_hash"))), 256).alias("digest")
).first()["digest"]
print(f"Fingerprint | agg_profit | {digest}")
for label in passes:
    print(f"PASS | {label}")
print(f"Gold integration checks: {len(passes)} passed")
print(f"Gold run={gold_run} | Silver run={prepared.silver_run_id} | Bronze run={prepared.bronze_run_id}")
