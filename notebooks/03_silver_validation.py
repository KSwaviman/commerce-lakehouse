# Databricks notebook source
# ruff: noqa: F821, E402
# 03 - Silver cloud acceptance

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

from commerce_lakehouse.silver_pipeline import (
    SILVER_TABLES,
    latest_successful_run,
)
from commerce_lakehouse.text_normalization import invalid_text_count

# Verify a current, complete audited publication rather than older partial data.
bronze_run = latest_successful_run(spark, config, "bronze")
silver_run = latest_successful_run(spark, config, "silver")
tables = {
    name: spark.table(config.table("silver", name)) for name in SILVER_TABLES
}
customers, products, fact = (tables[name] for name in SILVER_TABLES)
expected_counts = dict(zip(SILVER_TABLES, (793, 1818, 9994), strict=True))
passes = []


def check(condition, label):
    if not condition:
        raise RuntimeError(f"Silver acceptance FAILED: {label}")
    passes.append(label)


def count_if(condition):
    return F.sum(F.when(condition, 1).otherwise(0))


events = (
    spark.table(config.table("monitoring", "silver_publications"))
    .filter(F.col("run_id") == silver_run)
    .select("bronze_run_id", "target_table", "target_rows")
    .collect()
)
expected_audit = {
    (bronze_run, config.table("silver", name), count)
    for name, count in expected_counts.items()
}
check(len(events) == 3 and {tuple(row) for row in events} == expected_audit,
      "All Silver target counts and upstream Bronze run audited")
terminal = (
    spark.table(config.table("monitoring", "pipeline_runs"))
    .filter((F.col("stage") == "silver") & (F.col("run_id") == silver_run)
            & (F.col("status") == "SUCCEEDED"))
    .select("rows_written").first()
)
check(terminal.rows_written == sum(expected_counts.values()), "Terminal total reconciled")

# COMMAND ----------
customer_stats = customers.agg(
    F.count("*"), F.countDistinct("customer_id"),
    count_if(F.col("customer_name_missing")),
    count_if(F.col("customer_country_missing")),
).first()
check(tuple(customer_stats) == (793, 793, 8, 0), "Customer grain and missing attributes")
check(not ({"email", "phone", "address", "_run_id"} & set(customers.columns)),
      "Customer privacy projection")

product_stats = products.agg(
    F.count("*"), F.countDistinct("product_id"), F.sum("source_record_count"),
    count_if(F.col("source_record_count") > 1),
    count_if(F.col("product_name_conflict")),
    count_if(F.col("product_state_conflict")),
    count_if(F.col("price_conflict")),
    count_if(F.col("classification_missing")),
).first()
check(tuple(product_stats) == (1818, 1818, 1851, 33, 32, 29, 33, 0),
      "Product grain, source multiplicity and conflict indicators")

unmatched = ~F.col("product_matched")
fact_stats = fact.agg(
    F.count("*"), F.countDistinct("row_id"), F.countDistinct("order_id"),
    F.sum("profit"), count_if(unmatched),
    F.countDistinct(F.when(unmatched, F.col("product_id"))),
    F.sum(F.when(unmatched, F.col("profit"))),
    count_if(~F.col("customer_matched")),
    count_if(F.col("customer_name_missing")),
    count_if(F.col("profit") < 0), count_if(F.col("profit") == 0),
    count_if(F.col("product_classification_missing")),
    count_if(F.col("customer_country_missing")),
).first()
check(tuple(fact_stats) == (
    9994, 9994, 5009, Decimal("278417.03"), 204, 44, Decimal("1999.23"),
    0, 137, 1870, 82, 204, 0,
), "Fact grain, profit, signed values and missing references")
check(dict(fact.dtypes)["profit"] == "decimal(20,2)" and len(fact.columns) == 21,
      "Fact financial type and field count")

annual = fact.groupBy("order_year").agg(F.count("*"), F.sum("profit")).orderBy("order_year")
check([tuple(row) for row in annual.collect()] == [
    (2014, 1993, Decimal("39185.75")), (2015, 2102, Decimal("63073.09")),
    (2016, 2587, Decimal("65073.23")), (2017, 3312, Decimal("111084.96")),
], "Independent annual control totals")

# COMMAND ----------
# A bounded snapshot-only repeat-run fingerprint, not an unbounded production
# aggregation. All business columns (including nulls) contribute to the digest.
for name, frame in tables.items():
    check(frame.count() == expected_counts[name], f"{name}: exact snapshot count")
    check(frame.agg(invalid_text_count(frame)).first()[0] == 0,
          f"{name}: canonical string representation")
    row_hash = F.sha2(
        F.to_json(F.struct(*[F.col(c) for c in frame.columns]),
                  options={"ignoreNullFields": "false"}), 256
    )
    digest = frame.select(row_hash.alias("row_hash")).agg(
        F.sha2(F.concat_ws("", F.sort_array(F.collect_list("row_hash"))), 256).alias("digest")
    ).first()["digest"]
    print(f"Fingerprint | {name} | {digest}")

for label in passes:
    print(f"PASS | {label}")
print(f"Silver integration checks: {len(passes)} passed")
print(f"Silver run={silver_run} | Bronze run={bronze_run}")
