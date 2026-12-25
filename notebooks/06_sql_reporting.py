# Databricks notebook source
# ruff: noqa: F821, E402
# 06 - Read-only Spark SQL reports and snapshot acceptance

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

from commerce_lakehouse.reporting_pipeline import run_reporting, snapshot_report_control

# A failed rerun cannot mark results from a previous execution as accepted.
accepted = False
result = None
result = run_reporting(spark, config)

expected_profit = Decimal("278417.03")
expected_counts = {
    "profit_by_year": 4,
    "profit_by_year_category": 16,
    "profit_by_customer": 793,
    "profit_by_customer_year": 2499,
}
if (result.gold_rows, result.source_rows, result.total_profit) != (
    8129, 9994, expected_profit,
):
    raise RuntimeError("SQL acceptance FAILED: Gold snapshot controls")

controls = {
    name: snapshot_report_control(result.reports[name], rows, expected_profit)
    for name, rows in expected_counts.items()
}

annual = [tuple(row) for row in result.reports["profit_by_year"].collect()]
if annual != [
    (2014, Decimal("39185.75")),
    (2015, Decimal("63073.09")),
    (2016, Decimal("65073.23")),
    (2017, Decimal("111084.96")),
]:
    raise RuntimeError("SQL acceptance FAILED: independent annual profit controls")

accepted = True
print("PASS | Latest Gold, Silver and Bronze lineage and exact Gold content")
print("PASS | Gold snapshot grain, line count and exact signed profit")
print("PASS | Four report schemas, exact groups and values independently reconciled")
print("PASS | Independent annual profit control totals")
for name, control in controls.items():
    print(f"PASS | {name} | rows={control.rows} | profit={control.total_profit}")
    print(f"Fingerprint | {name} | {control.fingerprint}")
print("SQL integration checks: 8 passed")
print(f"Gold run={result.gold_run_id} | Silver run={result.silver_run_id} "
      f"| Bronze run={result.bronze_run_id}")
print("SQL reporting SUCCEEDED (read-only; no new table publication)")

# COMMAND ----------
# Business output 1: profit by year
if not accepted:
    raise RuntimeError("Run the acceptance cell successfully first.")
display(result.reports["profit_by_year"])

# COMMAND ----------
# Business output 2: profit by year and product category
if not accepted:
    raise RuntimeError("Run the acceptance cell successfully first.")
display(result.reports["profit_by_year_category"])

# COMMAND ----------
# Customer-level business outputs are authorized workspace data.
# Never export these outputs to the public Git repository.
dbutils.widgets.dropdown("show_customer_details", "true", ["true", "false"])
if not accepted:
    raise RuntimeError("Run the acceptance cell successfully first.")
if dbutils.widgets.get("show_customer_details") == "true":
    display(result.reports["profit_by_customer"])
else:
    print("Customer-level display disabled; the full report passed reconciliation.")

# COMMAND ----------
if not accepted:
    raise RuntimeError("Run the acceptance cell successfully first.")
if dbutils.widgets.get("show_customer_details") == "true":
    display(result.reports["profit_by_customer_year"])
else:
    print("Customer-year display disabled; the full report passed reconciliation.")
