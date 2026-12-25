"""Spark SQL business reports and independent, distributed reconciliation."""

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


class ReportingQualityError(RuntimeError):
    """A reporting contract or reconciliation check failed."""


_REPORT_KEYS = {
    "profit_by_year": ("order_year",),
    "profit_by_year_category": ("order_year", "product_category"),
    "profit_by_customer": ("customer_id", "customer_name"),
    "profit_by_customer_year": ("customer_id", "order_year", "customer_name"),
}
_TYPES = {
    "order_year": "int",
    "product_category": "string",
    "customer_id": "string",
    "customer_name": "string",
    "total_profit": "decimal(38,2)",
}


def _quoted_identifier(source_table: str) -> str:
    # Only a local temporary view or a fully qualified managed table is allowed.
    if not isinstance(source_table, str):
        raise ValueError("source identifier must be a string")
    parts = source_table.split(".")
    if len(parts) not in (1, 3) or not all(
        re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part) for part in parts
    ):
        raise ValueError("invalid source identifier: expected view or catalog.schema.table")
    return ".".join(f"`{part}`" for part in parts)


def build_sql_reports(spark: SparkSession, source_table: str) -> dict[str, DataFrame]:
    """Execute Task 5 using four explicit Spark SQL SELECT/GROUP BY queries.

    Gold guarantees one display-name attribute per customer ID. MAX preserves
    that attribute (including an all-null name); identity is never a name.
    TRY_SUM preserves exact decimal arithmetic and signals overflow as NULL.
    The caller must reconcile all reports before displaying them.
    """
    source = _quoted_identifier(source_table)
    queries = {
        "profit_by_year": f"""
            SELECT order_year, TRY_SUM(total_profit) AS total_profit
            FROM {source}
            GROUP BY order_year
            ORDER BY order_year
        """,
        "profit_by_year_category": f"""
            SELECT order_year, product_category, TRY_SUM(total_profit) AS total_profit
            FROM {source}
            GROUP BY order_year, product_category
            ORDER BY order_year, product_category
        """,
        "profit_by_customer": f"""
            SELECT customer_id, MAX(customer_name) AS customer_name,
                   TRY_SUM(total_profit) AS total_profit
            FROM {source}
            GROUP BY customer_id
            ORDER BY customer_id
        """,
        "profit_by_customer_year": f"""
            SELECT customer_id, order_year, MAX(customer_name) AS customer_name,
                   TRY_SUM(total_profit) AS total_profit
            FROM {source}
            GROUP BY customer_id, order_year
            ORDER BY customer_id, order_year
        """,
    }
    return {name: spark.sql(query) for name, query in queries.items()}


def _check_source(gold: DataFrame) -> None:
    for field, expected in _TYPES.items():
        matches = [name for name in gold.columns if name.casefold() == field.casefold()]
        if matches != [field] or gold.schema[field].dataType.simpleString() != expected:
            raise ReportingQualityError(f"Gold source: invalid schema for {field}")
    invalid = (
        F.col("order_year").isNull() | F.col("product_category").isNull()
        | F.col("customer_id").isNull() | F.col("total_profit").isNull()
    )
    if gold.where(invalid).limit(1).count():
        raise ReportingQualityError("Gold source: null mandatory fields")


def validate_sql_reports(gold: DataFrame, reports: dict[str, DataFrame]) -> None:
    """Reconcile every output against an independent DataFrame aggregation.

    Multiset comparison detects duplicate/missing groups, wrongly distributed
    profit, wrong names and null values, even when grand totals agree. No
    customer-level values are collected or included in failure messages.
    A stable Gold snapshot and exclusive upstream writers are prerequisites.
    """
    if set(reports) != set(_REPORT_KEYS):
        raise ReportingQualityError("unexpected or missing report keys")
    _check_source(gold)
    control = gold.agg(F.try_sum("total_profit")).first()[0]
    if control is None:
        raise ReportingQualityError("Gold source: empty input or decimal sum overflow")

    for name, keys in _REPORT_KEYS.items():
        report = reports[name]
        schema = [(key, _TYPES[key]) for key in (*keys, "total_profit")]
        if report.dtypes != schema:
            raise ReportingQualityError(f"{name}: report schema mismatch")

        # Independently group on every output attribute instead of copying
        # the SQL MAX(name) logic. Inconsistent attributes cannot be hidden.
        expected = gold.groupBy(*keys).agg(F.try_sum("total_profit").alias("total_profit"))
        if expected.where(F.col("total_profit").isNull()).limit(1).count():
            raise ReportingQualityError(f"{name}: expected decimal aggregate overflow")
        difference = expected.exceptAll(report).unionByName(report.exceptAll(expected))
        if difference.limit(1).count():
            raise ReportingQualityError(f"{name}: group or profit reconciliation mismatch")
        if report.agg(F.try_sum("total_profit")).first()[0] != control:
            raise ReportingQualityError(f"{name}: exact profit total mismatch")
