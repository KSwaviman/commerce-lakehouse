"""Task 5 SQL reporting contracts: intentionally incomplete RED phase."""

from pyspark.sql import DataFrame, SparkSession


class ReportingQualityError(RuntimeError):
    """A reporting contract or reconciliation check failed."""


def build_sql_reports(spark: SparkSession, source_table: str) -> dict[str, DataFrame]:
    """Return four ordered Spark SQL reports from the contracted Gold table."""
    raise NotImplementedError("RED phase: SQL reporting not implemented")


def validate_sql_reports(gold: DataFrame, reports: dict[str, DataFrame]) -> None:
    """Independently reconcile report schemas, groups, values and signed totals."""
    raise NotImplementedError("RED phase: SQL report validation not implemented")
