"""Gold profit aggregation contract (TDD RED)."""

from pyspark.sql import DataFrame


class AggregationQualityError(RuntimeError):
    """The fact or aggregate violates a mandatory data quality contract."""


def build_profit_aggregate(fact: DataFrame) -> DataFrame:
    """Build one profit aggregate per year, category, subcategory and customer ID."""
    raise NotImplementedError("RED phase: Gold profit aggregation not implemented")
