"""Silver order-line transformation and enrichment contracts (TDD RED)."""

from pyspark.sql import DataFrame


class OrderQualityError(RuntimeError):
    """A required order or dimension data contract has been violated."""


def normalize_order_lines(raw: DataFrame) -> DataFrame:
    """Validate Bronze order lines and convert them to the typed order grain."""
    raise NotImplementedError("RED phase: order normalization not implemented")


def enrich_order_lines(
    orders: DataFrame, customers: DataFrame, products: DataFrame
) -> DataFrame:
    """Enrich validated, typed order lines without changing their grain."""
    raise NotImplementedError("RED phase: order enrichment not implemented")


def build_order_fact(
    raw: DataFrame, customers: DataFrame, products: DataFrame
) -> DataFrame:
    """Build the enriched fact table from Bronze orders and Silver dimensions."""
    return enrich_order_lines(normalize_order_lines(raw), customers, products)
