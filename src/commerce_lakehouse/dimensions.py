"""Silver dimension transformations: contract-first RED phase."""

from pyspark.sql import DataFrame


class DimensionQualityError(RuntimeError):
    """A dimension input violates a mandatory data quality rule."""


def build_customer_dimension(raw: DataFrame) -> DataFrame:
    """Build one privacy-minimized customer row per normalized customer ID."""
    raise NotImplementedError("RED phase: customer dimension not implemented")


def build_product_dimension(raw: DataFrame) -> DataFrame:
    """Resolve product attributes deterministically at the product-ID grain."""
    raise NotImplementedError("RED phase: product dimension not implemented")
