"""Shared, null-preserving boundary normalization for Silver and Gold."""

from functools import reduce
from operator import or_

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def trim_boundary(value: Column) -> Column:
    """Trim ASCII spaces natively, then Unicode whitespace; preserve interiors.

    Native trim brackets the regex operation because the Databricks Silver
    snapshot exhibited residual ASCII spaces after regex-only normalization.
    """
    return F.trim(F.regexp_replace(F.trim(value), r"(?U)^\s+|\s+$", ""))


def normalized_text(field: str) -> Column:
    """Normalize a named text field; represent blank values as NULL."""
    trimmed = trim_boundary(F.col(field))
    return F.when(F.length(trimmed) > 0, trimmed).alias(field)


def invalid_text(field: str, *, nullable: bool = False) -> Column:
    """Detect blank or non-normalized values without changing the input."""
    value = F.col(field)
    trimmed = trim_boundary(value)
    # Explicit boundary detection also catches residual whitespace if the
    # normalization expression itself fails to remove it on a runtime.
    invalid = (
        (F.length(trimmed) == 0)
        | (F.length(trimmed) != F.length(value))
        | (trimmed != value)
        | value.rlike(r"(?U)^\s|\s$")
    )
    invalid = F.coalesce(invalid, F.lit(False))
    return invalid if nullable else value.isNull() | invalid


def invalid_text_count(frame: DataFrame) -> Column:
    """Count rows with at least one invalid STRING attribute; allow NULL.

    Required-null and grain checks remain the responsibility of each table's
    contract. This validates canonical representation, not semantic content.
    """
    conditions = [
        invalid_text(name, nullable=True)
        for name, dtype in frame.dtypes if dtype == "string"
    ]
    return F.count(F.when(reduce(or_, conditions, F.lit(False)), 1))
