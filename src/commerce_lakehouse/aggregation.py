"""Exact signed profit aggregation at the contracted Gold business grain."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


class AggregationQualityError(RuntimeError):
    """The fact or aggregate violates a mandatory data quality contract."""


GOLD_GRAIN = ("order_year", "product_category", "product_subcategory", "customer_id")
_REQUIRED_TYPES = {
    "row_id": "bigint",
    "order_year": "int",
    "product_category": "string",
    "product_subcategory": "string",
    "customer_id": "string",
    "customer_name": "string",
    "profit": "decimal(20,2)",
}


def _require_fact_schema(fact: DataFrame) -> None:
    for name, expected in _REQUIRED_TYPES.items():
        matches = [field for field in fact.columns if field.casefold() == name.casefold()]
        if matches != [name]:
            raise AggregationQualityError(f"missing or ambiguous fact column: {name}")
        if fact.schema[name].dataType.simpleString() != expected:
            raise AggregationQualityError(f"{name}: expected {expected} input")


def _invalid_text(name: str, *, nullable: bool = False) -> Column:
    value = F.col(name)
    trimmed = F.regexp_replace(value, r"(?U)^\s+|\s+$", "")
    invalid = (trimmed == "") | (trimmed != value)
    return invalid if nullable else value.isNull() | invalid


def _validate_fact(fact: DataFrame) -> None:
    invalid = {
        "row_id": F.col("row_id").isNull() | (F.col("row_id") <= 0),
        "order_year": F.col("order_year").isNull() | ~F.col("order_year").between(1, 9999),
        "product_category": _invalid_text("product_category"),
        "product_subcategory": _invalid_text("product_subcategory"),
        "customer_id": _invalid_text("customer_id"),
        "customer_name": _invalid_text("customer_name", nullable=True),
        "profit": F.col("profit").isNull(),
    }
    # Return only aggregate indicators, never customer names or fact rows.
    quality = fact.agg(
        F.count("*").alias("rows"),
        F.countDistinct("row_id").alias("distinct_ids"),
        *[
            F.max(F.when(condition, 1).otherwise(0)).alias(name)
            for name, condition in invalid.items()
        ],
    ).first()
    if quality.rows == 0:
        raise AggregationQualityError("fact is empty")
    invalid_fields = [name for name in invalid if quality[name]]
    if invalid_fields:
        raise AggregationQualityError("invalid fact fields: " + ", ".join(invalid_fields))
    if quality.rows != quality.distinct_ids:
        raise AggregationQualityError("row_id: duplicate fact key")

    # countDistinct ignores nulls, so separately detect mixed null/known names.
    conflicting_names = (
        fact.groupBy("customer_id")
        .agg(
            F.countDistinct("customer_name").alias("distinct_names"),
            F.count("customer_name").alias("known_names"),
            F.count("*").alias("lines"),
        )
        .where(
            (F.col("distinct_names") > 1)
            | ((F.col("known_names") > 0) & (F.col("known_names") < F.col("lines")))
        )
    )
    if conflicting_names.limit(1).count():
        raise AggregationQualityError("customer_name: inconsistent attribute for customer_id")


def build_profit_aggregate(fact: DataFrame) -> DataFrame:
    """Aggregate a stable, validated Silver snapshot without changing its values.

    The caller owns snapshot isolation, publication and audit. Group by IDs,
    never display names; the validated name dependency makes max deterministic
    even for an all-null name group. Signed and zero profits are preserved.
    """
    _require_fact_schema(fact)
    projected = fact.select(*_REQUIRED_TYPES)
    _validate_fact(projected)

    result = projected.groupBy(*GOLD_GRAIN).agg(
        F.max("customer_name").alias("customer_name"),
        F.try_sum(F.col("profit").cast("decimal(38,2)")).alias("total_profit"),
        F.count("*").alias("order_line_count"),
    )
    # try_sum returns null on overflow regardless of Spark ANSI mode. A null
    # is never valid here: the input profit column was validated as non-null.
    if result.where(F.col("total_profit").isNull()).limit(1).count():
        raise AggregationQualityError("total_profit: decimal aggregation overflow")
    return result
