"""Deterministic, validated Silver dimensions using Spark DataFrame expressions.

The Bronze snapshot must remain stable while validation and transformation
execute. Only aggregate quality indicators are retrieved to the driver, never
customer records. Publication is the caller's responsibility.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType


class DimensionQualityError(RuntimeError):
    """A dimension input violates a mandatory data quality rule."""


_CUSTOMER_COLUMNS = (
    "customer_id",
    "customer_name",
    "segment",
    "country",
    "city",
    "state",
    "postal_code",
    "region",
)
_PRODUCT_ATTRIBUTES = (
    "product_category",
    "product_subcategory",
    "product_name",
    "product_state",
    "price_per_product",
)
_PRODUCT_COLUMNS = ("product_id", *_PRODUCT_ATTRIBUTES)
_PRICE_TYPE = DecimalType(28, 9)
_FIXED_POINT_PRICE = r"^[+-]?[0-9]+(?:\.[0-9]{1,9})?$"


def _require_string_fields(raw: DataFrame, fields: tuple[str, ...]) -> None:
    """Enforce the Bronze string contract for fields consumed by Silver."""
    for field in fields:
        # A duplicate or case-ambiguous column can otherwise resolve incorrectly
        # with Spark's case-insensitive column resolution.
        matches = [name for name in raw.columns if name.casefold() == field.casefold()]
        if matches != [field]:
            raise DimensionQualityError(f"missing or ambiguous input column: {field}")
        if not isinstance(raw.schema[field].dataType, StringType):
            raise DimensionQualityError(f"{field}: expected Bronze STRING input")


def _normalized_text(field: str) -> Column:
    """Trim boundary whitespace, preserving interior characters and case."""
    trimmed = F.regexp_replace(F.col(field), r"(?U)^\s+|\s+$", "")
    return F.when(trimmed != "", trimmed).alias(field)


def _any_violation(condition: Column, alias: str) -> Column:
    """Summarize a Boolean quality condition without collecting raw rows."""
    return F.max(F.when(condition, 1).otherwise(0)).alias(alias)


def build_customer_dimension(raw: DataFrame) -> DataFrame:
    """Build one privacy-minimized customer row per normalized customer ID.

    Missing keys, repeated keys (even identical source rows), and empty input
    fail closed. The customer display name is not a business key.
    """
    _require_string_fields(raw, _CUSTOMER_COLUMNS)
    clean = raw.select(*[_normalized_text(name) for name in _CUSTOMER_COLUMNS])

    # One compact quality summary over the normalized key counts. Never
    # materialize duplicate keys or raw names in the application logs.
    key_counts = clean.groupBy("customer_id").count()
    quality = key_counts.agg(
        F.count(F.lit(1)).alias("key_count"),
        _any_violation(F.col("customer_id").isNull(), "missing_id"),
        _any_violation(F.col("count") > 1, "duplicate_id"),
    ).first()
    if quality.key_count == 0:
        raise DimensionQualityError("customer dimension: empty input snapshot")
    if quality.missing_id:
        raise DimensionQualityError("customer_id: null or blank key")
    if quality.duplicate_id:
        raise DimensionQualityError("customer_id: duplicate normalized key")

    return clean.select(
        *_CUSTOMER_COLUMNS,
        F.col("customer_name").isNull().alias("customer_name_missing"),
        F.col("country").isNull().alias("customer_country_missing"),
    )


def _attribute_conflict(field: str) -> Column:
    """Different non-null extrema prove a multi-value attribute conflict."""
    return F.coalesce(F.col(f"_min_{field}") != F.col(f"_max_{field}"), F.lit(False))


def _resolved_attribute(field: str) -> Column:
    """Return the sole known value, or NULL for absence or ambiguity."""
    return F.when(~_attribute_conflict(field), F.col(f"_min_{field}")).alias(field)


def build_product_dimension(raw: DataFrame) -> DataFrame:
    """Consolidate product records without arbitrary first/last selection.

    Each attribute resolves independently. A classification conflict is fatal;
    optional descriptive/price conflicts are retained as null plus flags.
    Min/max are sufficient to distinguish zero, one, or multiple distinct
    non-null values, keeping aggregation state bounded per product key.
    """
    _require_string_fields(raw, _PRODUCT_COLUMNS)
    clean = raw.select(*[_normalized_text(name) for name in _PRODUCT_COLUMNS])

    # Validate both lexical scale and decimal representability. A cast alone
    # could round excess fractional digits. try_cast avoids ANSI overflow
    # exceptions; malformed values still fail explicitly below.
    price_text = F.col("price_per_product")
    price_value = price_text.try_cast(_PRICE_TYPE)
    invalid_price = price_text.isNotNull() & (
        ~price_text.rlike(_FIXED_POINT_PRICE)
        | price_value.isNull()
        | (price_value < 0)
    )
    typed = clean.withColumn("_invalid_price", invalid_price).withColumn(
        "price_per_product", price_value
    )

    extrema = [
        aggregate(F.col(field)).alias(f"_{prefix}_{field}")
        for field in _PRODUCT_ATTRIBUTES
        for aggregate, prefix in ((F.min, "min"), (F.max, "max"))
    ]
    grouped = typed.groupBy("product_id").agg(
        F.count(F.lit(1)).alias("source_record_count"),
        _any_violation(F.col("_invalid_price"), "_has_invalid_price"),
        *extrema,
    )

    quality = grouped.agg(
        F.count(F.lit(1)).alias("key_count"),
        _any_violation(F.col("product_id").isNull(), "missing_id"),
        F.max("_has_invalid_price").alias("invalid_price"),
        _any_violation(_attribute_conflict("product_category"), "category_conflict"),
        _any_violation(_attribute_conflict("product_subcategory"), "subcategory_conflict"),
    ).first()
    if quality.key_count == 0:
        raise DimensionQualityError("product dimension: empty input snapshot")
    if quality.missing_id:
        raise DimensionQualityError("product_id: null or blank key")
    if quality.invalid_price:
        raise DimensionQualityError(
            "price_per_product: invalid nonnegative DECIMAL(28,9) value"
        )
    if quality.category_conflict:
        raise DimensionQualityError("product_category: conflicting classification")
    if quality.subcategory_conflict:
        raise DimensionQualityError("product_subcategory: conflicting classification")

    resolved = grouped.select(
        "product_id",
        *[_resolved_attribute(field) for field in _PRODUCT_ATTRIBUTES],
        "source_record_count",
        _attribute_conflict("product_name").alias("product_name_conflict"),
        _attribute_conflict("product_state").alias("product_state_conflict"),
        _attribute_conflict("price_per_product").alias("price_conflict"),
    )
    return resolved.withColumn(
        "classification_missing",
        F.col("product_category").isNull() | F.col("product_subcategory").isNull(),
    )
