"""Validated order-line normalization and cardinality-safe Silver enrichment.

Quality checks retrieve aggregate indicators only; raw values are not logged.
The caller must provide stable input snapshots and manage table publication.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from commerce_lakehouse.schemas import ORDERS


class OrderQualityError(RuntimeError):
    """A required order or dimension data contract has been violated."""


_TYPED_ORDER_FIELDS = {
    "row_id": "bigint",
    "order_id": "string",
    "order_date": "date",
    "ship_date": "date",
    "ship_mode": "string",
    "customer_id": "string",
    "product_id": "string",
    "quantity": "int",
    "price": "decimal(20,2)",
    "discount": "decimal(18,9)",
    "profit": "decimal(20,2)",
    "order_year": "int",
}
_CUSTOMER_FIELDS = ("customer_id", "customer_name", "country")
_PRODUCT_FIELDS = ("product_id", "product_category", "product_subcategory")
_UNKNOWN = "Unknown"
_DATE_PATTERN = r"^([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})$"


def _require_types(frame: DataFrame, required: dict[str, str]) -> None:
    """Check exact consumed names, reject case ambiguity and wrong input types."""
    schema = frame.schema
    columns = frame.columns
    for field, expected in required.items():
        matches = [name for name in columns if name.casefold() == field.casefold()]
        if matches != [field]:
            raise OrderQualityError(f"missing or ambiguous input column: {field}")
        if schema[field].dataType.simpleString() != expected:
            raise OrderQualityError(f"{field}: expected {expected} input")


def _normalized_text(name: str) -> Column:
    trimmed = F.regexp_replace(F.col(name), r"(?U)^\s+|\s+$", "")
    return F.when(trimmed != "", trimmed).alias(name)


def _positive_integer(name: str, dtype: str) -> Column:
    value = F.col(name)
    parsed = value.try_cast(dtype)
    return F.when(value.rlike(r"^[+-]?[0-9]+$") & (parsed > 0), parsed)


def _fixed_decimal(name: str, dtype: str, scale: int) -> Column:
    """Reject malformed text and excess scale before accepting a safe cast."""
    value = F.col(name)
    pattern = rf"^[+-]?[0-9]+(?:\.[0-9]{{1,{scale}}})?$"
    return F.when(value.rlike(pattern), value.try_cast(dtype))


def _day_first_date(name: str) -> Column:
    """Convert the explicit d/M/yyyy shape to a strict, timezone-free DATE."""
    value = F.col(name)
    day, month, year = (F.regexp_extract(value, _DATE_PATTERN, i) for i in range(1, 4))
    iso = F.concat_ws("-", year, F.lpad(month, 2, "0"), F.lpad(day, 2, "0"))
    parsed = iso.try_cast("date")
    return F.when(value.rlike(_DATE_PATTERN) & (year != "0000"), parsed)


def _flag(condition: Column, alias: str) -> Column:
    return F.max(F.when(condition, 1).otherwise(0)).alias(alias)


def normalize_order_lines(raw: DataFrame) -> DataFrame:
    """Convert the eleven Bronze strings to typed order-line facts.

    Invalid required fields or duplicate numeric row IDs reject the entire
    snapshot. All financial processing uses fixed-point decimal expressions.
    """
    _require_types(raw, dict.fromkeys(ORDERS.bronze_columns, "string"))
    clean = raw.select(*[_normalized_text(name) for name in ORDERS.bronze_columns])

    price = _fixed_decimal("price", "decimal(20,2)", 2)
    discount = _fixed_decimal("discount", "decimal(18,9)", 9)
    staged_profit = _fixed_decimal("profit", "decimal(28,9)", 9)
    # Spark round uses HALF_UP. Safe final conversion catches carry overflow.
    rounded_profit = F.round(staged_profit, 2).try_cast("decimal(20,2)")

    typed = clean.select(
        _positive_integer("row_id", "bigint").alias("row_id"),
        "order_id",
        _day_first_date("order_date").alias("order_date"),
        _day_first_date("ship_date").alias("ship_date"),
        "ship_mode",
        "customer_id",
        "product_id",
        _positive_integer("quantity", "int").alias("quantity"),
        F.when(price >= 0, price).alias("price"),
        F.when(discount.between(0, 1), discount).alias("discount"),
        rounded_profit.alias("profit"),
    ).withColumn("order_year", F.year("order_date"))

    # A single exact aggregate detects all violations, without collecting rows
    # or executing one Spark action for each field. Nulls indicate invalid or
    # missing values because every parsed order field is required.
    quality = typed.agg(
        F.count("*").alias("rows"),
        F.countDistinct("row_id").alias("distinct_ids"),
        *[_flag(F.col(field).isNull(), field) for field in ORDERS.bronze_columns],
        _flag(F.col("ship_date") < F.col("order_date"), "invalid_ship_sequence"),
    ).first()
    if quality.rows == 0:
        raise OrderQualityError("order snapshot is empty")
    invalid_fields = [name for name in ORDERS.bronze_columns if quality[name]]
    if invalid_fields:
        raise OrderQualityError(
            "invalid or missing required order fields: " + ", ".join(invalid_fields)
        )
    if quality.invalid_ship_sequence:
        raise OrderQualityError("ship_date: precedes order_date")
    if quality.distinct_ids != quality.rows:
        raise OrderQualityError("row_id: duplicate normalized numeric key")
    return typed


def _validated_lookup(
    frame: DataFrame,
    fields: tuple[str, ...],
    *,
    reserved_fields: tuple[str, ...] = (),
) -> DataFrame:
    """Project a normalized dimension and verify its many-to-one join contract."""
    _require_types(frame, dict.fromkeys(fields, "string"))
    key = fields[0]
    clean = frame.select(*[_normalized_text(field) for field in fields])
    quality = clean.agg(
        F.count("*").alias("rows"),
        F.countDistinct(key).alias("distinct_ids"),
        _flag(F.col(key).isNull(), "missing_id"),
        *[_flag(F.col(field) == _UNKNOWN, field) for field in reserved_fields],
    ).first()

    if quality.rows == 0:
        raise OrderQualityError(f"{key}: empty dimension")
    if quality.missing_id:
        raise OrderQualityError(f"{key}: null or blank dimension key")
    if quality.distinct_ids != quality.rows:
        raise OrderQualityError(f"{key}: duplicate normalized dimension key")
    for field in reserved_fields:
        if quality[field]:
            raise OrderQualityError(f"{field}: reserved Unknown source classification")
    return clean


def enrich_order_lines(
    orders: DataFrame, customers: DataFrame, products: DataFrame
) -> DataFrame:
    """Enrich validated, typed order lines without changing their grain.

    The orders input must be the output of normalize_order_lines. Validate
    dimension uniqueness even for keys not referenced by any order. Two left
    joins therefore preserve every individual order and its monetary fields.
    """
    _require_types(orders, _TYPED_ORDER_FIELDS)
    customer_lookup = _validated_lookup(customers, _CUSTOMER_FIELDS).select(
        "customer_id",
        "customer_name",
        F.col("country").alias("customer_country"),
        F.lit(True).alias("_customer_hit"),
    )
    product_lookup = _validated_lookup(
        products,
        _PRODUCT_FIELDS,
        reserved_fields=_PRODUCT_FIELDS[1:],
    ).select(
        *_PRODUCT_FIELDS,
        F.lit(True).alias("_product_hit"),
    )

    joined = (
        orders.select(*_TYPED_ORDER_FIELDS)
        .join(customer_lookup, "customer_id", "left")
        .join(product_lookup, "product_id", "left")
    )
    missing_classification = (
        F.col("product_category").isNull() | F.col("product_subcategory").isNull()
    )
    return joined.select(
        *_TYPED_ORDER_FIELDS,
        "customer_name",
        "customer_country",
        F.coalesce(F.col("product_category"), F.lit(_UNKNOWN)).alias("product_category"),
        F.coalesce(F.col("product_subcategory"), F.lit(_UNKNOWN)).alias(
            "product_subcategory"
        ),
        F.coalesce(F.col("_customer_hit"), F.lit(False)).alias("customer_matched"),
        F.col("customer_name").isNull().alias("customer_name_missing"),
        F.col("customer_country").isNull().alias("customer_country_missing"),
        F.coalesce(F.col("_product_hit"), F.lit(False)).alias("product_matched"),
        missing_classification.alias("product_classification_missing"),
    )


def build_order_fact(
    raw: DataFrame, customers: DataFrame, products: DataFrame
) -> DataFrame:
    """Build the enriched fact table from Bronze orders and Silver dimensions."""
    return enrich_order_lines(normalize_order_lines(raw), customers, products)
