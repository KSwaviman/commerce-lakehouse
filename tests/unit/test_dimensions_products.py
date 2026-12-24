"""Executable product-dimension rules: deterministic resolution and grain."""

from decimal import Decimal

import pytest
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from commerce_lakehouse.dimensions import (
    DimensionQualityError,
    build_product_dimension,
)
from commerce_lakehouse.schemas import PRODUCTS

pytestmark = pytest.mark.unit

EXPECTED_COLUMNS = [
    "product_id",
    "product_category",
    "product_subcategory",
    "product_name",
    "product_state",
    "price_per_product",
    "source_record_count",
    "product_name_conflict",
    "product_state_conflict",
    "price_conflict",
    "classification_missing",
]


def product(**overrides):
    """Build a fictional source product record with explicit default values."""
    return {
        "product_id": "P-1",
        "product_category": "Furniture",
        "product_subcategory": "Chairs",
        "product_name": "Example Chair",
        "product_state": "Example State",
        "price_per_product": "5.125",
        **overrides,
    }


def raw_products(spark, *records):
    schema = StructType(
        [StructField(column, StringType(), True) for column in PRODUCTS.bronze_columns]
    )
    return spark.createDataFrame(list(records), schema)


def test_product_exact_schema_and_values(spark):
    raw = raw_products(
        spark,
        product(
            product_id=" P_!1 ",
            product_category=" Furniture ",
            product_subcategory=" Chairs ",
            product_name=" Example Chair ",
            product_state=" Example State ",
            price_per_product=" 5.125 ",
        ),
    )
    result = build_product_dimension(raw)

    assert result.columns == EXPECTED_COLUMNS
    assert all(
        isinstance(result.schema[name].dataType, StringType)
        for name in EXPECTED_COLUMNS[:5]
    )
    assert result.schema["price_per_product"].dataType == DecimalType(28, 9)
    assert isinstance(result.schema["source_record_count"].dataType, LongType)
    assert all(
        isinstance(result.schema[name].dataType, BooleanType)
        for name in EXPECTED_COLUMNS[7:]
    )
    assert result.first().asDict() == {
        "product_id": "P_!1",
        "product_category": "Furniture",
        "product_subcategory": "Chairs",
        "product_name": "Example Chair",
        "product_state": "Example State",
        "price_per_product": Decimal("5.125000000"),
        "source_record_count": 1,
        "product_name_conflict": False,
        "product_state_conflict": False,
        "price_conflict": False,
        "classification_missing": False,
    }


def test_identical_duplicate_products_preserve_source_multiplicity(spark):
    rows = build_product_dimension(
        raw_products(spark, product(), product(product_id=" P-1 "))
    ).collect()
    assert len(rows) == 1
    assert rows[0].source_record_count == 2
    assert rows[0].product_name == "Example Chair"
    assert not any(rows[0][name] for name in EXPECTED_COLUMNS[7:])


@pytest.mark.parametrize(
    "field,different_value,flag",
    [
        ("product_name", "Other Name", "product_name_conflict"),
        ("product_state", "Other State", "product_state_conflict"),
        ("price_per_product", "7.25", "price_conflict"),
    ],
)
def test_product_optional_conflicts_are_attribute_specific(
    spark, field, different_value, flag
):
    row = build_product_dimension(
        raw_products(spark, product(), product(**{field: different_value}))
    ).first()
    assert row[field] is None
    assert row[flag] is True
    assert row.source_record_count == 2
    for other_flag in ("product_name_conflict", "product_state_conflict", "price_conflict"):
        if other_flag != flag:
            assert row[other_flag] is False
    for other_field, expected in (
        ("product_name", "Example Chair"),
        ("product_state", "Example State"),
        ("price_per_product", Decimal("5.125")),
    ):
        if other_field != field:
            assert row[other_field] == expected
    assert row.product_category == "Furniture"
    assert row.product_subcategory == "Chairs"


def test_decimal_equivalence_does_not_create_false_conflict(spark):
    row = build_product_dimension(
        raw_products(
            spark,
            product(price_per_product="5"),
            product(price_per_product="5.000000000"),
        )
    ).first()
    assert row.price_per_product == Decimal("5.000000000")
    assert row.price_conflict is False
    assert row.source_record_count == 2


def test_product_resolves_one_known_value_among_missing_records(spark):
    row = build_product_dimension(
        raw_products(
            spark,
            product(
                product_category=None, product_subcategory="  ",
                product_name="\t", product_state=None, price_per_product=" ",
            ),
            product(),
        )
    ).first()
    assert row.product_category == "Furniture"
    assert row.product_subcategory == "Chairs"
    assert row.product_name == "Example Chair"
    assert row.product_state == "Example State"
    assert row.price_per_product == Decimal("5.125")
    assert row.source_record_count == 2
    assert not any(row[flag] for flag in EXPECTED_COLUMNS[7:])


def test_product_all_optional_values_missing_are_not_conflicts(spark):
    row = build_product_dimension(
        raw_products(
            spark,
            product(product_name=None, product_state=" ", price_per_product=None),
            product(product_name="", product_state=None, price_per_product="\t"),
        )
    ).first()
    assert row.product_name is None
    assert row.product_state is None
    assert row.price_per_product is None
    assert not any(row[flag] for flag in EXPECTED_COLUMNS[7:])


@pytest.mark.parametrize("missing_field", ["product_category", "product_subcategory"])
def test_product_missing_classification_flag(spark, missing_field):
    row = build_product_dimension(
        raw_products(spark, product(**{missing_field: " "}))
    ).first()
    assert row[missing_field] is None
    assert row.classification_missing is True


@pytest.mark.parametrize(
    "field,different_value",
    [("product_category", "Technology"), ("product_subcategory", "Tables")],
)
def test_product_rejects_classification_conflicts(spark, field, different_value):
    with pytest.raises(DimensionQualityError, match=field):
        build_product_dimension(
            raw_products(spark, product(), product(**{field: different_value}))
        ).collect()


@pytest.mark.parametrize(
    "invalid_price",
    ["not-a-number", "-0.01", "1.0000000001", "10000000000000000000", "1e2"],
)
def test_product_rejects_invalid_nonblank_prices(spark, invalid_price):
    with pytest.raises(DimensionQualityError, match="price_per_product"):
        build_product_dimension(
            raw_products(spark, product(price_per_product=invalid_price))
        ).collect()


def test_product_invalid_price_cannot_be_hidden_by_valid_duplicate(spark):
    with pytest.raises(DimensionQualityError, match="price_per_product"):
        build_product_dimension(
            raw_products(spark, product(), product(price_per_product="bad"))
        ).collect()


@pytest.mark.parametrize("valid_price", ["0", "9999999999999999999.999999999"])
def test_product_exact_decimal_boundaries(spark, valid_price):
    row = build_product_dimension(
        raw_products(spark, product(price_per_product=valid_price))
    ).first()
    assert row.price_per_product == Decimal(valid_price)


@pytest.mark.parametrize("invalid_id", [None, "", " \t "])
def test_product_rejects_missing_id(spark, invalid_id):
    with pytest.raises(DimensionQualityError, match="product_id"):
        build_product_dimension(
            raw_products(spark, product(product_id=invalid_id))
        ).collect()


def test_product_rejects_empty_snapshot(spark):
    with pytest.raises(DimensionQualityError, match="empty"):
        build_product_dimension(raw_products(spark)).collect()


def test_product_rejects_missing_required_column(spark):
    raw = raw_products(spark, product()).drop("product_category")
    with pytest.raises(DimensionQualityError, match="product_category"):
        build_product_dimension(raw).collect()


def test_product_resolution_is_independent_of_input_order(spark):
    records = [
        product(product_name="Other Chair"),
        product(product_name=None),
        product(),
    ]
    forward = build_product_dimension(raw_products(spark, *records)).first()
    backward = build_product_dimension(raw_products(spark, *reversed(records))).first()
    assert forward == backward
    assert forward.product_name is None
    assert forward.product_name_conflict is True
    assert forward.source_record_count == 3


def test_product_ids_are_case_sensitive_and_independent(spark):
    rows = build_product_dimension(
        raw_products(
            spark,
            product(),
            product(product_id="p-1", price_per_product="9"),
            product(product_id=" P-1 "),
        )
    ).collect()
    by_id = {row.product_id: row for row in rows}
    assert len(rows) == 2
    assert by_id["P-1"].source_record_count == 2
    assert by_id["p-1"].source_record_count == 1
    assert by_id["p-1"].price_per_product == Decimal("9")
