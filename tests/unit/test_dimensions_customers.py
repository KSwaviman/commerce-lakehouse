"""Executable customer-dimension acceptance rules using synthetic inputs."""

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

from commerce_lakehouse.dimensions import (
    DimensionQualityError,
    build_customer_dimension,
)
from commerce_lakehouse.schemas import CUSTOMERS

pytestmark = pytest.mark.unit

EXPECTED_COLUMNS = [
    "customer_id",
    "customer_name",
    "segment",
    "country",
    "city",
    "state",
    "postal_code",
    "region",
    "customer_name_missing",
    "customer_country_missing",
]


def customer(**overrides):
    """Return a fictional source record; override only fields under test."""
    return {
        "customer_id": "C-1",
        "customer_name": "Example Customer",
        "email": "example@example.invalid",
        "phone": "0000000000",
        "address": "Example address",
        "segment": "Consumer",
        "country": "Example Country",
        "city": "Example City",
        "state": "Example State",
        "postal_code": "01234",
        "region": "West",
        **overrides,
    }


def raw_customers(spark, *records):
    schema = StructType(
        [StructField(column, StringType(), True) for column in CUSTOMERS.bronze_columns]
    )
    return spark.createDataFrame(list(records), schema)


def test_customer_exact_schema_and_privacy_projection(spark):
    raw = raw_customers(spark, customer()).withColumn("_run_id", F.lit("synthetic"))
    result = build_customer_dimension(raw)

    assert result.columns == EXPECTED_COLUMNS
    assert all(
        isinstance(result.schema[name].dataType, StringType)
        for name in EXPECTED_COLUMNS[:8]
    )
    assert all(
        isinstance(result.schema[name].dataType, BooleanType)
        for name in EXPECTED_COLUMNS[8:]
    )
    assert result.count() == 1


def test_customer_normalizes_all_projected_text(spark):
    raw = raw_customers(
        spark,
        customer(
            customer_id="  C_!1  ",
            customer_name="  Example  Customer  ",
            segment=" Consumer ",
            country=" Example Country ",
            city=" Example City ",
            state=" Example State ",
            postal_code=" 01234 ",
            region=" West ",
        ),
    )
    assert build_customer_dimension(raw).first().asDict() == {
        "customer_id": "C_!1",
        "customer_name": "Example  Customer",
        "segment": "Consumer",
        "country": "Example Country",
        "city": "Example City",
        "state": "Example State",
        "postal_code": "01234",
        "region": "West",
        "customer_name_missing": False,
        "customer_country_missing": False,
    }


@pytest.mark.parametrize(
    "name,country,expected_name,expected_country",
    [
        (None, "Country", None, "Country"),
        ("  \t ", None, None, None),
        ("Name", "  ", "Name", None),
        ("\n", "\t", None, None),
    ],
)
def test_customer_missing_flags_are_independent(
    spark, name, country, expected_name, expected_country
):
    row = build_customer_dimension(
        raw_customers(spark, customer(customer_name=name, country=country))
    ).first()
    assert row.customer_name == expected_name
    assert row.country == expected_country
    assert row.customer_name_missing is (expected_name is None)
    assert row.customer_country_missing is (expected_country is None)


def test_customer_optional_blank_fields_become_null(spark):
    row = build_customer_dimension(
        raw_customers(
            spark,
            customer(segment="", city=" ", state=None, postal_code="\t", region="\n"),
        )
    ).first()
    assert [row[name] for name in ("segment", "city", "state", "postal_code", "region")] == [
        None, None, None, None, None
    ]


@pytest.mark.parametrize("postal_code", ["01234", "1234", "A1B 2C3"])
def test_customer_postal_code_is_not_inferred_or_cast(spark, postal_code):
    row = build_customer_dimension(
        raw_customers(spark, customer(postal_code=postal_code))
    ).first()
    assert row.postal_code == postal_code


def test_customer_equal_names_do_not_merge_distinct_keys(spark):
    raw = raw_customers(
        spark, customer(customer_id="C-1"), customer(customer_id="c-1")
    )
    assert {row.customer_id for row in build_customer_dimension(raw).collect()} == {
        "C-1", "c-1"
    }


@pytest.mark.parametrize("invalid_id", [None, "", " \t "])
def test_customer_rejects_missing_id(spark, invalid_id):
    with pytest.raises(DimensionQualityError, match="customer_id"):
        build_customer_dimension(
            raw_customers(spark, customer(customer_id=invalid_id))
        ).collect()


@pytest.mark.parametrize("second_id", ["C-1", " C-1 "])
def test_customer_rejects_duplicate_normalized_id(spark, second_id):
    with pytest.raises(DimensionQualityError, match="customer_id"):
        build_customer_dimension(
            raw_customers(spark, customer(), customer(customer_id=second_id))
        ).collect()


def test_customer_rejects_empty_snapshot(spark):
    with pytest.raises(DimensionQualityError, match="empty"):
        build_customer_dimension(raw_customers(spark)).collect()


def test_customer_rejects_missing_required_column(spark):
    raw = raw_customers(spark, customer()).drop("customer_name")
    with pytest.raises(DimensionQualityError, match="customer_name"):
        build_customer_dimension(raw).collect()
