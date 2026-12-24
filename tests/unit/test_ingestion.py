"""Behavior-based RED tests for source parsing and Bronze normalization.

All source rows below are synthetic. No original customer data is included.
The 22 collected cases are intended to fail until ingestion is implemented.
"""

import csv
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType
from pyspark.testing.utils import assertDataFrameEqual, assertSchemaEqual

from commerce_lakehouse.exceptions import (
    EmptySourceError,
    SourceFileError,
    SourceParseError,
    SourceSchemaError,
)
from commerce_lakehouse.ingestion import (
    IngestionMetadata,
    normalize_source_frame,
    read_bronze,
)
from commerce_lakehouse.schemas import CUSTOMERS, METADATA_COLUMNS, ORDERS, PRODUCTS

pytestmark = pytest.mark.unit

RUN_ID = "test-run-001"
INGESTED_AT = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
DUMMY_SHA256 = "a" * 64

CUSTOMER_ROW = (
    "C-001", "Example Customer", "customer@example.invalid", "0000000000",
    "Example address", "Consumer", "United States", "Example City",
    "Example State", "01234", "East",
)
PRODUCT_ROW = (
    "P-001", "Technology", "Accessories", "Example product", "Example State", "12.345",
)
ORDER_ROW = (
    "1", "O-001", "3/12/2020", "5/12/2020", "Standard Class", "C-001",
    "P-001", "2", "24.69", "0.10", "-1.25",
)


def _metadata(contract) -> IngestionMetadata:
    return IngestionMetadata(
        source_file=contract.filename,
        source_sha256=DUMMY_SHA256,
        run_id=RUN_ID,
        ingested_at=INGESTED_AT,
    )


def _string_frame(spark, columns, values):
    schema = StructType([StructField(name, StringType(), True) for name in columns])
    return spark.createDataFrame([tuple(values)], schema)


def _run_reader(spark: SparkSession, contract, path: Path):
    return read_bronze(
        spark, contract, path, run_id=RUN_ID, ingested_at=INGESTED_AT
    )


def _write_products(path: Path, rows, headers=PRODUCTS.source_columns):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(headers)
        writer.writerows(rows)


def _order_object(**changes):
    result = dict(zip(ORDERS.source_columns, ORDER_ROW, strict=True))
    result.update(changes)
    return result


def _write_orders(path: Path, records):
    path.write_text(json.dumps(records, indent=2), encoding="utf-8")


@pytest.mark.parametrize(
    ("contract", "values"),
    [(CUSTOMERS, CUSTOMER_ROW), (PRODUCTS, PRODUCT_ROW), (ORDERS, ORDER_ROW)],
    ids=["customers", "products", "orders"],
)
def test_normalization_preserves_values_and_lineage(spark, contract, values):
    source = _string_frame(spark, contract.source_columns, values)
    actual = normalize_source_frame(source, contract, _metadata(contract))

    expected = spark.createDataFrame(
        [tuple(values) + (contract.filename, DUMMY_SHA256, RUN_ID, INGESTED_AT)],
        [*contract.bronze_columns, *METADATA_COLUMNS],
    )
    assertSchemaEqual(actual.schema, expected.schema, ignoreNullable=True)
    assertDataFrameEqual(actual, expected, ignoreNullable=True)


def test_normalization_preserves_null_and_whitespace(spark):
    values = list(CUSTOMER_ROW)
    values[1] = None
    values[3] = "  0000000000  "
    source = _string_frame(spark, CUSTOMERS.source_columns, values)

    row = normalize_source_frame(source, CUSTOMERS, _metadata(CUSTOMERS)).first()

    assert row.customer_name is None
    assert row.phone == "  0000000000  "


def test_normalization_casts_native_numeric_cell_to_string(spark):
    fields = [
        StructField(name, LongType() if name == "Postal Code" else StringType(), True)
        for name in CUSTOMERS.source_columns
    ]
    values = list(CUSTOMER_ROW)
    values[9] = 1234
    source = spark.createDataFrame([values], StructType(fields))

    actual = normalize_source_frame(source, CUSTOMERS, _metadata(CUSTOMERS))

    assert isinstance(actual.schema["postal_code"].dataType, StringType)
    assert actual.first().postal_code == "1234"


def test_normalization_maps_reordered_columns_by_name(spark):
    source = _string_frame(
        spark, tuple(reversed(PRODUCTS.source_columns)), tuple(reversed(PRODUCT_ROW))
    )

    actual = normalize_source_frame(source, PRODUCTS, _metadata(PRODUCTS))

    assert actual.columns == [*PRODUCTS.bronze_columns, *METADATA_COLUMNS]
    assert actual.first().product_id == "P-001"
    assert actual.first().product_name == "Example product"


@pytest.mark.parametrize(
    ("columns", "values"),
    [
        (PRODUCTS.source_columns[:-1], PRODUCT_ROW[:-1]),
        (PRODUCTS.source_columns + ("Unexpected",), PRODUCT_ROW + ("x",)),
        (PRODUCTS.source_columns + ("Product ID",), PRODUCT_ROW + ("P-002",)),
        (("product id",) + PRODUCTS.source_columns[1:], PRODUCT_ROW),
    ],
    ids=["missing-field", "extra-field", "duplicate-field", "wrong-case"],
)
def test_normalization_rejects_invalid_structure(spark, columns, values):
    source = _string_frame(spark, columns, values)

    with pytest.raises(SourceSchemaError):
        normalize_source_frame(source, PRODUCTS, _metadata(PRODUCTS))


def test_normalization_rejects_empty_frame(spark):
    schema = StructType(
        [StructField(name, StringType(), True) for name in PRODUCTS.source_columns]
    )
    empty = spark.createDataFrame([], schema)

    with pytest.raises(EmptySourceError):
        normalize_source_frame(empty, PRODUCTS, _metadata(PRODUCTS))


def test_csv_preserves_quoted_delimiters_and_unicode(spark, tmp_path):
    path = tmp_path / PRODUCTS.filename
    values = list(PRODUCT_ROW)
    values[3] = 'Écran, 24" — édition spéciale'
    _write_products(path, [values])

    actual = _run_reader(spark, PRODUCTS, path)

    assert actual.count() == 1
    assert actual.first().product_name == values[3]
    assert actual.first().price_per_product == "12.345"


def test_csv_rejects_header_only(spark, tmp_path):
    path = tmp_path / PRODUCTS.filename
    _write_products(path, [])

    with pytest.raises(EmptySourceError):
        _run_reader(spark, PRODUCTS, path)


def test_csv_rejects_incorrect_header(spark, tmp_path):
    path = tmp_path / PRODUCTS.filename
    headers = ("Incorrect ID",) + PRODUCTS.source_columns[1:]
    _write_products(path, [PRODUCT_ROW], headers=headers)

    with pytest.raises(SourceSchemaError):
        _run_reader(spark, PRODUCTS, path)


def test_json_reads_multiline_array_and_preserves_signed_numeric_values(spark, tmp_path):
    path = tmp_path / ORDERS.filename
    _write_orders(
        path,
        [
            _order_object(**{"Row ID": 1, "Quantity": 2, "Profit": -1.25}),
            _order_object(**{"Row ID": 2, "Quantity": 3, "Profit": 5}),
        ],
    )

    actual = _run_reader(spark, ORDERS, path)
    observed = [(r.row_id, r.quantity, r.profit) for r in actual.orderBy("row_id").collect()]

    assert observed == [("1", "2", "-1.25"), ("2", "3", "5")]


def test_json_rejects_malformed_syntax(spark, tmp_path):
    path = tmp_path / ORDERS.filename
    path.write_text('[{"Row ID": 1', encoding="utf-8")

    with pytest.raises(SourceParseError):
        _run_reader(spark, ORDERS, path)


def test_json_rejects_object_root_instead_of_array(spark, tmp_path):
    path = tmp_path / ORDERS.filename
    _write_orders(path, _order_object())

    with pytest.raises(SourceParseError):
        _run_reader(spark, ORDERS, path)


def test_json_rejects_missing_field_even_when_another_record_has_it(spark, tmp_path):
    path = tmp_path / ORDERS.filename
    incomplete = _order_object(**{"Row ID": 2})
    del incomplete["Profit"]
    _write_orders(path, [_order_object(), incomplete])

    with pytest.raises(SourceSchemaError):
        _run_reader(spark, ORDERS, path)


def test_json_rejects_unknown_field_in_individual_record(spark, tmp_path):
    path = tmp_path / ORDERS.filename
    _write_orders(path, [_order_object(), _order_object(extra="unexpected")])

    with pytest.raises(SourceSchemaError):
        _run_reader(spark, ORDERS, path)


def test_json_accepts_explicit_null_in_raw_layer(spark, tmp_path):
    path = tmp_path / ORDERS.filename
    _write_orders(path, [_order_object(Profit=None)])

    actual = _run_reader(spark, ORDERS, path)

    assert actual.count() == 1
    assert actual.first().profit is None


def test_missing_source_file_raises_controlled_error(spark, tmp_path):
    with pytest.raises(SourceFileError):
        _run_reader(spark, PRODUCTS, tmp_path / PRODUCTS.filename)


def test_source_file_checksum_matches_bytes_and_changes_with_source(spark, tmp_path):
    path = tmp_path / PRODUCTS.filename
    _write_products(path, [PRODUCT_ROW])
    expected_first = hashlib.sha256(path.read_bytes()).hexdigest()
    first = _run_reader(spark, PRODUCTS, path).first()

    changed = (*PRODUCT_ROW[:-1], "42.99")
    _write_products(path, [changed])
    expected_second = hashlib.sha256(path.read_bytes()).hexdigest()
    second = _run_reader(spark, PRODUCTS, path).first()

    assert first._source_sha256 == expected_first
    assert second._source_sha256 == expected_second
    assert first._source_sha256 != second._source_sha256
    assert second._source_file == PRODUCTS.filename
    assert second._run_id == RUN_ID
