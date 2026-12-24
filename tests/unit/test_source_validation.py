"""Additional structural validation and reader hardening tests."""

import csv
import json
from datetime import UTC, datetime

import pytest

from commerce_lakehouse import source_validation
from commerce_lakehouse.exceptions import (
    EmptySourceError,
    SourceParseError,
    SourceSchemaError,
)
from commerce_lakehouse.ingestion import IngestionMetadata, read_bronze
from commerce_lakehouse.schemas import ORDERS, PRODUCTS
from commerce_lakehouse.source_validation import validate_csv, validate_json

pytestmark = pytest.mark.unit

PRODUCT = ("P-01", "Technology", "Accessories", "Example product", "State", "10.25")
ORDER = dict.fromkeys(ORDERS.source_columns, "example")
NOW = datetime(2026, 1, 1, tzinfo=UTC)


def _write_csv(path, header, rows):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


@pytest.mark.parametrize(
    "row", [PRODUCT[:-1], (*PRODUCT, "extra")], ids=["short-record", "long-record"]
)
def test_csv_rejects_ragged_records(tmp_path, row):
    path = tmp_path / PRODUCTS.filename
    _write_csv(path, PRODUCTS.source_columns, [row])
    with pytest.raises(SourceSchemaError, match="record 1"):
        validate_csv(path, PRODUCTS)


def test_csv_rejects_duplicate_header(tmp_path):
    path = tmp_path / PRODUCTS.filename
    header = (*PRODUCTS.source_columns[:-1], "Product ID")
    _write_csv(path, header, [PRODUCT])
    with pytest.raises(SourceSchemaError, match="duplicate_count=1"):
        validate_csv(path, PRODUCTS)


def test_csv_rejects_unterminated_quote(tmp_path):
    path = tmp_path / PRODUCTS.filename
    path.write_text(
        ",".join(PRODUCTS.source_columns) + '\nP-01,Technology,"unterminated',
        encoding="utf-8",
    )
    with pytest.raises(SourceParseError):
        validate_csv(path, PRODUCTS)


def test_csv_rejects_empty_file(tmp_path):
    path = tmp_path / PRODUCTS.filename
    path.touch()
    with pytest.raises(EmptySourceError):
        validate_csv(path, PRODUCTS)


def test_csv_rejects_invalid_utf8(tmp_path):
    path = tmp_path / PRODUCTS.filename
    path.write_bytes(b"\xff")
    with pytest.raises(SourceParseError):
        validate_csv(path, PRODUCTS)


def test_csv_reader_accepts_reordered_header(spark, tmp_path):
    path = tmp_path / PRODUCTS.filename
    _write_csv(path, reversed(PRODUCTS.source_columns), [tuple(reversed(PRODUCT))])
    row = read_bronze(
        spark, PRODUCTS, path, run_id="run", ingested_at=NOW
    ).first()
    assert row.product_id == PRODUCT[0]
    assert row.product_name == PRODUCT[3]
    assert row.price_per_product == PRODUCT[5]


def test_csv_reader_preserves_multiline_value_and_whitespace(spark, tmp_path):
    path = tmp_path / PRODUCTS.filename
    values = (*PRODUCT[:3], '  First line\nSecond, "quoted" line  ', *PRODUCT[4:])
    _write_csv(path, PRODUCTS.source_columns, [values])
    frame = read_bronze(spark, PRODUCTS, path, run_id="run", ingested_at=NOW)
    assert frame.count() == 1
    assert frame.first().product_name == values[3]


@pytest.mark.parametrize("payload", ["[]", ""], ids=["empty-array", "empty-file"])
def test_json_rejects_empty_sources(tmp_path, payload):
    path = tmp_path / ORDERS.filename
    path.write_text(payload, encoding="utf-8")
    with pytest.raises(EmptySourceError):
        validate_json(path, ORDERS)


def test_json_rejects_duplicate_key(tmp_path):
    path = tmp_path / ORDERS.filename
    body = json.dumps(ORDER)
    path.write_text("[" + body[:-1] + ', "Row ID": "duplicate"}]', encoding="utf-8")
    with pytest.raises(SourceSchemaError, match="duplicate field"):
        validate_json(path, ORDERS)


@pytest.mark.parametrize(
    "bad_value",
    [[], {"value": "nested"}, True],
    ids=["array", "object", "boolean"],
)
def test_json_rejects_incompatible_value_types(tmp_path, bad_value):
    path = tmp_path / ORDERS.filename
    path.write_text(json.dumps([{**ORDER, "Profit": bad_value}]), encoding="utf-8")
    with pytest.raises(SourceSchemaError):
        validate_json(path, ORDERS)


@pytest.mark.parametrize("token", ["NaN", "Infinity", "-Infinity"])
def test_json_rejects_nonstandard_numeric_constants(tmp_path, token):
    path = tmp_path / ORDERS.filename
    body = json.dumps({**ORDER, "Profit": "TOKEN"}).replace('"TOKEN"', token)
    path.write_text("[" + body + "]", encoding="utf-8")
    with pytest.raises(SourceParseError, match="non-finite"):
        validate_json(path, ORDERS)


def test_json_rejects_non_object_record(tmp_path):
    path = tmp_path / ORDERS.filename
    path.write_text(json.dumps([ORDER, "not an object"]), encoding="utf-8")
    with pytest.raises(SourceParseError, match="record 2"):
        validate_json(path, ORDERS)


def test_json_rejects_oversized_snapshot(tmp_path, monkeypatch):
    path = tmp_path / ORDERS.filename
    path.write_text(json.dumps([ORDER]), encoding="utf-8")
    monkeypatch.setattr(source_validation, "MAX_JSON_BYTES", 16)
    with pytest.raises(SourceParseError, match="snapshot validation limit"):
        validate_json(path, ORDERS)


def test_json_reader_maps_records_with_different_field_order(spark, tmp_path):
    path = tmp_path / ORDERS.filename
    first = {**ORDER, "Row ID": 1, "Profit": -2.5}
    second = dict(reversed(list({**ORDER, "Row ID": 2, "Profit": 3}.items())))
    path.write_text(json.dumps([first, second]), encoding="utf-8")
    result = read_bronze(spark, ORDERS, path, run_id="run", ingested_at=NOW)
    assert [(row.row_id, row.profit) for row in result.orderBy("row_id").collect()] == [
        ("1", "-2.5"),
        ("2", "3"),
    ]


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"source_sha256": "not-a-hash"}, "SHA-256"),
        ({"run_id": " "}, "must not be blank"),
        ({"source_file": ""}, "must not be blank"),
        ({"ingested_at": datetime(2026, 1, 1)}, "timezone-aware"),
    ],
    ids=["bad-sha256", "blank-run", "blank-filename", "naive-timestamp"],
)
def test_metadata_rejects_invalid_lineage(changes, message):
    valid = {
        "source_file": "Products.csv",
        "source_sha256": "a" * 64,
        "run_id": "run",
        "ingested_at": NOW,
    }
    with pytest.raises(ValueError, match=message):
        IngestionMetadata(**{**valid, **changes})
