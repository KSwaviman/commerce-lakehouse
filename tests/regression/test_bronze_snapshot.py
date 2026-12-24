"""Optional regression checks against the authorized assessment snapshot.

Run explicitly with COMMERCE_SOURCE_ROOT set to the private source directory.
No original rows are embedded in this repository or printed on test failure.
"""

import csv
import json
import os
from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from commerce_lakehouse.ingestion import read_bronze
from commerce_lakehouse.schemas import ORDERS, PRODUCTS

pytestmark = pytest.mark.regression
RUN_AT = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(scope="module")
def source_root():
    root = os.environ.get("COMMERCE_SOURCE_ROOT")
    if not root:
        pytest.skip("Set COMMERCE_SOURCE_ROOT to run the private snapshot regression")
    return Path(root)


@pytest.fixture(scope="module")
def order_snapshot(spark, source_root):
    return read_bronze(
        spark,
        ORDERS,
        source_root / ORDERS.filename,
        run_id="snapshot-regression",
        ingested_at=RUN_AT,
    )


def test_products_snapshot_preserves_every_field(spark, source_root):
    path = source_root / PRODUCTS.filename
    with path.open(encoding="utf-8-sig", newline="") as stream:
        expected = Counter(
            tuple(record[column] for column in PRODUCTS.source_columns)
            for record in csv.DictReader(stream)
        )
    frame = read_bronze(
        spark, PRODUCTS, path, run_id="snapshot-regression", ingested_at=RUN_AT
    )
    actual = Counter(tuple(row) for row in frame.select(*PRODUCTS.bronze_columns).collect())
    assert actual.total() == expected.total() == 1851
    matched = actual == expected
    assert matched, "Products Bronze rows differ from source fields"


def test_orders_snapshot_preserves_every_field(order_snapshot, source_root):
    with (source_root / ORDERS.filename).open(encoding="utf-8-sig") as stream:
        records = json.load(stream, parse_int=str, parse_float=str)
    expected = Counter(tuple(record[column] for column in ORDERS.source_columns) for record in records)
    actual = Counter(
        tuple(row) for row in order_snapshot.select(*ORDERS.bronze_columns).collect()
    )
    assert actual.total() == expected.total() == 9994
    matched = actual == expected
    assert matched, "Orders Bronze rows differ from source fields"


def test_orders_snapshot_profit_control_total(order_snapshot):
    # Snapshot source profit values are already at two decimal places.
    # This is a verification calculation, not a Bronze transformation.
    total = order_snapshot.agg(F.sum(F.col("profit").cast("decimal(20,2)"))).first()[0]
    assert total == Decimal("278417.03")
