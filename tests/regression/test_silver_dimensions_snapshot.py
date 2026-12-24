"""Private snapshot reconciliation for product dimension and join cardinality.

The product oracle uses Python CSV/Decimal rather than production Spark
transformations. Source records and customer identities are never published.
Customer Excel reconciliation belongs to the native Databricks integration.
"""

import csv
import os
from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from commerce_lakehouse.dimensions import build_product_dimension
from commerce_lakehouse.ingestion import read_bronze
from commerce_lakehouse.schemas import ORDERS, PRODUCTS

pytestmark = pytest.mark.regression
RUN_AT = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(scope="module")
def source_root():
    root = os.environ.get("COMMERCE_SOURCE_ROOT")
    if not root:
        pytest.skip("Set COMMERCE_SOURCE_ROOT for private source regression")
    return Path(root)


@pytest.fixture(scope="module")
def product_dimension(spark, source_root):
    raw = read_bronze(
        spark,
        PRODUCTS,
        source_root / PRODUCTS.filename,
        run_id="silver-regression",
        ingested_at=RUN_AT,
    )
    return build_product_dimension(raw)


def _product_oracle(path: Path) -> dict:
    """Independently resolve every product attribute with Python sets."""
    groups = defaultdict(list)
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for record in csv.DictReader(stream):
            values = {
                target: (record[source] or "").strip() or None
                for source, target in PRODUCTS.fields
            }
            price = values["price_per_product"]
            values["price_per_product"] = Decimal(price) if price is not None else None
            groups[values["product_id"]].append(values)

    expected = {}
    for key, records in groups.items():
        resolved = {"product_id": key, "source_record_count": len(records)}
        conflicts = {}
        for field in PRODUCTS.bronze_columns[1:]:
            known = {record[field] for record in records if record[field] is not None}
            resolved[field] = next(iter(known)) if len(known) == 1 else None
            conflicts[field] = len(known) > 1
        if conflicts["product_category"] or conflicts["product_subcategory"]:
            pytest.fail("Independent source oracle found conflicting classification")
        resolved.update(
            product_name_conflict=conflicts["product_name"],
            product_state_conflict=conflicts["product_state"],
            price_conflict=conflicts["price_per_product"],
            classification_missing=(
                resolved["product_category"] is None
                or resolved["product_subcategory"] is None
            ),
        )
        expected[key] = resolved
    return expected


def test_product_dimension_preserves_grain_and_source_multiplicity(product_dimension):
    counts = product_dimension.agg(
        F.count("*").alias("rows"),
        F.countDistinct("product_id").alias("unique_ids"),
        F.sum("source_record_count").alias("source_rows"),
        F.sum(F.when(F.col("source_record_count") > 1, 1).otherwise(0)).alias(
            "duplicate_groups"
        ),
    ).first()
    assert tuple(counts) == (1818, 1818, 1851, 33)


def test_product_dimension_matches_independent_source_oracle(product_dimension, source_root):
    expected = _product_oracle(source_root / PRODUCTS.filename)
    actual = {row.product_id: row.asDict() for row in product_dimension.collect()}
    matched = actual == expected
    assert matched, "Product dimension differs from the independent source oracle"


def test_product_dimension_prevents_order_join_fanout(spark, source_root, product_dimension):
    raw_orders = read_bronze(
        spark,
        ORDERS,
        source_root / ORDERS.filename,
        run_id="silver-regression",
        ingested_at=RUN_AT,
    )
    # A cardinality proof, not the implementation of the future fact table.
    products = product_dimension.select(
        F.col("product_id").alias("_matched_product_id")
    )
    joined = raw_orders.join(
        products,
        F.trim(raw_orders.product_id) == products._matched_product_id,
        "left",
    )
    unmatched = F.col("_matched_product_id").isNull()
    profit = F.col("profit").cast("decimal(20,2)")
    stats = joined.agg(
        F.count("*").alias("lines"),
        F.sum(profit).alias("profit"),
        F.sum(F.when(unmatched, 1).otherwise(0)).alias("unmatched_lines"),
        F.countDistinct(F.when(unmatched, F.col("product_id"))).alias("unmatched_ids"),
        F.sum(F.when(unmatched, profit)).alias("unmatched_profit"),
    ).first()
    assert tuple(stats) == (9994, Decimal("278417.03"), 204, 44, Decimal("1999.23"))
