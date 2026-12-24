"""Configuration and source contract tests that should pass in the RED increment."""

from pathlib import Path

import pytest

from commerce_lakehouse.config import PipelineConfig
from commerce_lakehouse.schemas import CUSTOMERS, ORDERS, PRODUCTS, SOURCE_CONTRACTS

pytestmark = pytest.mark.unit


def test_default_catalog_and_volume_path():
    config = PipelineConfig()
    assert config.catalog == "commerce"
    assert config.source_root is not None
    assert config.source_root.parts[-4:] == (
        "Volumes",
        "commerce",
        "landing",
        "source_files",
    )


def test_catalog_specific_default_volume():
    config = PipelineConfig(catalog="workspace")
    assert config.source_root is not None
    assert config.source_root.parts[-3:] == ("workspace", "landing", "source_files")


def test_local_source_path_is_configurable(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("COMMERCE_SOURCE_ROOT", str(tmp_path))
    monkeypatch.setenv("COMMERCE_CATALOG", "workspace")
    config = PipelineConfig.from_env()
    assert config.source_path(CUSTOMERS) == tmp_path / "Customer.xlsx"
    assert config.source_path(PRODUCTS) == tmp_path / "Products.csv"
    assert config.source_path(ORDERS) == tmp_path / "Orders.json"
    assert config.catalog == "workspace"


def test_fully_qualified_table():
    config = PipelineConfig(catalog="workspace")
    assert config.table("bronze", "raw_orders") == "workspace.bronze.raw_orders"


@pytest.mark.parametrize("catalog", ["commerce-dev", "commerce; DROP TABLE x", ""])
def test_reject_invalid_catalog_identifier(catalog):
    with pytest.raises(ValueError, match="Invalid catalog"):
        PipelineConfig(catalog=catalog)


def test_reject_unknown_schema():
    with pytest.raises(ValueError, match="Unknown schema"):
        PipelineConfig().table("other", "raw_orders")


def test_reject_invalid_table_identifier():
    with pytest.raises(ValueError, match="Invalid table"):
        PipelineConfig().table("bronze", "raw.orders")


@pytest.mark.parametrize(
    ("contract", "expected_fields", "expected_table"),
    [
        (CUSTOMERS, 11, "raw_customers"),
        (PRODUCTS, 6, "raw_products"),
        (ORDERS, 11, "raw_orders"),
    ],
)
def test_source_contract_column_counts_and_unique_mappings(
    contract, expected_fields, expected_table
):
    assert len(contract.source_columns) == expected_fields
    assert len(set(contract.source_columns)) == expected_fields
    assert len(set(contract.bronze_columns)) == expected_fields
    assert contract.bronze_table == expected_table


def test_contract_registry_contains_three_distinct_files():
    assert {contract.filename for contract in SOURCE_CONTRACTS} == {
        "Customer.xlsx",
        "Products.csv",
        "Orders.json",
    }
