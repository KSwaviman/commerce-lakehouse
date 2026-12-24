"""Explicit source-to-Bronze contracts for the three authorized input files."""

from dataclasses import dataclass
from enum import StrEnum


class SourceFormat(StrEnum):
    EXCEL = "excel"
    CSV = "csv"
    JSON = "json"


@dataclass(frozen=True, slots=True)
class SourceContract:
    """A source file contract with an ordered, one-to-one column mapping."""

    filename: str
    format: SourceFormat
    bronze_table: str
    fields: tuple[tuple[str, str], ...]
    worksheet: str | None = None

    @property
    def source_columns(self) -> tuple[str, ...]:
        return tuple(source for source, _ in self.fields)

    @property
    def bronze_columns(self) -> tuple[str, ...]:
        return tuple(target for _, target in self.fields)


CUSTOMERS = SourceContract(
    filename="Customer.xlsx",
    format=SourceFormat.EXCEL,
    bronze_table="raw_customers",
    worksheet="Worksheet",
    fields=(
        ("Customer ID", "customer_id"),
        ("Customer Name", "customer_name"),
        ("email", "email"),
        ("phone", "phone"),
        ("address", "address"),
        ("Segment", "segment"),
        ("Country", "country"),
        ("City", "city"),
        ("State", "state"),
        ("Postal Code", "postal_code"),
        ("Region", "region"),
    ),
)

PRODUCTS = SourceContract(
    filename="Products.csv",
    format=SourceFormat.CSV,
    bronze_table="raw_products",
    fields=(
        ("Product ID", "product_id"),
        ("Category", "product_category"),
        ("Sub-Category", "product_subcategory"),
        ("Product Name", "product_name"),
        ("State", "product_state"),
        ("Price per product", "price_per_product"),
    ),
)

ORDERS = SourceContract(
    filename="Orders.json",
    format=SourceFormat.JSON,
    bronze_table="raw_orders",
    fields=(
        ("Row ID", "row_id"),
        ("Order ID", "order_id"),
        ("Order Date", "order_date"),
        ("Ship Date", "ship_date"),
        ("Ship Mode", "ship_mode"),
        ("Customer ID", "customer_id"),
        ("Product ID", "product_id"),
        ("Quantity", "quantity"),
        ("Price", "price"),
        ("Discount", "discount"),
        ("Profit", "profit"),
    ),
)

SOURCE_CONTRACTS = (CUSTOMERS, PRODUCTS, ORDERS)

METADATA_COLUMNS = (
    "_source_file",
    "_source_sha256",
    "_run_id",
    "_ingested_at",
)
