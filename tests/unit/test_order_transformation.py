"""Contract tests for the Bronze-to-typed-order transformation."""

from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from commerce_lakehouse.orders import OrderQualityError, normalize_order_lines
from commerce_lakehouse.schemas import ORDERS

pytestmark = pytest.mark.unit

EXPECTED_TYPES = {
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


def raw_order(**changes):
    """Construct a fictional order line, keeping cases independent of source data."""
    return {
        "row_id": "1",
        "order_id": "ORDER-1",
        "order_date": "30/12/2017",
        "ship_date": "5/1/2018",
        "ship_mode": "Standard",
        "customer_id": "C-1",
        "product_id": "P-1",
        "quantity": "2",
        "price": "12.34",
        "discount": "0.125",
        "profit": "-1.235",
        **changes,
    }


def raw_frame(spark, *records):
    schema = StructType(
        [StructField(name, StringType(), True) for name in ORDERS.bronze_columns]
    )
    return spark.createDataFrame(list(records), schema)


def test_typed_contract_and_no_metadata_or_recomputed_money(spark):
    raw = raw_frame(
        spark,
        raw_order(
            row_id=" 1 ",
            order_id=" ORDER ! 1 ",
            customer_id=" C_!1\t",
            product_id=" P_+1 ",
            ship_mode="\tStandard  Delivery ",
            price=" 12.34 ",
        ),
    ).withColumn("_source_file", F.lit("synthetic.json"))
    typed = normalize_order_lines(raw)

    assert dict(typed.dtypes) == EXPECTED_TYPES
    assert typed.columns == list(EXPECTED_TYPES)
    assert typed.first().asDict() == {
        "row_id": 1,
        "order_id": "ORDER ! 1",
        "order_date": date(2017, 12, 30),
        "ship_date": date(2018, 1, 5),
        "ship_mode": "Standard  Delivery",
        "customer_id": "C_!1",
        "product_id": "P_+1",
        "quantity": 2,
        "price": Decimal("12.34"),
        "discount": Decimal("0.125000000"),
        "profit": Decimal("-1.24"),
        "order_year": 2017,
    }


def test_dates_are_day_first_and_same_day_shipping_is_valid(spark):
    records = [
        raw_order(row_id="1", order_date="3/4/2020", ship_date="3/4/2020"),
        raw_order(row_id="2", order_date="29/02/2020", ship_date="1/3/2020"),
    ]
    rows = normalize_order_lines(raw_frame(spark, *records)).orderBy("row_id").collect()
    assert rows[0].order_date == rows[0].ship_date == date(2020, 4, 3)
    assert rows[1].order_date == date(2020, 2, 29)
    assert rows[1].ship_date == date(2020, 3, 1)


def test_repeated_order_id_does_not_remove_order_lines(spark):
    records = [raw_order(row_id="1"), raw_order(row_id="2")]
    rows = normalize_order_lines(raw_frame(spark, *records)).collect()
    assert len(rows) == 2
    assert {row.row_id for row in rows} == {1, 2}
    assert {row.order_id for row in rows} == {"ORDER-1"}


def test_profit_signed_half_up_and_line_level_rounding(spark):
    cases = [
        ("1.235", "1.24"),
        ("-1.235", "-1.24"),
        ("1.234999999", "1.23"),
        ("-1.234999999", "-1.23"),
        ("0.005", "0.01"),
        ("-0.005", "-0.01"),
        ("0", "0.00"),
        ("1.234", "1.23"),
    ]
    records = [
        raw_order(row_id=str(index), profit=source)
        for index, (source, _) in enumerate(cases, 1)
    ]
    values = [
        row.profit
        for row in normalize_order_lines(raw_frame(spark, *records))
        .orderBy("row_id")
        .collect()
    ]
    assert values == [Decimal(expected) for _, expected in cases]


def test_numeric_boundaries_and_zero_values_are_valid(spark):
    records = [
        raw_order(row_id="1", quantity="1", price="0", discount="0", profit="0"),
        raw_order(
            row_id="9223372036854775807",
            quantity="2147483647",
            price="999999999999999999.99",
            discount="1",
            profit="-999999999999999999.99",
        ),
    ]
    rows = normalize_order_lines(raw_frame(spark, *records)).orderBy("row_id").collect()
    assert (rows[0].price, rows[0].discount, rows[0].profit) == (0, 0, 0)
    assert (rows[1].row_id, rows[1].quantity) == (9223372036854775807, 2147483647)
    assert rows[1].price == Decimal("999999999999999999.99")
    assert rows[1].discount == Decimal(1)
    assert rows[1].profit == Decimal("-999999999999999999.99")


@pytest.mark.parametrize("field", ORDERS.bronze_columns)
def test_each_required_order_field_rejects_null(spark, field):
    with pytest.raises(OrderQualityError, match=field):
        normalize_order_lines(raw_frame(spark, raw_order(**{field: None}))).collect()


@pytest.mark.parametrize(
    ("field", "invalid"),
    [
        ("order_id", " \t "),
        ("customer_id", ""),
        ("product_id", "\n"),
        ("ship_mode", " "),
        ("row_id", "0"),
        ("row_id", "-7"),
        ("row_id", "1.0"),
        ("row_id", "9223372036854775808"),
        ("quantity", "0"),
        ("quantity", "-2"),
        ("quantity", "1.5"),
        ("quantity", "2147483648"),
        ("order_date", "31/4/2021"),
        ("order_date", "29/2/2019"),
        ("order_date", "2017-12-30"),
        ("order_date", "30/12/17"),
        ("ship_date", "31/2/2018"),
        ("ship_date", "12/30/2017"),
        ("price", "-0.01"),
        ("price", "1.001"),
        ("price", "1000000000000000000.00"),
        ("price", "1e2"),
        ("discount", "-0.000000001"),
        ("discount", "1.000000001"),
        ("discount", "0.1234567891"),
        ("discount", "50%"),
        ("profit", "NaN"),
        ("profit", "Infinity"),
        ("profit", "0.1234567891"),
        ("profit", "999999999999999999.995"),
        ("profit", "-999999999999999999.995"),
        ("profit", "10000000000000000000"),
    ],
)
def test_invalid_order_field_fails_closed(spark, field, invalid):
    with pytest.raises(OrderQualityError, match=field):
        normalize_order_lines(raw_frame(spark, raw_order(**{field: invalid}))).collect()


def test_ship_date_cannot_precede_order_date(spark):
    raw = raw_frame(spark, raw_order(ship_date="29/12/2017"))
    with pytest.raises(OrderQualityError, match="ship_date"):
        normalize_order_lines(raw).collect()


def test_duplicate_ids_are_detected_after_numeric_normalization(spark):
    raw = raw_frame(spark, raw_order(row_id="01"), raw_order(row_id="1"))
    with pytest.raises(OrderQualityError, match="row_id"):
        normalize_order_lines(raw).collect()


def test_invalid_order_line_among_good_rows_is_not_silently_removed(spark):
    raw = raw_frame(spark, raw_order(), raw_order(row_id="2", profit="invalid"))
    with pytest.raises(OrderQualityError, match="profit"):
        normalize_order_lines(raw).collect()


def test_empty_order_snapshot_is_rejected(spark):
    with pytest.raises(OrderQualityError, match="empty"):
        normalize_order_lines(raw_frame(spark)).collect()


def test_missing_required_column_is_reported(spark):
    raw = raw_frame(spark, raw_order()).drop("quantity")
    with pytest.raises(OrderQualityError, match="quantity"):
        normalize_order_lines(raw).collect()


def test_wrong_bronze_type_is_rejected(spark):
    raw = raw_frame(spark, raw_order()).withColumn("profit", F.col("profit").cast("double"))
    with pytest.raises(OrderQualityError, match="profit"):
        normalize_order_lines(raw).collect()
