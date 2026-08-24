TIMESTAMP_COLUMNS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]

DECIMAL_COLUMNS = ["price", "freight_value"]


def _column_types(con, table):
    return {row[1]: row[2] for row in con.execute(f"PRAGMA table_info('{table}')").fetchall()}


def test_timestamp_columns_are_cast_to_timestamp(con):
    types = _column_types(con, "silver.orders")
    for column in TIMESTAMP_COLUMNS:
        assert types[column].upper().startswith("TIMESTAMP"), (column, types[column])


def test_price_and_freight_value_are_decimal_10_2(con):
    types = _column_types(con, "silver.orders")
    for column in DECIMAL_COLUMNS:
        assert types[column].upper() == "DECIMAL(10,2)", (column, types[column])


def test_ingested_at_and_source_file_present_on_every_row(con):
    for table in ("silver.orders", "silver.orders_quarantine"):
        n = con.execute(
            f"SELECT count(*) FROM {table} WHERE _ingested_at IS NULL OR _source_file IS NULL"
        ).fetchone()[0]
        assert n == 0

        sources = con.execute(f"SELECT DISTINCT _source_file FROM {table}").fetchall()
        assert sources == [("data/landing/orders.parquet",)]


def test_no_leftover_staging_tables_in_silver_schema(con):
    tables = {
        r[0]
        for r in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'silver'"
        ).fetchall()
    }
    assert tables == {"orders", "orders_quarantine"}
