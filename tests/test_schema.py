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


def test_processed_at_is_exactly_timestamp_type_on_every_table(con):
    # Exact match, not startswith: now() is TIMESTAMP WITH TIME ZONE, which
    # also starts with "TIMESTAMP" and would silently pass a looser check.
    for table in ("silver.orders", "silver.orders_quarantine"):
        types = _column_types(con, table)
        assert types["_processed_at"].upper() == "TIMESTAMP", (table, types["_processed_at"])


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


def test_processed_at_present_and_not_in_the_future(con):
    for table in ("silver.orders", "silver.orders_quarantine"):
        n = con.execute(
            f"SELECT count(*) FROM {table} WHERE _processed_at IS NULL OR _processed_at > now()"
        ).fetchone()[0]
        assert n == 0


def test_processed_at_is_not_before_ingested_at(con):
    for table in ("silver.orders", "silver.orders_quarantine"):
        n = con.execute(
            f"SELECT count(*) FROM {table} WHERE _processed_at < _ingested_at"
        ).fetchone()[0]
        assert n == 0


def test_no_leftover_staging_tables_in_silver_schema(con):
    tables = {
        r[0]
        for r in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'silver'"
        ).fetchall()
    }
    assert tables == {"orders", "orders_quarantine"}
