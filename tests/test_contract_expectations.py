"""Each test asserts one bronze.data_contracts expectation actually holds on
the silver.orders / silver.orders_quarantine output — not just that the
pipeline ran.
"""

from pipelines import silver_orders

KNOWN_REJECT_REASONS = {
    "order_id is null",
    "duplicate order_id (kept row with most recent order_purchase_timestamp)",
    "customer_id is null",
    "price is null",
    "price is not positive",
    "order_purchase_timestamp is in the future",
}


def test_pipeline_rule_columns_match_contract_exactly(con):
    contract_cols = {
        r[0]
        for r in con.execute(
            "SELECT column_name FROM bronze.data_contracts WHERE dataset = 'orders'"
        ).fetchall()
    }
    code_cols = set(silver_orders.FIX_EXPRESSIONS) | set(silver_orders.REJECT_RULES)
    assert code_cols == contract_cols


# order_id: not null and unique -> quarantine

def test_order_id_not_null_in_silver(con):
    n = con.execute("SELECT count(*) FROM silver.orders WHERE order_id IS NULL").fetchone()[0]
    assert n == 0


def test_order_id_unique_in_silver(con):
    total, distinct = con.execute(
        "SELECT count(*), count(DISTINCT order_id) FROM silver.orders"
    ).fetchone()
    assert total == distinct


def test_duplicate_order_ids_resolve_to_at_most_one_silver_row(con):
    dup_ids = [
        r[0]
        for r in con.execute(
            "SELECT order_id FROM bronze.orders GROUP BY order_id HAVING count(*) > 1"
        ).fetchall()
    ]
    assert dup_ids, "expected duplicate order_id rows in the fixture data"
    for order_id in dup_ids:
        n = con.execute(
            "SELECT count(*) FROM silver.orders WHERE order_id = ?", [order_id]
        ).fetchone()[0]
        assert n <= 1


def test_duplicate_order_id_losers_are_quarantined_with_reason(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders_quarantine "
        "WHERE reject_reason LIKE '%duplicate order_id%'"
    ).fetchone()[0]
    assert n > 0


# customer_id: not null -> quarantine

def test_customer_id_not_null_in_silver(con):
    n = con.execute("SELECT count(*) FROM silver.orders WHERE customer_id IS NULL").fetchone()[0]
    assert n == 0


def test_orphan_orders_are_quarantined(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders_quarantine WHERE reject_reason LIKE '%customer_id is null%'"
    ).fetchone()[0]
    bronze_orphans = con.execute(
        "SELECT count(*) FROM bronze.orders WHERE customer_id IS NULL"
    ).fetchone()[0]
    assert n == bronze_orphans


# price: not null and > 0 -> quarantine

def test_price_not_null_and_positive_in_silver(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders WHERE price IS NULL OR price <= 0"
    ).fetchone()[0]
    assert n == 0


# freight_value: >= 0 -> drop (silently excluded from both silver and quarantine)

def test_freight_value_non_negative_in_silver(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders WHERE freight_value IS NULL OR freight_value < 0"
    ).fetchone()[0]
    assert n == 0


def test_no_rows_unaccounted_for(con):
    source = con.execute("SELECT count(*) FROM bronze.orders").fetchone()[0]
    silver = con.execute("SELECT count(*) FROM silver.orders").fetchone()[0]
    quarantine = con.execute("SELECT count(*) FROM silver.orders_quarantine").fetchone()[0]
    dropped = con.execute(
        "SELECT count(*) FROM bronze.orders WHERE freight_value IS NULL OR freight_value < 0"
    ).fetchone()[0]
    assert silver + quarantine + dropped == source


# payment_installments: between 1 and 24 -> fix (0 means unknown, default to 1)

def test_payment_installments_between_1_and_24_in_silver(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders "
        "WHERE payment_installments < 1 OR payment_installments > 24"
    ).fetchone()[0]
    assert n == 0


def test_payment_installments_zero_is_fixed_to_one(con):
    rows = con.execute(
        "SELECT s.payment_installments FROM bronze.orders b "
        "JOIN silver.orders s USING (order_id) WHERE b.payment_installments = 0"
    ).fetchall()
    assert rows, "expected at least one bronze row with payment_installments = 0"
    assert all(value == 1 for (value,) in rows)


# order_purchase_timestamp: not in the future -> quarantine

def test_order_purchase_timestamp_not_in_future_in_silver(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders WHERE order_purchase_timestamp > now()"
    ).fetchone()[0]
    assert n == 0


# order_status: lowercase one of delivered/shipped/canceled/processing/invoiced -> fix

def test_order_status_is_lowercase_and_in_enum_in_silver(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders WHERE order_status != lower(order_status) "
        "OR order_status NOT IN ('delivered', 'shipped', 'canceled', 'processing', 'invoiced')"
    ).fetchone()[0]
    assert n == 0


# customer_state: uppercase 2-letter UF -> fix

def test_customer_state_is_uppercase_two_letters_in_silver(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders "
        "WHERE customer_state != upper(customer_state) OR length(customer_state) != 2"
    ).fetchone()[0]
    assert n == 0


# product_category: not null -> fix (empty means uncategorized)

def test_product_category_not_null_in_silver(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders "
        "WHERE product_category IS NULL OR trim(product_category) = ''"
    ).fetchone()[0]
    assert n == 0


def test_empty_product_category_is_fixed_to_uncategorized(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders WHERE product_category = 'uncategorized'"
    ).fetchone()[0]
    assert n > 0


# quarantine bookkeeping

def test_every_quarantined_row_has_a_reject_reason(con):
    n = con.execute(
        "SELECT count(*) FROM silver.orders_quarantine "
        "WHERE reject_reason IS NULL OR trim(reject_reason) = ''"
    ).fetchone()[0]
    assert n == 0


def test_reject_reasons_match_known_contract_violations(con):
    rows = con.execute("SELECT DISTINCT reject_reason FROM silver.orders_quarantine").fetchall()
    for (reason,) in rows:
        parts = {p.strip() for p in reason.split(";")}
        assert parts <= KNOWN_REJECT_REASONS, f"unexpected reject reason: {reason!r}"
