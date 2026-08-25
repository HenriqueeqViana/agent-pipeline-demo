"""Bronze-to-silver pipeline for the `orders` dataset.

Reads quality expectations from bronze.data_contracts (dataset='orders') and
applies exactly what that table says: casing/range fixes for on_violation
'fix', row rejection for 'drop' (silently discarded) and 'quarantine' (kept
in silver.orders_quarantine with a reason), and a hard stop for 'fail'.

Run:  python pipelines/silver_orders.py
"""

import duckdb

DB_PATH = "warehouse.db"
SOURCE_FILE = "data/landing/orders.parquet"
DATASET = "orders"

# column -> SQL expression that corrects the value, used when the contract's
# on_violation for that column is 'fix'.
FIX_EXPRESSIONS = {
    "payment_installments": (
        "CASE WHEN payment_installments IS NULL THEN 1 "
        "WHEN payment_installments < 1 THEN 1 "
        "WHEN payment_installments > 24 THEN 24 "
        "ELSE payment_installments END"
    ),
    "order_status": "lower(order_status)",
    "customer_state": "upper(customer_state)",
    "product_category": "COALESCE(NULLIF(TRIM(product_category), ''), 'uncategorized')",
}

# column -> [(violation predicate, reject reason), ...], evaluated on the
# typed/cast staging columns. Routed to drop/quarantine/fail based on the
# contract's on_violation for that column.
REJECT_RULES = {
    "order_id": [
        ("order_id IS NULL", "order_id is null"),
        ("_dup_rank > 1", "duplicate order_id (kept row with most recent order_purchase_timestamp)"),
    ],
    "customer_id": [
        ("customer_id IS NULL", "customer_id is null"),
    ],
    "price": [
        ("price IS NULL", "price is null"),
        ("price IS NOT NULL AND price <= 0", "price is not positive"),
    ],
    "freight_value": [
        ("freight_value IS NULL OR freight_value < 0", "freight_value is null or negative"),
    ],
    "order_purchase_timestamp": [
        (
            "order_purchase_timestamp IS NOT NULL AND order_purchase_timestamp > now()",
            "order_purchase_timestamp is in the future",
        ),
    ],
}

FINAL_COLUMNS = [
    "order_id",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "payment_type",
    "payment_installments",
    "price",
    "freight_value",
    "product_category",
    "customer_state",
    "seller_state",
    "_ingested_at",
    "_source_file",
    "_processed_at",
]


def load_contract(con):
    rows = con.execute(
        "SELECT column_name, on_violation FROM bronze.data_contracts WHERE dataset = ?",
        [DATASET],
    ).fetchall()
    contract = dict(rows)
    expected = set(FIX_EXPRESSIONS) | set(REJECT_RULES)
    missing = expected - set(contract)
    if missing:
        raise RuntimeError(f"bronze.data_contracts is missing expectations for: {sorted(missing)}")
    return contract


def fix_expr(column, on_violation):
    if on_violation != "fix":
        raise NotImplementedError(
            f"{column} contract on_violation is {on_violation!r}; "
            "this pipeline only implements 'fix' for this column"
        )
    return FIX_EXPRESSIONS[column]


def run(con):
    contract = load_contract(con)

    order_status_expr = fix_expr("order_status", contract["order_status"])
    customer_state_expr = fix_expr("customer_state", contract["customer_state"])
    product_category_expr = fix_expr("product_category", contract["product_category"])
    installments_expr = fix_expr("payment_installments", contract["payment_installments"])

    con.execute("CREATE SCHEMA IF NOT EXISTS silver")

    con.execute(f"""
        CREATE OR REPLACE TABLE silver._staging AS
        SELECT
            row_number() OVER (
                ORDER BY order_id, customer_id, order_status, order_purchase_timestamp,
                         order_approved_at, order_delivered_customer_date,
                         order_estimated_delivery_date, payment_type, payment_installments,
                         price, freight_value, product_category, customer_state, seller_state
            ) AS _row_id,
            order_id,
            customer_id,
            {order_status_expr} AS order_status,
            TRY_CAST(order_purchase_timestamp AS TIMESTAMP) AS order_purchase_timestamp,
            TRY_CAST(order_approved_at AS TIMESTAMP) AS order_approved_at,
            TRY_CAST(order_delivered_customer_date AS TIMESTAMP) AS order_delivered_customer_date,
            TRY_CAST(order_estimated_delivery_date AS TIMESTAMP) AS order_estimated_delivery_date,
            payment_type,
            {installments_expr} AS payment_installments,
            CAST(price AS DECIMAL(10,2)) AS price,
            CAST(freight_value AS DECIMAL(10,2)) AS freight_value,
            {product_category_expr} AS product_category,
            {customer_state_expr} AS customer_state,
            seller_state,
            now() AS _ingested_at,
            '{SOURCE_FILE}' AS _source_file
        FROM bronze.orders
    """)

    con.execute("""
        CREATE OR REPLACE TABLE silver._flagged AS
        SELECT
            *,
            row_number() OVER (
                PARTITION BY order_id ORDER BY order_purchase_timestamp DESC NULLS LAST, _row_id ASC
            ) AS _dup_rank
        FROM silver._staging
    """)

    drop_predicates = []
    quarantine_cases = []
    fail_rules = []
    for column, rules in REJECT_RULES.items():
        action = contract[column]
        for predicate, reason in rules:
            if action == "drop":
                drop_predicates.append(f"({predicate})")
            elif action == "quarantine":
                quarantine_cases.append(f"CASE WHEN {predicate} THEN '{reason}' END")
            elif action == "fail":
                fail_rules.append((predicate, reason))
            else:
                raise NotImplementedError(
                    f"{column} contract on_violation is {action!r}; "
                    "this pipeline only implements drop/quarantine/fail for this column"
                )

    drop_predicate_sql = " OR ".join(drop_predicates) if drop_predicates else "FALSE"
    reasons_list_sql = "[{}]".format(", ".join(quarantine_cases)) if quarantine_cases else "[]::VARCHAR[]"

    con.execute(f"""
        CREATE OR REPLACE TABLE silver._flagged AS
        SELECT
            *,
            ({drop_predicate_sql}) AS _drop_flag,
            list_filter({reasons_list_sql}, lambda x: x IS NOT NULL) AS _reasons
        FROM silver._flagged
    """)

    for predicate, reason in fail_rules:
        count = con.execute(f"SELECT count(*) FROM silver._flagged WHERE {predicate}").fetchone()[0]
        if count:
            raise RuntimeError(f"Contract violation configured to fail the pipeline: {reason} ({count} rows)")

    # _processed_at is stamped here rather than alongside _ingested_at in the
    # staging query: it marks when the row was finalized into its destination
    # table (after contract validation/routing), not when it entered staging.
    # Cast explicitly to TIMESTAMP: now() is TIMESTAMP WITH TIME ZONE, and one
    # shared value is computed so both destination tables from the same run
    # agree on it.
    passthrough_cols_sql = ", ".join(c for c in FINAL_COLUMNS if c != "_processed_at")
    processed_at = con.execute("SELECT CAST(now() AS TIMESTAMP)").fetchone()[0]

    con.execute(f"""
        CREATE OR REPLACE TABLE silver.orders AS
        SELECT {passthrough_cols_sql}, ? AS _processed_at
        FROM silver._flagged
        WHERE NOT _drop_flag AND len(_reasons) = 0
    """, [processed_at])

    con.execute(f"""
        CREATE OR REPLACE TABLE silver.orders_quarantine AS
        SELECT {passthrough_cols_sql}, ? AS _processed_at,
               array_to_string(_reasons, '; ') AS reject_reason
        FROM silver._flagged
        WHERE NOT _drop_flag AND len(_reasons) > 0
    """, [processed_at])

    con.execute("DROP TABLE silver._staging")
    con.execute("DROP TABLE silver._flagged")


def main():
    con = duckdb.connect(DB_PATH)
    try:
        run(con)
        silver_count = con.execute("SELECT count(*) FROM silver.orders").fetchone()[0]
        quarantine_count = con.execute("SELECT count(*) FROM silver.orders_quarantine").fetchone()[0]
        print(f"silver.orders: {silver_count} rows")
        print(f"silver.orders_quarantine: {quarantine_count} rows")
    finally:
        con.close()


if __name__ == "__main__":
    main()
