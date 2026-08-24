from pipelines import silver_orders


def test_running_pipeline_twice_does_not_duplicate_rows(con):
    silver_orders.run(con)
    first_silver = con.execute("SELECT count(*) FROM silver.orders").fetchone()[0]
    first_quarantine = con.execute("SELECT count(*) FROM silver.orders_quarantine").fetchone()[0]

    silver_orders.run(con)
    second_silver = con.execute("SELECT count(*) FROM silver.orders").fetchone()[0]
    second_quarantine = con.execute("SELECT count(*) FROM silver.orders_quarantine").fetchone()[0]

    assert second_silver == first_silver
    assert second_quarantine == first_quarantine


def test_no_duplicate_order_ids_after_rerun(con):
    silver_orders.run(con)
    silver_orders.run(con)

    total, distinct = con.execute(
        "SELECT count(*), count(DISTINCT order_id) FROM silver.orders"
    ).fetchone()
    assert total == distinct

    total_q = con.execute("SELECT count(*) FROM silver.orders_quarantine").fetchone()[0]
    source = con.execute("SELECT count(*) FROM bronze.orders").fetchone()[0]
    dropped = con.execute(
        "SELECT count(*) FROM bronze.orders WHERE freight_value IS NULL OR freight_value < 0"
    ).fetchone()[0]
    assert total + total_q + dropped == source
