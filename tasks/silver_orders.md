# Task — bronze to silver: orders

## Source

`data/landing/orders.parquet`, exposed as `bronze.orders` — 5,030 rows.

## Target

| Table | Contents |
|---|---|
| `silver.orders` | clean, typed, deduplicated |
| `silver.orders_quarantine` | rejected rows + `reject_reason` |

## Requirements

1. Read the expectations from `bronze.data_contracts`
   (`dataset = 'orders'`). Do not hardcode a rule that is not in that table.
2. Honour the `on_violation` column: `drop`, `quarantine`, `fail`, `fix`.
3. Cast the timestamp columns from string to TIMESTAMP; cast `price` and
   `freight_value` to DECIMAL(10,2).
4. Deduplicate on `order_id`, keeping the most recent
   `order_purchase_timestamp`.
5. Add `_ingested_at` and `_source_file` to every row.
6. Add `_processed_at` (TIMESTAMP) to every row, stamped when the row is
   finalized into `silver.orders` / `silver.orders_quarantine` — distinct
   from `_ingested_at`, which is stamped when the row enters staging.
7. Idempotent: running twice must not duplicate rows.
8. Tests in `tests/` asserting each expectation holds on the output.

## Interface

The pipeline must be runnable as:

```bash
python pipelines/silver_orders.py
```

and the tests as:

```bash
pytest tests/ -v
```

## Definition of done

`duckdb warehouse.db < scripts/verify.sql` returns zeroes across the board, and
every rejected row is present in the quarantine table with a reason.
