# Data dictionary — silver.orders / silver.orders_quarantine

Types below are the actual output of `PRAGMA table_info` after running
`pipelines/silver_orders.py` against `data/landing/orders.parquet`. Both
tables share the same columns; `silver.orders_quarantine` adds one more
(`reject_reason`). "Contract expectation" quotes `data/contracts.csv`
(`bronze.data_contracts WHERE dataset = 'orders'`) verbatim, with its
`on_violation`, or `none` if the column has no row in the contract
(passthrough — carried over from `bronze.orders` unchanged).

| Column | Type | Meaning | Contract expectation |
|---|---|---|---|
| `order_id` | VARCHAR | Identifier for the order. | not null and unique (quarantine) |
| `customer_id` | VARCHAR | Identifier for the customer who placed the order. | not null (quarantine) |
| `order_status` | VARCHAR | Order lifecycle status. Lowercased by the pipeline. | lowercase one of delivered/shipped/canceled/processing/invoiced (fix) |
| `order_purchase_timestamp` | TIMESTAMP | When the order was placed. Cast from string to `TIMESTAMP`. | not in the future (quarantine) |
| `order_approved_at` | TIMESTAMP | When the order's payment was approved. Cast from string to `TIMESTAMP`. | none |
| `order_delivered_customer_date` | TIMESTAMP | When the order was delivered to the customer. Cast from string to `TIMESTAMP`. | none |
| `order_estimated_delivery_date` | TIMESTAMP | Estimated delivery date shown to the customer at purchase time. Cast from string to `TIMESTAMP`. | none |
| `payment_type` | VARCHAR | Payment method used for the order. | none |
| `payment_installments` | INTEGER | Number of payment installments. `NULL` or `< 1` fixed to `1`; `> 24` clamped to `24`. | between 1 and 24 (fix) |
| `price` | DECIMAL(10,2) | Order item price. Cast from source type to `DECIMAL(10,2)`. | not null and > 0 (quarantine) |
| `freight_value` | DECIMAL(10,2) | Shipping/freight cost for the order. Cast from source type to `DECIMAL(10,2)`. | >= 0 (drop) |
| `product_category` | VARCHAR | Product category. Trimmed; `NULL` or empty string replaced with `'uncategorized'`. | not null (fix) |
| `customer_state` | VARCHAR | Brazilian state (UF) of the customer. Uppercased by the pipeline. | uppercase 2-letter UF (fix) |
| `seller_state` | VARCHAR | Brazilian state (UF) of the seller. | none |
| `_ingested_at` | TIMESTAMP WITH TIME ZONE | Pipeline metadata: timestamp (`now()`) when this run wrote the row. | none |
| `_source_file` | VARCHAR | Pipeline metadata: source file path (`data/landing/orders.parquet`) this row was read from. | none |
| `reject_reason` | VARCHAR | **`silver.orders_quarantine` only.** Semicolon-joined list of every quarantine rule this row violated (a row can fail more than one rule at once). | none — derived by the pipeline, not a contract column |

See [`docs/pipeline.md`](pipeline.md) for how each expectation is enforced,
and its "Known discrepancies" section for two columns (`order_status`,
`customer_state`) where the code fixes casing but does not validate the
full expectation (enum membership / length).
