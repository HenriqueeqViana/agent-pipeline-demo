# Silver orders pipeline

`pipelines/silver_orders.py` turns the raw `orders` export into a clean,
deduplicated table plus a quarantine table of everything that didn't pass.
It reads its quality rules from `bronze.data_contracts` at run time — nothing
in this document (or in the code) hardcodes a rule that isn't in that table.

Run it:

```bash
python pipelines/silver_orders.py
```

## Inputs

- `data/landing/orders.parquet`, exposed as the view `bronze.orders` (5,030
  rows, created by `scripts/bootstrap.sql`).
- `bronze.data_contracts`, filtered to `dataset = 'orders'` — the source of
  every quality rule below. Also available as `data/contracts.csv`.

## Outputs

- `silver.orders` — clean, typed, deduplicated rows.
- `silver.orders_quarantine` — every row rejected with `on_violation =
  quarantine`, plus a `reject_reason` column explaining why. Rows rejected
  with `on_violation = drop` are excluded from both tables — the contract
  says to discard them, and the pipeline does.

Every source row ends up in exactly one place: `silver.orders`,
`silver.orders_quarantine`, or silently dropped (only for columns whose
contract says `drop`). Nothing else disappears.

## Quality rules

Sourced from `bronze.data_contracts WHERE dataset = 'orders'` (`data/contracts.csv`):

| Column | Expectation | On violation | Note |
|---|---|---|---|
| `order_id` | not null and unique | quarantine | Source export has known duplicates |
| `customer_id` | not null | quarantine | Orphan orders exist in the export |
| `price` | not null and > 0 | quarantine | Nulls and negatives both present |
| `freight_value` | >= 0 | drop | |
| `payment_installments` | between 1 and 24 | fix | Zero means unknown; default to 1 |
| `order_purchase_timestamp` | not in the future | quarantine | Some rows are dated 2027 |
| `order_status` | lowercase one of delivered/shipped/canceled/processing/invoiced | fix | Casing is inconsistent |
| `customer_state` | uppercase 2-letter UF | fix | Casing is inconsistent |
| `product_category` | not null | fix | Empty means uncategorized |

How each `fix` is actually applied (`FIX_EXPRESSIONS` in the code):

- `payment_installments` — `NULL` or `< 1` becomes `1`; `> 24` is clamped to `24`.
- `order_status` — lowercased.
- `customer_state` — uppercased.
- `product_category` — trimmed; `NULL` or empty string becomes `'uncategorized'`.

How each `quarantine`/`drop` rule is checked (`REJECT_RULES` in the code),
evaluated on the typed staging columns:

- `order_id` — null, or a duplicate (see deduplication below).
- `customer_id` — null.
- `price` — null, or `<= 0`.
- `freight_value` — null or negative (dropped, not quarantined).
- `order_purchase_timestamp` — not null and greater than `now()`.

A column with `on_violation = fail` would abort the whole run (`RuntimeError`)
if any row violated it; the current contract has no `fail` rules, so this
path is exercised only if the contract changes.

## Control flow

```mermaid
flowchart TD
    A[data/landing/orders.parquet] --> B[bronze.orders view]
    B --> C["read + cast\n(silver._staging)"]
    C --> D["flag duplicates\nby order_id\n(silver._flagged)"]
    D --> E["apply drop / quarantine / fail\nper contract"]
    E -->|fail rule violated| F[[raise RuntimeError\nabort run]]
    E --> G{"drop_flag or\nreasons non-empty?"}
    G -->|neither: clean row| H[(silver.orders)]
    G -->|drop_flag: on_violation=drop| I[["row discarded\n(not in either table)"]]
    G -->|reasons non-empty: on_violation=quarantine| J[(silver.orders_quarantine\n+ reject_reason)]
```

Matching the code in `pipelines/silver_orders.py`:

1. **Read** `bronze.orders` into `silver._staging`, applying the `fix`
   expressions and the type casts (`TRY_CAST` to `TIMESTAMP` for the four
   date columns, `CAST` to `DECIMAL(10,2)` for `price` and `freight_value`),
   and stamping `_ingested_at` / `_source_file`.
2. **Flag duplicates**: `silver._flagged` adds `_dup_rank`, a
   `row_number()` over `PARTITION BY order_id ORDER BY
   order_purchase_timestamp DESC NULLS LAST, _row_id ASC` — the row with the
   most recent `order_purchase_timestamp` wins; ties break on staging order.
3. **Validate**: for every column in `REJECT_RULES`, its predicates are
   routed to a drop predicate, a quarantine reason, or a fail check,
   according to that column's `on_violation` in the contract. `fail` rules
   are checked first and abort the run if violated.
4. **Split**: `silver._flagged` rows with the drop flag set are excluded
   from both outputs; rows with one or more quarantine reasons go to
   `silver.orders_quarantine` (reasons joined with `; `); everything else
   goes to `silver.orders`.
5. **Write**: `silver.orders` and `silver.orders_quarantine` are rebuilt with
   `CREATE OR REPLACE TABLE`, so re-running the pipeline is idempotent — the
   staging tables are dropped afterward.

## Known discrepancies

The code was cross-checked column by column against `data/contracts.csv`
(`FIX_EXPRESSIONS` and `REJECT_RULES` in `pipelines/silver_orders.py`).
Two gaps are worth flagging:

- **`order_status` — enum is not validated, only case.** The contract says
  "lowercase one of delivered/shipped/canceled/processing/invoiced", but
  `FIX_EXPRESSIONS["order_status"]` only lowercases the value
  (`lower(order_status)`); it never checks the result against the five
  allowed values. A row with, say, `order_status = 'RETURNED'` would land in
  `silver.orders` as `'returned'` — unflagged, unquarantined. In the current
  `data/landing/orders.parquet` every value already falls inside the enum
  after lowercasing (verified: `SELECT DISTINCT order_status FROM
  silver.orders` returns exactly the five expected values), so this gap
  doesn't currently produce bad rows, but the code does not guard against it.

- **`customer_state` — "2-letter" length is not validated, only case.**
  Same pattern: `FIX_EXPRESSIONS["customer_state"]` only uppercases
  (`upper(customer_state)`); it never checks the result is exactly two
  characters. Every value in the current source data happens to already be
  2 characters, but the code would silently pass through a longer or shorter
  value.

- **`freight_value` — `drop` rule treats null as a violation, which the
  contract text doesn't say.** The contract's expectation is `>= 0` (unlike
  `order_id`/`customer_id`/`price`, which explicitly say "not null and
  ..."). The code's rule is `freight_value IS NULL OR freight_value < 0`,
  silently dropping nulls too. In the current dataset this has no effect —
  `bronze.orders` has zero null and zero negative `freight_value` rows — but
  the rule as written is stricter than the contract's literal wording.

No case was found where the code implements a rule the contract doesn't ask
for beyond the above, or skips a rule the contract does ask for.
