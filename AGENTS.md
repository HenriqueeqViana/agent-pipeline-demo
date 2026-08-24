# Shared context

Read this before doing anything. It applies to every agent in this repo.

## What this project is

A bronze-to-silver pipeline built live by three agents from three different
vendors. Everything runs locally on DuckDB — no cloud, no cluster, no cost
beyond model inference.

## Setup

```bash
uv venv && source .venv/bin/activate
uv pip install duckdb pytest
duckdb warehouse.db < scripts/bootstrap.sql
```

## The data

`data/landing/orders.parquet` — 5,030 rows, 14 columns, e-commerce orders.
It is deliberately dirty.

**Do not guess the quality rules.** They are declared in a table:

```sql
SELECT * FROM bronze.data_contracts WHERE dataset = 'orders';
```

Read that table and apply exactly what it says. Inventing a rule that is not in
the contract is a review failure, not a nice extra.

There are two metadata layers, and both are worth reading:

```sql
-- file layer: key-value metadata embedded in the parquet
SELECT decode(key) AS key, decode(value) AS value
FROM parquet_kv_metadata('data/landing/orders.parquet')
WHERE decode(key) NOT LIKE 'ARROW:%';

-- structural layer
SELECT created_by, num_rows, num_row_groups
FROM parquet_file_metadata('data/landing/orders.parquet');
```

## The target

`silver.orders` — clean, typed, deduplicated.
`silver.orders_quarantine` — rejected rows plus a `reject_reason` column.
Nothing is silently dropped unless the contract says `drop`.

## How to run SQL

```bash
duckdb warehouse.db -c "SELECT * FROM bronze.data_contracts"
```

Or from Python:

```python
import duckdb
con = duckdb.connect("warehouse.db")
con.sql("SELECT * FROM bronze.orders LIMIT 5").show()
```

## Rules for every agent

1. **No credentials in code.** Keys come from environment variables and are
   never written to a file. If you find yourself typing a token, key, password
   or connection string into the repo, stop.
2. Read before writing. Check whether documentation, tests or pipeline code
   already exist before creating new ones.
3. Stay inside this repository. Do not read or write outside it.
4. Small commits, clear messages. This repo is read by an audience.
5. Do not force-push. Do not rewrite history.
6. Do not commit `warehouse.db` — it is generated.

## Who does what

| Agent | Vendor | Owns |
|---|---|---|
| `builder` | Claude | Pipeline code and tests |
| `reviewer` | Codex | Reviewing the diff against the contract |
| `documenter` | Gemini | Flowchart and documentation |

Stay in your lane. If you spot a problem outside it, report it — don't fix it.
