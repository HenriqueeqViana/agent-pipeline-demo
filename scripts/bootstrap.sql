-- Build the warehouse from the landing file and the contract CSV.
-- Run:  duckdb warehouse.db < scripts/bootstrap.sql

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE OR REPLACE VIEW bronze.orders AS
  SELECT * FROM read_parquet('data/landing/orders.parquet');

CREATE OR REPLACE TABLE bronze.data_contracts AS
  SELECT * FROM read_csv_auto('data/contracts.csv');

-- The metadata the agents read instead of guessing.
SELECT * FROM bronze.data_contracts WHERE dataset = 'orders';

-- File-level metadata embedded in the parquet itself.
SELECT
  decode(key)   AS key,
  decode(value) AS value
FROM parquet_kv_metadata('data/landing/orders.parquet')
WHERE decode(key) NOT LIKE 'ARROW:%';   -- skip the Arrow schema blob

-- Structural metadata.
SELECT created_by, num_rows, num_row_groups, format_version
FROM parquet_file_metadata('data/landing/orders.parquet');
