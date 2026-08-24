import pathlib
import sys

import duckdb
import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from pipelines import silver_orders  # noqa: E402

DB_PATH = REPO_ROOT / "warehouse.db"


def _bootstrap(connection):
    connection.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    connection.execute(
        "CREATE OR REPLACE VIEW bronze.orders AS "
        f"SELECT * FROM read_parquet('{REPO_ROOT / 'data/landing/orders.parquet'}')"
    )
    connection.execute(
        "CREATE OR REPLACE TABLE bronze.data_contracts AS "
        f"SELECT * FROM read_csv_auto('{REPO_ROOT / 'data/contracts.csv'}')"
    )


@pytest.fixture(scope="session")
def con():
    connection = duckdb.connect(str(DB_PATH))
    _bootstrap(connection)
    silver_orders.run(connection)
    yield connection
    connection.close()
