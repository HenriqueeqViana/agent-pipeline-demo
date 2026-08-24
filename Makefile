.PHONY: setup build test verify clean

setup:
	uv venv && uv pip install -e .

build:
	duckdb warehouse.db < scripts/bootstrap.sql

test:
	pytest tests/ -v

verify:
	duckdb warehouse.db < scripts/verify.sql

clean:
	rm -f warehouse.db
