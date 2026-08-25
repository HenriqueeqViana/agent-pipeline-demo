# agent-pipeline-demo

A bronze-to-silver data pipeline, built live by three agents from three
different vendors.

Everything runs locally on **DuckDB** — no cloud account, no cluster, no setup
beyond `uv`.

## Run it

```bash
make setup     # venv + duckdb + pytest
make build     # create warehouse.db from the parquet and the contract
python pipelines/silver_orders.py   # build silver.orders / silver.orders_quarantine
make test      # run the tests
make verify    # definition of done
```

See [docs/pipeline.md](docs/pipeline.md) for what the pipeline does and why,
and [docs/data-dictionary.md](docs/data-dictionary.md) for the output schema.

## The agents

| Agent | Vendor | Owns |
|---|---|---|
| [`builder`](agents/builder.yaml) | Claude | Pipeline code and tests |
| [`reviewer`](agents/reviewer.yaml) | Codex | Reviewing the diff against the contract |
| [`documenter`](agents/documenter.yaml) | Gemini | Flowchart and documentation |

Orchestrated by [Omnigent](https://omnigent.ai). Compare the three YAML files:
only the `harness` line differs.

## The idea

The quality rules are **not** in the code. They live in
`bronze.data_contracts`, and all three agents read the same table — one to
implement, one to check, one to document. If any of them invents a rule, the
next one catches it.

See [AGENTS.md](AGENTS.md) for the shared context and
[tasks/silver_orders.md](tasks/silver_orders.md) for the task.

## Layout

```
data/landing/  the source parquet
data/          the data contract
agents/        three agent definitions
tasks/         the task spec
pipelines/     the bronze-to-silver pipeline (pipelines/silver_orders.py)
tests/         tests asserting each contract expectation holds on the output
docs/          pipeline.md (flowchart + rules) and data-dictionary.md
scripts/       bootstrap and verification SQL
```
