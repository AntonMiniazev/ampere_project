# Ampere tools

- `contracts/` holds the v10 Iceberg contract, Spark and DuckDB conformance checks, and the PostgreSQL publication ledger.
- `py_utils/` contains local connection and analysis helpers.
- `py_utils/spark_connector.py` exposes `get_spark()` and `stop_spark(spark)` for Windows notebooks. The default endpoint is `sc://sparkconnect.local:443/;use_ssl=true`. Startup uses the Ampere kubectl context. Use `get_spark(start_server=False)` for an already running server. Only use `stop_spark(spark, shutdown_server=True)` when all users are finished.
- `docs/` generates the dataflow and DAG diagrams.
- `budget_generation/` holds the budget input and its generation utilities. The dbt image packages its own approved daily budget CSV.
