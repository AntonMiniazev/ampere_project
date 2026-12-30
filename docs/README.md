# Ampere dataflow

The [flow diagram](dataflow/generated/project_dataflow.md), [DAG graph](dataflow/generated/airflow_dag_orchestration.md), and [Iceberg table inventory](dataflow/generated/table_groups.md) describe the current pipeline.

## Publication

- PostgreSQL stores business state and generator batch controls. Debezium delivers committed changes to nine Kafka topics.
- The first daily run creates the canonical batch. Each new manual trigger for the latest completed date adds a supplemental batch. Airflow task retries reuse the batch for that run ID. Additional orders use the configured arrival hours, with fulfillment resuming after each store's last recorded activity. Orders beyond available courier capacity carry over.
- Spark runs sequential AvailableNow streams with per-table MinIO checkpoints. Raw also observes seven PostgreSQL tables through JDBC and records changes.
- Bronze pins Raw snapshots and applies the latest change per physical key. Silver publishes affected order slices and lookup tables. Gold recomputes complete affected months.
- The publication ledger in `ampere_pipeline.publications` records input and output snapshots and supports retries. Full rebuilds run individually in Bronze, Silver, Gold order.
- Curie reads published Gold through Flight SQL. `ampere_curie_cache_enabled` controls the refresh handoff.

Contract v10 declares 16 Raw, 16 Bronze, 18 Silver and eight Gold tables. Regenerate the Raw and Bronze definitions after source schema changes with `uv run --locked python -m tools.contracts.generate_ampere_raw`. Maintain Silver and Gold definitions in the contract and dbt project.

## Bronze streaming trial

The manual DAG `ampere__bronze__spark_streaming__test` requires an `image_override` of the form `ghcr.io/antonminiazev/ampere-bronze@sha256:<64 lowercase hex digits>`. The candidate includes the experimental package. The DAG uses the Raw mutation pool and has no downstream handoff.

Start with the default `table=order_product`. Each AvailableNow query reads production Raw and merges into its own `ampere_bronze.test_<table>` with a stable checkpoint under `s3a://ampere-bronze/experiments/bronze-streaming/v1/<table>`. Run again after a new Raw publication to measure incremental processing. Select `all` to run dimensions then facts sequentially.

The default `compare=published` compares every business row with the matching completed Bronze snapshot. When the latest publication covers different input, it reconstructs the expected output from the fixed Raw snapshot. Use `rebuild` to force that check or `off` to measure the stream alone. Compare the logged stream time separately from validation. Cross-batch ordering and replay parity must be established before production adoption.

## Runtime

The manual weekly housekeeping DAG compacts only `ampere_raw`. Gold daily runs can explicitly request compaction of Bronze, Silver and Gold. Both paths retain snapshots for retry and time travel.

Spark jobs use `ivy-cache/shared-jars/`. Silver and Gold use the matching DuckDB extensions from `ivy-cache/shared-duckdb-extensions/`. They keep credentials and spill files in a run-specific scratch directory which is removed when the run ends.

Raw, Bronze and housekeeping use `ampere_spark_history.jinja` to configure driver event logging to `s3a://ampere-monitoring/spark-events/`. Include both macros in new SparkApplications. The driver uses `spark-event-writer` for the monitoring bucket and its usual storage credentials for data and checkpoints. Browse completed runs at `https://spark-history.local` within the 30-day MinIO retention window.

## Releases

Use [candidate builds](../.github/workflows/build-ampere-v2-images.yml) for changed components. Explicitly dispatch builds for affected images after changes to shared inputs. A [coordinated release](../.github/workflows/release-ampere-v2-images.yml) promotes verified digests for a merged commit. Set `ampere_pipeline_image_tag` to the published tag. Per-run digest overrides support candidate testing.

Run `uv run --no-sync python tools/docs/generate_dataflow_docs.py` after changing the dataflow or DAG definitions.
