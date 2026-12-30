# Ampere dataflow

The [flow diagram](dataflow/generated/project_dataflow.md), [DAG graph](dataflow/generated/airflow_dag_orchestration.md), and [Iceberg table inventory](dataflow/generated/table_groups.md) describe the current pipeline.

## Publication

- PostgreSQL stores business state and generator batch controls. Debezium delivers committed changes to nine Kafka topics.
- The first daily run creates the canonical batch. Each new manual trigger for the latest completed date adds a supplemental batch. Airflow task retries reuse the batch for that run ID. Additional orders use the configured arrival hours, with fulfillment resuming after each store's last recorded activity. Orders beyond available courier capacity carry over.
- Spark runs sequential AvailableNow streams with per-table MinIO checkpoints. Raw also observes seven PostgreSQL tables through JDBC and records changes.
- Daily Bronze uses Spark AvailableNow to consume the published Raw append boundary and apply the latest change per physical key. Silver derives affected rows from pinned Bronze snapshots. Gold recomputes complete affected months.
- The publication ledger in `ampere_pipeline.publications` records input and output snapshots and supports retries. Full rebuilds run individually in Bronze, Silver, Gold order.
- Curie reads published Gold through Flight SQL. `ampere_curie_cache_enabled` controls the refresh handoff.

Contract v10 declares 16 Raw, 16 Bronze, 18 Silver and eight Gold tables. Regenerate the Raw and Bronze definitions after source schema changes with `uv run --locked python -m tools.contracts.generate_ampere_raw`. Maintain Silver and Gold definitions in the contract and dbt project.

## Bronze streaming and Silver changes

Bronze starts a per-table checkpoint from the previous published Raw snapshot and records the location with each completed Bronze publication. The manual Bronze rebuild reconstructs complete state from pinned Raw, after which the next daily stream starts a fresh checkpoint. Retain the Iceberg snapshots needed by every active checkpoint and downstream publication.

Silver reads the Bronze snapshots from its last successful input and the new publication via DuckDB Iceberg time travel. It compares only tables with a changed snapshot ID, emits both row images for changed keys and scopes recomputation from those images. Comparison can scan both versions of a changed table. The publication ledger holds snapshot IDs and retry state.

## Runtime

The manual weekly housekeeping DAG compacts only `ampere_raw`. Gold daily runs can explicitly request compaction of Bronze, Silver and Gold. Both paths retain snapshots for retry and time travel.

Spark jobs use `ivy-cache/shared-jars/`. Silver and Gold use the matching DuckDB extensions from `ivy-cache/shared-duckdb-extensions/`. They keep credentials and spill files in a run-specific scratch directory which is removed when the run ends.

Raw, Bronze and housekeeping use `ampere_spark_history.jinja` to configure driver event logging to `s3a://ampere-monitoring/spark-events/`. Include both macros in new SparkApplications. The driver uses `spark-event-writer` for the monitoring bucket and its usual storage credentials for data and checkpoints. Browse completed runs at `https://spark-history.local` within the 30-day MinIO retention window.

## Releases

Use [candidate builds](../.github/workflows/build-ampere-v2-images.yml) for changed components. Explicitly dispatch builds for affected images after changes to shared inputs. A [coordinated release](../.github/workflows/release-ampere-v2-images.yml) promotes verified digests for a merged commit. Set `ampere_pipeline_image_tag` to the published tag. Per-run digest overrides support candidate testing.

Run `uv run --no-sync python tools/docs/generate_dataflow_docs.py` after changing the dataflow or DAG definitions.
