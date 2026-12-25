# Ampere data platform

Ampere generates operational data in PostgreSQL and publishes Iceberg tables on MinIO through Lakekeeper. Init and generator mutations capture exact typed event images into bounded immutable Parquet in MinIO. PostgreSQL holds current business state and compact batch controls; Raw Iceberg stores durable change history and Bronze stores current state.

## Daily pipeline

```mermaid
flowchart LR
    G[Python generators] --> P[PostgreSQL source and batch controls]
    G --> M[MinIO staged Parquet and manifests]
    M --> R[Raw Iceberg change history]
    R --> B[Bronze Iceberg current state]
    B -->|daily handoff waits for completion| S[Silver Iceberg via dbt and DuckDB]
    S -->|daily handoff waits for completion| O[Gold Iceberg marts]
    O -->|daily handoff waits for completion| C[Curie cache refresh]
```

The scheduled generator runs at `15 4 * * *` (04:15 in the Airflow DAG timezone), captures each source date atomically, then waits as the daily run proceeds through Raw, Bronze, Silver, Gold, and the Curie cache refresh. Raw transfers a fixed batch boundary and triggers Bronze only when requested. Bronze processes snapshots/mutable dimensions and facts/events in two sequential Spark applications; the latter advances the transfer checkpoint after both groups finish. The manual backfill accepts an inclusive date range in one generator pod, commits one bounded transaction per calendar month, and does not trigger downstream work. Full-rebuild DAGs remain manual entrypoints. See [Airflow orchestration](docs/dataflow/generated/airflow_dag_orchestration.md).

The canonical [contract v8](tools/contracts/ampere_tables.json) defines 59 tables across the existing Raw, Bronze, Silver and Gold layers and 16 opt-in tables for the parallel `ampere_raw` layer. See [contract generation](docs/README.md#contract-and-catalog). PostgreSQL stores current source state and compact dataset/batch/checkpoint metadata; init and generator mutations capture exact typed event images into bounded immutable Parquet files in MinIO. Raw validates the committed batch manifest and merges those files into Iceberg without querying current source rows. Bronze stores current source state with dataset and stable row lineage, source-order version guards, and delete application. Catalog initialization creates contract tables and refuses schema/layout conflicts; it does not migrate or drop existing Iceberg tables automatically. Daily Silver and Gold runs hand off sequentially to the next layer and Curie's cache refresh; full-rebuild DAGs remain manual entrypoints.

After Curie's cache refresh has been validated, the DAG triggers weekly housekeeping on Sundays using the Europe/Budapest weekday. Housekeeping uses the Spark Connect client to submit contract-driven compaction, manifest rewrite, snapshot expiration, and orphan cleanup. It checks table schema, partitioning, and properties before maintenance. Acknowledged MinIO staging payloads use a separate 7–14 day retention cleanup.

## Repository layout

- `dags/`: Airflow DAGs, table-group configuration, and SparkApplication templates.
- `docker/spark/iceberg_raw_etl/`: Spark applications for staged-Parquet-to-Raw and Raw-to-Bronze.
- `docker/spark/connect_client/`: Spark Connect client for catalog initialization and housekeeping.
- `docker/dbt_iceberg/` and `dbt_iceberg/`: dbt v2 runtime, SQL models, tests, and Iceberg publisher.
- `docker/init_source_preparation/` and `docker/order_data_generator/`: source initialization and synthetic generation.
- `tools/contracts/`: canonical Iceberg contract and shared resolver.
- `tools/budget_generation/`: tracked budget input and daily budget generation.
- `docs/`: generated dataflow diagrams and operational documentation.
- `tests/`: checks for the Spark and dbt paths.

## Images and releases

A numeric `vX.Y.Z` tag runs [release-images.yml](.github/workflows/release-images.yml). It publishes `ampere-spark-iceberg`, `ampere-dbt-iceberg`, `init-source-preparation`, and `order-data-generator`. Airflow's `ampere_release_version` selects the default tag. `iceberg_spark_image` and `iceberg_dbt_image` can override images; the Spark override applies to both Raw and Bronze. These values are managed in Airflow, not in the common deployment environment.

The Iceberg Spark and dbt workflows build `sha-<commit>` on relevant pushes to `main`; release tags publish coordinated image versions. The release workflow uses `GHCR_TOKEN` when present and otherwise `GITHUB_TOKEN` for GHCR access.

## Documentation

[Project dataflow](docs/dataflow/generated/project_dataflow.md), [table groups](docs/dataflow/generated/table_groups.md), [layer responsibilities](docs/dataflow/generated/layer_responsibilities.md), and [Airflow orchestration](docs/dataflow/generated/airflow_dag_orchestration.md) are generated from `docs/dataflow/dataflow.yml`, DAG metadata, and table-group configuration. Regenerate them with:

```bash
uv run python tools/docs/generate_dataflow_docs.py
```

See [the platform overview](docs/README.md), [Spark runtime](docker/spark/iceberg_raw_etl/README.md), and [Silver/Gold runtime](dbt_iceberg/README.md) for details.
