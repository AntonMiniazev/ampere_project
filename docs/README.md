# Ampere dataflow

Ampere produces synthetic source data in PostgreSQL and publishes analytical Iceberg tables in Lakekeeper. Contract v7 captures exact mutation-time row images as immutable typed Parquet in MinIO, then transfers them into Raw Iceberg and reconstructs Bronze from each frozen accepted history boundary. This checkout contains the implementation; release and live rebuild status are tracked in `.local/current_steps.md`.

After a successful Gold publish, the Curie refresh DAG requests a FlightSQL cache refresh through `/api/cache/refresh_flightsql`, then polls the Iceberg cache status until a new release is active.
After the cache release is validated, it checks the Europe/Budapest weekday and triggers Iceberg housekeeping every Sunday.

## Layers

1. **Source:** Python generators create orders, clients, products, payments, delivery activity, and costs in PostgreSQL.
2. **Raw:** Init and generators capture typed INSERT, UPDATE, DELETE, and baseline rows at mutation time into bounded immutable MinIO Parquet. PostgreSQL holds compact dataset/batch controls, not row events. Spark validates committed manifests, merges them into the separate Raw Lakekeeper warehouse, and acknowledges each table only after its Iceberg commit. A stable transfer identity makes commit-before-ack retries idempotent.
3. **Bronze:** Daily Spark applies version-guarded changes by dataset ID and stable source-row ID. Full rebuild computes each mutable table's latest operation across the complete frozen history, then replaces the whole Iceberg table in one commit. Proven insert-only `order_product` rows use a direct bulk write. Both jobs run snapshots/mutable dimensions first, then facts/events in separate Spark applications; the second application advances the PostgreSQL transfer checkpoint only after all table acknowledgments exist.
4. **Silver:** An isolated dbt/DuckDB pod reads Raw change metadata since the last successful publication, rebuilds complete rows for affected orders, tests, and publishes reusable entities. Unchanged replays skip Iceberg updates. Staging excludes delivery-tracking placeholders that have no status or timestamp.
5. **Gold:** A separate dbt/DuckDB pod recomputes complete affected month slices from published Silver and replaces only those months. Full-history mode remains available for rebuilds.
6. **Serving:** Curie refreshes its cache after successful Gold publication.

[Project diagram](dataflow/generated/project_dataflow.md) · [Table movement](dataflow/generated/table_groups.md) · [Layer responsibilities](dataflow/generated/layer_responsibilities.md)

## Orchestration and recovery

The scheduled generator starts a sequential daily chain through Raw, Bronze, Silver, Gold, and Curie cache refresh. Each DAG finishes its own work, triggers the next DAG without waiting for it, and completes; the Airflow run therefore reports local work completion while downstream runs continue independently. Curie still completes and validates its cache refresh before it launches Sunday housekeeping. The manual `ampere__pre_raw__generators__backfill` DAG accepts an inclusive date range without a day-count cap and generates dates sequentially in one node4 pod. Source and compact batch controls commit one calendar month at a time, while daily generation keeps one transaction per date. Mutation helpers stream exact row images to bounded staging files as writes happen. A failed month rolls back as a unit; completed months remain and are skipped on retry. If a scheduled daily run overlaps a date already completed by a seeded backfill, it reuses that immutable batch and continues the Raw handoff instead of failing on the seed/config difference. The DAG and task have eight-hour timeouts. Backfill triggers no downstream DAG, and full-rebuild DAGs remain manual entrypoints. Raw transfer uses PostgreSQL's indexed per-dataset batch high-water mark and processes only later batches. `max_batches` sets the total per Airflow run (default 32); `batch_size` bounds each sequential transfer group to at most 96. Raw, Bronze, catalog initialization, publication, and housekeeping share the one-slot Airflow pool `iceberg_pipeline_mutation`. [The DAG inventory and trigger graph](dataflow/generated/airflow_dag_orchestration.md) shows the handoffs.

Live node4 readings show 6 allocatable CPUs, about 13.5 GiB allocatable memory, and no memory or disk pressure. Existing pods request 2.65 CPUs and 2.8 GiB memory. Generator pods request 3 CPUs and 4 GiB memory (limits 4 CPUs and 6 GiB), with Polars capped at 3 threads and BLAS at 1. Init requests 1 CPU and 2 GiB. Bronze runs two sequential applications on node4: snapshots/mutable dimensions use two 1-core executors with 2.5 GiB heap and 2 shuffle partitions; facts/events use two 3-core executors with 3 GiB heap plus 768 MiB overhead, requesting 1.3 CPUs each, and 8 shuffle partitions. Its driver uses 2.5 GiB heap plus 512 MiB overhead. Airflow Variables can tune these profiles. PostgreSQL is on node1 with a 10 GiB PVC and about 0.9 GiB node memory available, so JDBC extraction uses one sequential reader and no parallel range scan. PostgreSQL PVC used space and I/O capacity have not been measured; no journal-size guarantee is claimed. These are DAG settings, not live cluster changes.

The housekeeping client discovers Raw, Bronze, Silver, and Gold tables from contract profiles. Raw change history is retained in Iceberg for rebuilds and audits. Acknowledged MinIO staging payloads are cleaned only after the configured 7–14 day grace period; uncommitted or unacknowledged payloads are retained. Raw transfer records keep per-table Iceberg snapshot IDs; Bronze records a completed dataset boundary and per-table acknowledgments.

Contract v7 requires the Raw Lakekeeper warehouse and MinIO storage access. The manual `ampere__iceberg__catalog__init` DAG creates or validates the 59 contract tables and adds nullable order-zone fields to existing Raw, Bronze, and Silver tables. Those columns append to existing schemas to match Iceberg's additive evolution order. For a deliberate layer cleanup, `.local/iceberg_architecutre/drop_ampere_iceberg_tables.py` accepts an explicit schema selection; then run catalog initialization to recreate the selected tables. Run the Bronze full-rebuild DAG after all source batches are accepted. It reads only accepted Raw batches through the frozen boundary, uses up to 256 shuffle partitions (targeting about 100,000 raw rows each) and stable source-row hash buckets for bounded latest-state reduction, stages the result in temporary Parquet, and atomically overwrites each table once. It preserves the two sequential Spark applications and current two-executor resource profiles. Full-rebuild and backfill DAGs do not trigger the daily chain.

The daily publisher stages and tests models locally before changing Lakekeeper tables. Silver daily fact inputs contain complete changed-order records and events; `fact_order_product` publishes by `order_date` week slices after validating target pruning with `EXPLAIN`. Unchanged replays skip Iceberg updates. Complete Silver dimensions synchronize their full source. Gold daily calculates complete slices for months recorded by successful Silver publications and replaces only those months, including deleting an affected month that becomes empty. Untouched months remain unchanged; full-history mode still synchronizes all history. Per-slice commits are idempotent, so a failed publish can be replayed safely.

During Silver full-history publication, `fact_order_product` is split by `order_date` week slices. `fact_delivery_tracking` and `fact_order_status_history` use deterministic `order_id` ranges. Every slice is an independent Iceberg commit and retries replay all slices idempotently.

Silver and Gold layouts follow DuckDB Iceberg 1.5 write limits: they are unsorted, and Silver fact partitioning uses DuckDB-supported identity transforms. For partitioned writes DuckDB ignores the target-file-size property; weekly Spark housekeeping uses the contract size target when compacting those tables. Contract validation rejects Spark-only distribution modes and unsupported DuckDB transforms before initialization.

## Contract and catalog

[The canonical Iceberg contract](../tools/contracts/ampere_tables.json) v9 retains the 75 existing table definitions and adds 42 tables in `ampere_bronze`, `ampere_silver` and `ampere_gold`. It defines Raw event keys, entity keys, operation semantics, source order, typed Parquet staging, physical layouts, publication keys, and maintenance profiles. `tools/contracts/ampere_contract.py` validates and resolves these fields, and Spark conformance checks active partition and sort metadata. Existing order tables gain nullable order-zone fields during catalog initialization, and Silver adds a preference-history table from actual Raw records. Bronze's current-state lineage includes dataset ID, stable source-row ID, batch sequence, and change ID. dbt models still define Silver and Gold transformations and tests.

Use `uv run --frozen python -m tools.contracts.generate_ampere_raw` from the repository root after changing the bootstrap schema or capture policy. Add `--check` for a read-only drift check. The generator derives source types, nullability and ordered keys from bootstrap SQLAlchemy metadata. The contract routes nine tables through Debezium Avro CDC with an initial snapshot and seven through PostgreSQL snapshots, including `assortment` and `delivery_costing`. Each event retains the source columns plus `_op`, `_event_id` and `_source_order`. The [parallel Raw application](../docker/ampere_raw/ampere_raw_architecture.md) uses Spark Structured Streaming with AvailableNow, nine sequential queries sharing a SparkSession, a MinIO checkpoint per table and one configurable input budget. After merging Avro CDC events into Iceberg, the application reads seven independent table snapshots via Spark JDBC and appends observed differences. The parallel application is outside the deployed daily chain.

The resolver reads v7, v8 and v9. Package the v9 JSON with its matching resolver. Legacy staged manifests retain their existing version. Catalog initialization defaults to the original four layers. Explicit selection of `ampere_raw` requires the separate `iceberg_ampere_raw` Spark catalog and verified warehouse isolation. This contract update does not deploy that catalog or change the daily chain.

To regenerate the diagrams and DAG inventory, run `uv run python tools/docs/generate_dataflow_docs.py` from the repository root.

## Iceberg maintenance

Manual catalog initialization uses a Python pod on node4 with `ampere_bootstrap_image` (v1.2.11 or later). It creates and validates the legacy Raw, Bronze, Silver and Gold contracts through PyIceberg. The v2 bootstrap uses the `ampere-bootstrap` package to reset `ampere_raw` and its MinIO checkpoints.

The five v2 images share the GHCR version in `ampere_pipeline_image_tag`. The `ampere-bronze` Spark image serves Bronze and downstream compaction. The `ampere-dbt` image serves Silver, Gold and Curie. An individual DAG run can use a candidate from its own package by digest through `image_override`. Branch CI publishes candidates for changed component folders and accepts explicit builds for shared input changes. The v2 release workflow verifies and promotes images for a merged commit before creating its version tag.

The v2 daily generator is scheduled at 04:15 in the DAG timezone. A successful generator task triggers Source to Raw asynchronously. Raw also supports manual runs after backfill. Each Kafka query drains through the offsets available at its start, so CDC records arriving later are picked up by a subsequent run.

Both weekly housekeeping tasks use the same `ampere-raw` image tag as Source to Raw via `ampere_pipeline_image_tag`. Spark 4.1.4 drivers and executors mount `ivy-cache/shared-jars/` read-only. Housekeeping loads only Iceberg, Hadoop AWS and the AWS SDK. Raw adds the Kafka, Avro and PostgreSQL dependencies listed in `dags/sparkapplications/ampere_shared_jars.jinja`. Both legacy jobs retain the Iceberg mutation pool. Curie triggers housekeeping asynchronously. Set `iceberg_housekeeping_dry_run` to true to preview maintenance. Interactive Spark Connect can stay at zero replicas.


## Parallel downstream pipeline

Task 11 adds independent Bronze, Silver and Gold runtimes. Each full rebuild initializes its own warehouse
through the bootstrap image and publishes one layer. Run Bronze, Silver and Gold manually in order. Daily
runs carry immutable Iceberg boundaries between layers. The PostgreSQL `ampere_pipeline.publications` ledger
records complete table sets and pending retry state. Daily Gold replaces affected months and supports optional
compaction of all three downstream layers. Preserve snapshots referenced by pending publications.

Keep the v2 generator schedule paused during manual testing. Curie stays gated by `ampere_curie_cache_enabled`
until its cache target has switched. The dependency graph describes repository behavior. Verify image releases
and runtime prerequisites separately.
