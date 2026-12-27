# Ampere source to Raw Iceberg

Run two phases in one SparkApplication. Drain Kafka with Structured Streaming, then read the seven remaining tables through Spark JDBC. Spark owns Kafka offsets, recovery and the checkpoint on MinIO. Use the same application for the first backfill and every incremental run. Keep destructive Raw bootstrap separate.

```text
ampere_db.ampere_source
  ├─ 9 tables → Debezium initial snapshot + WAL → Kafka (Avro)
  │                                                  ↓
  │            Apicurio writer schemas → Spark AvailableNow ↔ MinIO checkpoint
  │                                                  ↓
  │                                     foreachBatch → typed Iceberg MERGE
  └─ 7 tables → Spark JDBC full table reads → typed Iceberg changes
                                                       ↓
                                Lakekeeper / iceberg_ampere_raw.ampere_raw
```

Keep this path isolated from the legacy generator, warehouses, checkpoints and daily chain through Curie. Bronze reconstructs state from Raw history. A successful stream drains the Kafka backlog visible at query start. It makes no assertion about PostgreSQL commits still in Debezium or the consistency of multiple Iceberg tables at any single instant.

## 1. Source inventory

The table below documents grain for review. Generate executable definitions from the source as described in §2. Exclude `datasets` and `batches` from business capture.

| Source tables | PostgreSQL key | Semantics |
| --- | --- | --- |
| orders | id | Header, including delivery type |
| order_product | order_id, product_id | Purchased quantity and price |
| order_status_history | order_id, order_status_id | Recorded transition |
| payments, delivery_tracking | order_id | Later payment, pickup or delivery updates |
| products | id | One physical version per ID, lineage via `coalesce(product_key, id)` |
| costing | product_id, store_id, valid_from | One cost interval per product and store |
| clients, delivery_resource | id | Mutable membership and activity |
| assortment | product_id, store_id | Membership, including removals |
| delivery_costing | zone_id, delivery_type_id | Tariff without validity endpoints |
| stores, zones, product_categories, delivery_type, order_statuses | id | Reference data |

### SCD2 example

For product 42 and store 3, a cost of 10.00 effective January 1 changes to 11.00 on February 1. The generator updates the January key with `valid_to = February 1` and inserts the February key with an open end. A correction to 11.20 that same day can update only `avg_cost`. Capture all three mutations. A filter on new start dates misses the closure. A filter on both dates can still miss later corrections to old rows.

Interpret validity as `valid_from <= day < valid_to`, with a null end open. Validate the resulting versions for affected lineages against their neighbors, including existing rows outside this run. Reject empty or overlapping intervals and multiple open versions. Preserve gaps unless a source rule prohibits them. A product successor receives a new ID. Never collapse historical versions by lineage. Apply deletes by the complete physical key.

## 2. Source, wire and Raw contracts

Use the bootstrap and generator pattern of packaged defaults, an optional overlay and a typed loader. Resolve each input from its owner.

| Input | Authority | Validation owner |
| --- | --- | --- |
| Column names, order, precision, nullability and ordered primary keys | `docker/ampere_bootstrap/model/persistence/schema.py::build_schema` | Generate the `ampere_raw` layer in `tools/contracts/ampere_tables.json` v9 with `uv run --frozen python -m tools.contracts.generate_ampere_raw`. Compare it with the live PostgreSQL catalog before accepting an epoch or schema change. |
| Kafka key, value and transaction writer schemas | Apicurio artifacts registered by the source converters | Resolve by the ID in each record and validate the Debezium envelope and business mapping. Retain the exact writer schemas for replay. |
| Capture policy | The generated `ingestion.kind` for each v9 table | At generation time compare the explicit CDC and snapshot inventories with the bootstrap schema. At runtime load `TableSpec.kind`. YAML supplies the topic prefix and processing limits. |
| Credentials, endpoints and run arguments | Existing environment and mounted Secret references, Airflow request or explicit notebook inputs | The entrypoint resolves connections and validates the request. No secrets in defaults or notebook outputs. |

The v9 generator shares the nine CDC table names with bootstrap and explicitly assigns the other seven tables to PostgreSQL snapshots. It rejects unclassified tables, overlaps and stale names. The existing `dictionary_snapshot` kind also covers mutable tables such as `assortment` and `delivery_costing`. Spark loads the generated contract at runtime.

Run the generator with `--check` to detect drift. Package the resolver and contract with Raw. Keep bootstrap out of the Spark runtime.

Use immutable `TableSpec` values for physical keys, business types, ingestion policy and target projection. Keep Avro protocol fields in the decoder. Never upload the Iceberg contract to Registry or duplicate writer schemas in YAML.

Raw stores typed business columns together with `_op`, `_event_id` and `_source_order`. Original Kafka key and value bytes are transient processing inputs and are not part of the persisted business contract.

Registry compatibility controls what producers can register. Ampere separately checks keys, nullability, precision, scale, logical types and field naming against the source and target. Review additive changes before evolving Iceberg. Block unapproved changes, including key or encoding changes. Keep the deployed contract and mapping compatible with any batch that Spark may retry. No automatic DDL from Kafka.

## 3. Native streaming lifecycle

1. The driver loads the v9 contract. Run nine sequential queries, each subscribing to one business topic, using `<topic_prefix>.ampere_source.<table>`. Exclude `.transaction`, `.message`, heartbeats and unrelated topics. Each query captures its own available end when it starts. Reuse one SparkSession and a fixed executor set. Each table has query planning and checkpoint overhead.
2. The DAG passes `--checkpoint s3a://ampere-raw/checkpoints/ampere_raw/tables`. Each query appends its table name. Never copy the former combined checkpoint into this layout. Complete bootstrap before migrating. The `_READY` file in the parent directory marks successful catalog bootstrap and contains no offsets.
3. With a fresh checkpoint Spark uses `startingOffsets=earliest` and creates its own metadata, offset and commit logs. With an existing checkpoint it resumes its recorded progress, including unfinished work. Keep `failOnDataLoss=true`. Never pass ending offsets, persist a second cursor, reset a consumer group or edit checkpoint files.
4. `trigger(availableNow=True)` fixes an available end for each partition, runs as many micro-batches as required, and terminates. Data arriving beyond those ends waits for the next invocation. The driver calls `awaitTermination()` and propagates failures. A quiet run is valid. The Spark job reads by Kafka offset and does not filter by business date or wait for a PostgreSQL WAL position.
5. For example, if the next offset is 100 and a partition's available end is 135, Spark drains [100,135) over one or more triggers. The next invocation starts at 135 after success. Positions in different partitions are independent. Gaps and tombstones make offset differences unsuitable as business row counts.

The driver logs the table, Spark batch ID, batch count for this run and elapsed seconds after each successful CDC write. Spark commits its checkpoint after the callback returns. Use checkpoint commits to confirm durable progress. Logging adds no row count or extra Spark action.

### Application configuration

[config.py](config.py) loads the packaged YAML and applies optional overrides one setting at a time. Unknown sections, unknown keys and invalid limits fail at startup. Keep UTC, earliest initial offsets and data-loss detection enabled. The application always uses AvailableNow.

| Module | Responsibility |
| --- | --- |
| `config.py` | Validate Spark, Kafka, Registry, PostgreSQL, Iceberg and streaming settings. Derive the topic prefix from `kafka.topic_prefix` and `postgresql.schema`. |
| `contracts.py` | Resolve the v9 inventory, keys and business types. |
| `readers.py` | Construct Kafka, PostgreSQL JDBC and Apicurio clients from injected environment values. Keep bounded sample reads separate from the streaming subscription. |
| `models.py` | Discover all active topics and key/value writer pairs in one bounded metadata collection per batch. Decode Avro and project Debezium changes. |
| `writers.py` | Merge CDC events and append observed JDBC changes to Iceberg. |
| `main.py` | Run the nine streaming queries, then process one JDBC table at a time. |

The SparkApplication owns resource placement, Secret references, S3A and Lakekeeper catalog registration. Keep the YAML catalog name aligned with that registration. Supply the generation-specific checkpoint separately. Keep the PostgreSQL fetch size independent of the Kafka limits.

### Batch sizing

Use [packaged defaults](configs/default.yaml) and overlay only tuning values via `--config`. The SparkApplication mounts a ConfigMap key named `stream.yaml`. A value of `{}` uses the packaged settings. For example, this overlay changes only the Kafka limits.

```yaml
kafka:
  max_offsets_per_trigger: 20000
  max_records_per_partition: 5000
```

Airflow schedules `ampere__source__generators__daily` at `15 4 * * *` in the DAG timezone. The generator defaults to the date the run is due and accepts a manual `run_date` override. On success it triggers `ampere__raw__source_to_iceberg` asynchronously. Trigger Raw manually after historical generation once Debezium has caught up. Every invocation drains the Kafka offsets available to each query from its existing checkpoint, then observes the JDBC dictionaries. CDC records arriving after a query starts are picked up by a later run. Use `kafka` for both limits.

| YAML setting | Initial value | Scope |
| --- | ---: | --- |
| `kafka.max_offsets_per_trigger` | 50,000 | Kafka `maxOffsetsPerTrigger` across the entire query, distributed among active topic partitions |
| `kafka.max_records_per_partition` | 5,000 | Kafka `maxRecordsPerPartition` splits a large Kafka partition into smaller Spark input tasks |
| `registry.max_schema_ids` | 64 | Upper bound on distinct Avro key and value IDs per micro-batch |

These are initial tuning values. Kafka allocates offsets proportionally with rounding. Neither setting limits bytes, decoded size, Iceberg target scans or shuffle memory. For memory pressure within one task, reduce records per partition. For large micro-batches, reduce offsets per trigger. Inspect executor peak memory, spill, driver memory, processing time, file growth and Kafka lag on representative backfills. Smaller triggers increase commit frequency. Keep enough retention to finish and recover.

## 4. Typed writes and recovery

### D1. Ordered changes, including deletes

Read the binary Kafka key and value. Apicurio uses a magic byte and a four-byte big-endian global ID. Resolve each observed writer ID via the Registry v3 API with references dereferenced. Cache schemas on the driver and preserve Registry history across retries. Spark SQL `from_avro` decodes each writer pair in fail-fast mode. Union compatible typed branches by name. Fail on malformed frames, unavailable schemas or incompatible business fields.

Use Debezium `decimal.handling.mode=precise` and `time.precision.mode=connect`. Preserve native dates and decimals. In a UTC Spark session convert Avro timestamp-millis to `TIMESTAMP_NTZ` for timestamp-without-zone fields. Keep the Kafka key for deletes even if the before image is missing. An invalid business record fails its batch. A valid tombstone produces no additional change.

| v9 column | CDC meaning |
| --- | --- |
| `_op` | Debezium `r`, `c`, `u`, `d`. Use the after image for reads, creates and updates. |
| `_event_id` | Within one table and source generation, use operation and physical key plus source LSN, transaction ID and total order for live events. An initial read uses the physical key and `r`. Keep transaction metadata enabled. |
| `_source_order` | First observed Kafka offset padded to 20 digits for lexical ordering per physical key. Require stable key serialization, partition count and routing for the generation. Never compare offsets across partitions. |

Use `foreachBatch` because the writer schema can vary by record. Persist the input while discovering schemas and merging one table. Release it in a finally block. Collect only topic names, bounded schema metadata and distinct month boundaries on the driver. Keep business rows distributed.

Within each micro-batch, discover the Avro writer versions, decode records by writer schema, and use an insert-only Iceberg `MERGE` on the stable event ID. A retry can replay a batch that committed to Iceberg before Spark recorded completion. Identical IDs are skipped. An invalid or incompatible record fails the batch.

When returning from native append, seed each table with append progress from its last committed offsets using a separate checkpoint under `tables/merge/<table>`. A table without a committed append batch can use its original MERGE checkpoint. Preserve the existing tables and both checkpoint layouts. Existing duplicate deliveries from native append stay in the table; MERGE prevents inserting them again.

Bootstrap creates hidden monthly partitions on `orders.order_date`, `order_product.order_date`, `order_status_history.status_datetime`, `payments.payment_date` and `delivery_tracking.assigned_at`. The remaining eleven tables are unpartitioned. Rebuild Raw from a coordinated CDC snapshot when adopting this layout.

For these five tables, cache the deduplicated batch and add one half-open target date range per affected month to the event-ID match. The generator preserves order, transition and assignment dates for each key. WAL event IDs identify individual changes even when a payment settles in a later month. Payment snapshot IDs identify keys only, so any payment snapshot, missing partition value or batch spanning more than 24 months uses the full event-ID lookup. Keep snapshot dates stable within a capture generation or use the full lookup for that table.

Weekly housekeeping runs under the Raw mutation pool. It evaluates bin-pack compaction per partition at three files for monthly tables and five files for unpartitioned tables, with a 64 MiB target. It can rewrite manifests and preserves Raw snapshots.

Each Iceberg commit is visible separately. A large generator transaction can span many micro-batches, tables or runs. Waiting for Debezium END inside a batch could permanently block progress. Use the local transaction audit only over a complete diagnostic window. It runs outside the image. If downstream needs a transaction-consistent view, require a separate completeness check before exposing that view. A checkpoint alone cannot provide cross-table atomicity.

### D2. Nine CDC tables and seven PostgreSQL snapshots

| Input | Tables | Treatment |
| --- | --- | --- |
| CDC facts | orders, order_product, order_status_history, payments, delivery_tracking | Consume initial snapshot events, if present, and all subsequent committed changes. |
| CDC dimensions | products, costing, clients, delivery_resource | Consume the initial Debezium snapshot and all subsequent committed changes. Preserve physical keys and intermediate updates. |
| Mutable PostgreSQL snapshots | assortment, delivery_costing | Read complete table snapshots and detect observed inserts, updates and removals. |
| Reference PostgreSQL snapshots | stores, zones, product_categories, delivery_type, order_statuses | Read complete table snapshots and detect observed changes. |

The nine CDC tables are captured through the existing PostgreSQL publication and Debezium connector with `snapshot.mode=initial`. No separate JDBC baseline is required for these tables.

### D3. Seven independent Spark JDBC observations

After `awaitTermination()` succeeds, read the `dictionary_snapshot` tables sequentially, even when Kafka was quiet. Each SELECT sees an independent PostgreSQL snapshot. Concurrent commits can become visible between tables. The driver records each observation's start time separately from Kafka progress.

1. Use the mounted PostgreSQL driver and `spark.read.format("jdbc")`. Set `postgresql.num_partitions` to 1 for one data query per table. Tune `postgresql.fetch_size` to control fetching within that query. Its default of 10,000 rows allows larger tables to be read in full.
2. Project contract columns in order. Widen PostgreSQL SMALLINT to INT and retain native decimals. Materialize the cached DataFrame while checking unique, non-null physical keys. Stop on read errors, schema mismatches or an empty observation of a populated table. Investigate legitimate full removals separately.
3. Recover the latest Iceberg row per physical key by descending `_source_order`. Exclude deletes only after ranking. Emit baseline reads for an empty history. Otherwise compare full row images with a null-safe full join and emit only inserts, changes and key-only removals. An initially empty table has no history until its first populated observation.
4. Use the UTC observation start time with fixed microsecond precision as `_source_order` and include it with the complete key in `_event_id`. Reject a clock value that fails to advance past the latest stored observation. Append one batch to Iceberg per changed table. Skip unchanged tables and release cached frames before the next read.
5. Serialize runs. A failure leaves earlier table commits and the Kafka checkpoint in place. On retry compare fresh observations with the latest committed state. Unchanged rows produce no duplicates. No separate Parquet export, manifest or JDBC checkpoint is required.

The SparkApplication supplies the driver with `PGHOST`, `PGPORT`, `PGDATABASE` for `ampere_db` and the existing `pguser` and `pgpass` Secret references. Both driver and executor pods need PostgreSQL connectivity.

Snapshot history represents differences between observations and does not guarantee preservation of intermediate changes. Promote a table to CDC if complete mutation history becomes a business requirement.

Keep Registry history through bootstrap resets. Treat every destructive source bootstrap and Kafka topic recreation as a new source epoch. Never combine events from different epochs without an explicit reconciliation procedure.

## 5. Separate Raw bootstrap and recovery

| Situation | Action |
| --- | --- |
| First load or explicitly approved rebuild | Stop all Raw writers. Verify dedicated warehouse, owned prefixes, source generation, retained initial snapshot and subsequent history, and available writer schemas **before deleting anything**. |
| Raw bootstrap | The manual bootstrap clears the dedicated Raw layer, including its checkpoint and snapshot observations. Drop or purge owned Iceberg objects through the catalog, verify cleanup of owned storage, and recreate empty contract tables. Never empty a shared bucket or remove files behind live catalog entries. |
| After bootstrap | Run the same CDC application with an empty generation-specific checkpoint location. Spark reads retained Debezium initial reads and subsequent changes in limited batches. Let the same application establish the seven JDBC baselines. Verify baseline coverage against the selected source generation. |
| Ordinary retry, including failed first backfill | Keep both data and checkpoint. Restart the same query. Never repeat destructive bootstrap as a retry. |
| Expired offsets, unexpected missing checkpoint, topic recreation, routing change or mismatched restore | Stop ordinary scheduling. Verify coordinated recovery of data and checkpoint or explicitly rebuild from a complete source. Never silently skip to latest. |

In `ampere__source__generators__init`, select `ampere_raw` for Raw only or `source_and_ampere_raw` for PostgreSQL and CDC followed by Raw. A Python pod in the bootstrap image uses PyIceberg and boto3. Raw reset purges the contract tables via Lakekeeper and removes only `s3a://ampere-raw/checkpoints/ampere_raw/`, including the old test checkpoint. It validates all tables before marking them ready. Catalog purge can complete asynchronously. Keep generators and loads paused across the entire operation, including retries. The Airflow pool locks individual tasks, not the interval between them. A source bootstrap that recreates topics requires a fresh Raw generation even if topic names and offsets look identical. Spark cannot infer that history was removed before its first read. Earliest means earliest **retained**. If history is missing, use an approved backup or regenerate the homelab source. A new initial snapshot cannot reconstruct lost intermediate changes.

## 6. Runtime and placement

Use [the dedicated SparkApplication template](../../dags/sparkapplications/ampere_raw_cdc_template.yaml) with the Raw Spark 4.1.4 image, matching Avro/Kafka modules and Iceberg runtime. Run in cluster mode via the safe Spark operator. Raw and weekly housekeeping mount `shared-jars/` from the `ivy-cache` PVC read-only on drivers and executors. The [shared classpaths](../../dags/sparkapplications/ampere_shared_jars.jinja) select nine JARs for Raw and three for housekeeping. Spark supplies PySpark and Py4J. Ask Bohr to stage new filenames alongside existing dependencies before updating the classpaths. Retain old files until all dependent workloads have migrated. Both housekeeping tasks use the same `ampere-raw` release as ingestion. Configure a one-slot `ampere_raw_mutation` pool and set `ampere_pipeline_image_tag` to the coordinated release tag. Keep a single active writer and coordinate manual bootstrap with the scheduler. Keep the scheduled generator paused during manual testing of the new chain.

The [legacy Raw DAG](../../dags/my_dags/ampere__raw_landing__postgres_to_landing__daily.py) renders [journal_to_raw_template.yaml](../../dags/sparkapplications/journal_to_raw_template.yaml) with [node 4 only](../../dags/utils/ampere_dag_config.py) and at most two executors. The load driver requires node3 and both executors require node4. Disable dynamic allocation. The Python bootstrap runs separately in a pod on node4.

| Role | Count | Cores / CPU request | JVM memory + overhead |
| --- | ---: | --- | --- |
| Driver | 1 | 1 / 400m | 2048m + 1024m |
| Executor | 2 | 2 / 1500m each | 3840m + 1024m each |

Reserve 3,072 MiB and 400m on node3. On node4 reserve 9,728 MiB and 3,000m for the loader. Keep Spark Connect off during backfill and avoid concurrent legacy compute. Spark logs warnings and errors. Enable whole-stage code generation and adaptive execution for the bounded MERGE work. The application logs the input limits, start and completion of each topic, completed micro-batches and elapsed time, plus one completion per JDBC table. No extra counts or scans are needed for logging. Airflow Variables may override the legacy defaults. CPU requests do not impose CPU limits.

- Kafka uses `ampere-cdc-kafka-bootstrap.ampere.svc:9094`, mTLS and group prefix `ampere-source-spark-`. Mount a projected volume on both roles. Use `ca.crt` from `ampere-cdc-cluster-ca-cert` for broker trust and `user.p12` with `user.password` from `ampere-source-spark` for client authentication. The driver reads the password from the mounted file. Label both driver and executor pods `ampere.io/cdc-reader: spark` so the Kafka and Registry NetworkPolicies allow traffic from the Raw application. Local Spark Connect checks can still use the existing combined PEM.
- Read Apicurio on the driver via `https://apicurio-registry.ampere.svc:8443/apis/registry/v3` with trusted CA and reader credentials. Windows exploration uses `https://apicurio.local/apis/registry/v3` and the ignored root environment file. Keep credentials in approved Secret references.
- Supply Lakekeeper REST and OAuth settings, a dedicated warehouse, and MinIO S3A endpoint and credentials with access to both the new tables and checkpoint prefix. Checkpoint access is independent of catalog access. Verify read, list, write, rename and delete behavior in isolated storage.
- Use the packaged contract and the independently initialized `iceberg_ampere_raw.ampere_raw` namespace. Never use the legacy Raw warehouse as a fallback.

### 6.1 Performance comparison

Compare representative legacy and v2 workloads by orders, lines, updates, elapsed time, WAL bytes, full-page images, checkpoints, container writes, net growth, peak retained WAL and recovery time. Normalize MiB per 1,000 orders and account for concurrent work. Measure Spark CPU, parse time, shuffle, bytes read/written, file counts and node 3 and node 4 headroom. Compare equivalent source boundaries, including retries. Defer final WAL sizing until representative evidence exists. Escalate disk or retention risks immediately.

## 7. Bronze integration and switch

Daily generator runs pass a committed order sample to Raw. A successful Raw run verifies that sample and publishes
the UUID and snapshot ID of each table under `checkpoints/ampere_raw/publications/` while holding the mutation
pool slot. Bronze reads that boundary. A manual Raw run stops after ingestion. The sample checks that CDC has
advanced for orders. Later loads collect events that arrived after the available offsets of another topic.

Bronze applies the latest event per physical key in separate dimensions and facts stages. Bronze and Silver keep
one tracking row per order. Gold derives delivery measures from the timestamps and keeps all eight public schemas.
Trigger the full rebuilds manually in Bronze, Silver, Gold order, with verification between layers.

Keep the parallel schedule paused during manual testing. Test through Gold before switching the Curie target and
enabling cache refresh. At cutover drain the legacy chain before unpausing the new generator. For rollback stop the
new schedule and triggers, restore the previous cache target and reconcile intervening dates.

## 8. Review invariants

- Verify the first run spans multiple triggers and loads every retained event. A second run with no new messages adds no changes. A later run reads only new offsets.
- Interrupt a disposable backfill after one table commits. Restart with the same checkpoint and confirm stable event IDs, ordered updates, delete keys and no duplicate rows.
- Test source recreation and expired history only in disposable storage. Verify bootstrap isolation and the scheduler's recovery procedure.
- Verify independent PostgreSQL snapshot completeness. Check node placement and peak memory during the largest expected backfill.

## 9. Technical references

- [Spark JDBC](https://spark.apache.org/docs/4.1.4/sql-data-sources-jdbc.html) describes the input options.

- [Spark Structured Streaming](https://spark.apache.org/docs/4.1.4/streaming/apis-on-dataframes-and-datasets.html) covers AvailableNow, checkpoint recovery and foreachBatch semantics.
- [Spark Kafka integration](https://spark.apache.org/docs/4.1.4/streaming/structured-streaming-kafka-integration.html) covers starting offsets, data loss and input rate limits.
- [Iceberg Spark writes](https://iceberg.apache.org/docs/latest/spark-writes/) covers MERGE and the Spark extensions.
- [Spark Avro](https://spark.apache.org/docs/4.1.4/sql-data-sources-avro.html) and the [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/3.4/connectors/postgresql.html) describe the wire and source semantics.
