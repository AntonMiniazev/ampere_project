# Ampere source to Raw Iceberg

Task 10 design and review guide · 2026-12-18

Build a parallel path from `ampere_db.ampere_source` through PostgreSQL logical decoding, Debezium, Avro on Kafka and a dedicated SparkApplication to Iceberg on MinIO via Lakekeeper. Prove recoverable publication before connecting a separate Bronze reader. Keep the current generator, legacy warehouse, four legacy layer definitions, daily triggers and Bronze through Curie unchanged during development.

**Decision · Option 1.** Spark consumes Kafka, deserializes Avro and writes typed CDC events to Raw Iceberg. No Iceberg Sink. Bohr has deployed Apicurio Registry and configured `ampere-source-cdc-pg18` with Avro converters, retaining the `ampere_source_cdc` topic prefix.

The connector captures nine business tables using `snapshot.mode=initial`, followed by incremental WAL changes. The remaining seven business tables are ingested through PostgreSQL snapshots.

Ampere owns the source model, schema resolution, mapping, validation, publication and downstream contract. Raw preserves typed change history, while Bronze reconstructs business state. Avro registration, initial snapshot delivery and sample deserialization have been verified. Spark-based Avro decoding and end-to-end Raw publication remain to be implemented and validated.

```text
PostgreSQL Source (9 CDC tables)
        |
        | Initial snapshot + WAL
        v
Debezium + Avro converters
        |                     |
        | Binary events       | Schema registration
        v                     v
Kafka                  Apicurio Registry
        |                     |
        | Bounded reads       | Writer schema resolution
        v                     v
Spark Raw Job <---------------+
        ^
        | PostgreSQL snapshots (7 tables)
        |
        +-- Decode
        +-- Project
        +-- Validate
        +-- Publish
        |
        v
Raw Iceberg (typed change history)
        |
        v
Bronze (state reconstruction)
```

## 1. Current implementation status

| Component | Current state | Consequence |
| --- | --- | --- |
| PostgreSQL CDC | Nine business tables are included in the `ampere_source_cdc` publication and connector configuration. | Capture the nine configured business topics and transaction metadata. |
| Bootstrap | Bootstrap v1.2.6 restores CDC table privileges, resets the CDC epoch and starts the connector with `snapshot.mode=initial`. | Use Debezium snapshot events as the initial CDC baseline. |
| Initial snapshot | Successfully completed for the current source epoch. | Existing dimension rows are available as `op=r` events in Kafka. |
| Incremental generator | Successfully executed after bootstrap. | Incremental CDC events are available for Raw development and validation. |
| Apicurio Registry | Deployed with automatic Avro schema registration. | Resolve writer schemas by the global ID embedded in each Kafka record. |
| Kafbat | Avro deserialization through Apicurio has been verified. | Producer serialization and sample schema resolution work. Spark decoding requires independent validation. |
| Spark Raw | Bounded Kafka reader and source-derived table specifications are implemented. The current projector is JSON-specific. | Retain the reader and contract abstractions. Replace JSON decoding with native Avro decoding. |
| Iceberg publication | Not yet implemented in the new Raw package. | Implement and validate recoverable publication before connecting Bronze. |
| Legacy pipeline | Remains unchanged. | Preserve isolation until the new pipeline passes reconciliation and recovery checks. |

### Source inventory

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
| Column names, order, precision, nullability and ordered primary keys | `docker/ampere_bootstrap/model/persistence/schema.py::build_schema` | Generate the `ampere_raw` layer in `tools/contracts/ampere_tables.json` v8 with `uv run --frozen python -m tools.contracts.generate_ampere_raw`. Compare it with the live PostgreSQL catalog before accepting an epoch or schema change. |
| Kafka key, value and transaction writer schemas | Apicurio artifacts registered by the source converters | Resolve by the ID in each record and validate the Debezium envelope and business mapping. Retain the exact writer schemas for replay. |
| Capture policy | `docker/ampere_raw/configs/default.yaml` and optional environment overlay | `config.py::load_config` rejects unknown fields, missing tables, conflicting settings and unsupported types once at startup. |
| Credentials, endpoints and run arguments | Existing environment and mounted Secret references, Airflow request or explicit notebook inputs | The entrypoint resolves connections and validates the request. No secrets in defaults, plans or notebook outputs. |

Keep the v8 `ampere_raw` layer in the shared contract. The contract generator owns an explicit capture policy covering nine CDC tables and seven PostgreSQL snapshot tables. Do not implicitly assign newly introduced business tables to WAL capture.

Run the generator with `--check` to detect drift. Package the resolver and contract with Raw. Keep bootstrap out of the Spark runtime.

Use immutable `TableSpec` values for physical keys, business types, ingestion policy and target projection. Keep Avro protocol fields in the decoder. Never upload the Iceberg contract to Registry or duplicate writer schemas in YAML.

Raw stores typed business columns together with `_op`, `_event_id` and `_source_order`. Original Kafka key and value bytes are transient processing inputs and are not part of the persisted business contract.

Registry compatibility controls what producers can register. Ampere separately checks keys, nullability, precision, scale, logical types and field naming against the source and target. Review additive changes before evolving Iceberg. Block unapproved changes, including key or encoding changes. Pin the contract fingerprint, mapping and policy versions alongside the writer schemas in each capture. Preserve mappings for pending plans. No automatic DDL from Kafka.

## 3. Python design and local exploration

The archived `models.py` duplicated logic through parallel table-specific and generic projections plus independent schema and key lists. Use objects where they own state or dependencies. Keep small Spark column expressions as functions. Avoid a class per table, an abstract reader hierarchy or a second notebook implementation.

| Proposed unit | Responsibility and explicit inputs |
| --- | --- |
| `config.py`, `contracts.py` | Load immutable `RawConfig` and a registry of `TableSpec` values. No Spark session or network access. |
| `planning.py` | Adapt the archived `TopicRange` and `CapturePlan` here. Validate bounds against observed topic metadata once and freeze a defensive copy of nested maps. |
| `connections.py`, `readers.py` | Build a `KafkaReader` with an injected session and connection options. Its read method takes a planned topic range. Adapt the archived bounded reader for replay. |
| Registry client and Avro decoder | Inject a read-only schema resolver into planning. Accept an offline fixture resolver for notebooks. Build native Spark expressions from verified wire metadata. |
| `models.py` | A `CdcProjector(spec)` builds a single projection for a supplied DataFrame. It returns typed fields, transient evidence and errors. It neither starts Spark nor performs actions. |
| `validation.py` | A capture validator checks transaction completeness and affected temporal keys across projected frames. Return a compact report. Keep field checks in the projection and write checks in the publisher. |
| `writers.py` | An `IcebergPublisher` owns catalog access, pending plans, idempotent table writes and the final publication. |
| `main.py` | Construct `RawJob(reader, validator, publisher, specs)` once. Load or resume the plan, project, validate and publish. Only the creator closes a session. |

### Binary Avro to typed columns

1. Keep Kafka keys and values binary until decoding. The deployed Apicurio converters use global IDs, `Default4ByteIdHandler` and disabled schema ID headers. The expected wire format is a magic byte (`0x00`), followed by a four-byte big-endian global ID and the Avro datum. Verify this framing against actual Kafka records before accepting the decoder implementation. Validate framing independently for each non-null key and value. Route null values around Avro decoding and retain Kafka coordinates for reconciliation.
2. For each bounded read, collect only distinct schema identifiers and topic/side metadata with a cardinality limit. Resolve each once on the planning client and cache by Registry identity and ID. Verify artifact, references and fingerprint. Save the exact schema bundle or immutable reference for retries. Fail closed on unknown IDs, bad framing, unavailable required schemas or a changed fingerprint. Never substitute the latest schema. Resolve writer schemas together with all required Avro schema references. Construct a self-contained schema suitable for Spark `from_avro`. Cache resolved schemas on the driver and avoid Registry requests from executor-side row processing.
3. Strip framing with Spark binary expressions. Use Spark SQL `from_avro` with the actual writer schema and fail-fast decoding. For mixed versions, filter by ID before decoding each branch, normalize to the same typed projection and union by name. Handle key and value versions independently. Apply the same discipline to the transaction topic. Check Avro unions, precise decimals, epoch-day dates, timestamp units and timezone-free semantics against source examples. Avoid double conversion when Spark already returns the target type.
4. Replace the JSON-specific parsing in `models.py`. Reuse field checks and the projector interface where useful. Compare complete keys with after images, preserve delete keys, distinguish tombstones and retain transaction evidence until §5 passes. Write only the v8 target projection.

**Exploration.** On Windows DEV with VS Code and uv, adapt `spark_model_check.ipynb` to use sanitized framed tracking fixtures and a local schema bundle without services. Include two writer versions and an invalid ID. In `spark_validation.ipynb`, reuse the same logic with Spark Connect on a small verified Avro range. The earlier tracking offset 132371 belongs to JSON. Keep checks together at the end of each guide. Live checks stay read-only unless authorized.

**Cost model.** Use Spark expressions without Python row loops, UDFs, JSON round trips, per-record HTTP or collecting business rows. Inspect the physical plan and measure schema discovery, decoding and repeated scans. Persist reused projections only if justified and release after writing. Compare equivalent JSON and Avro samples before claiming savings.

## 4. Raw contract and execution model

### D1. Ordered changes, including deletes

Bronze reconstructs state. Preserve each distinct change in Raw, including intermediate assignment, pickup and delivery updates to one order. Use source columns plus the three v8 event fields. Their storage type is string. Choose a canonical sortable encoding for `_source_order` and check that lexical ordering matches source order before writes. Require evidence for the encoding before committing the schema.

| Field | Purpose |
| --- | --- |
| `_op` | Distinguish baseline reads, inserts, updates and deletes. A delete retains the full physical key. Non-key fields may be null. |
| `_event_id` | Identify the same logical event across retries and redelivery at a different Kafka offset. See §5. |
| `_source_order` | Order events for the same key within and across commits. Verify a sortable commit position and intra-transaction ordinal, with baseline rows preceding live changes. Never sort by business date or arbitrary event ID. |

Insert unseen events only. Reject identity conflicts and ambiguous ordering. Bronze applies the latest event per physical key before filtering deletes. Keep an ordering guard for deleted keys so a replay cannot resurrect them. Isolate epochs and rebuild state on a new baseline. Keep run IDs, mapping versions, offsets, transaction counts and Iceberg references in control tables. Drop schema IDs, wire bytes and validation flags before writing.

### D2. Nine CDC tables and seven PostgreSQL snapshots

| Input | Tables | Treatment |
| --- | --- | --- |
| CDC facts | orders, order_product, order_status_history, payments, delivery_tracking | Consume initial snapshot events, if present, and all subsequent committed changes. |
| CDC dimensions | products, costing, clients, delivery_resource | Consume the initial Debezium snapshot and all subsequent committed changes. Preserve physical keys and intermediate updates. |
| Mutable PostgreSQL snapshots | assortment, delivery_costing | Read complete table snapshots and detect observed inserts, updates and removals. |
| Reference PostgreSQL snapshots | stores, zones, product_categories, delivery_type, order_statuses | Read complete table snapshots and detect observed changes. |

The nine CDC tables are captured through the existing PostgreSQL publication and Debezium connector with `snapshot.mode=initial`. No separate JDBC baseline is required for these tables.

The seven non-CDC tables are ingested through consistent PostgreSQL snapshots. Record their observation time separately from the CDC boundary. Do not represent independently observed snapshots as an atomic WAL-aligned source state without additional consistency evidence.

Validate complete reads and unique physical keys before comparing snapshots against the last published state. Emit baseline rows once, followed by observed inserts, changed values and key-only removals. Reuse unchanged Iceberg snapshots.

A failed or incomplete read must never imply deletion. Confirm unexpected empty snapshots before accepting mass removals.

Snapshot history represents differences between observations and does not guarantee preservation of intermediate changes. Promote a table to CDC if complete mutation history becomes a business requirement.

Keep Registry history through bootstrap resets. Treat every destructive source bootstrap and Kafka topic recreation as a new source epoch. Never combine events from different epochs without an explicit reconciliation procedure.

### D3. One independent SparkApplication per Raw run

Debezium streams committed PostgreSQL changes into Kafka. Each Raw invocation catches up from the last accepted publication, regardless of how many times the generator ran or which process wrote the changes. Raw needs no generator success signal, request ID, date range or ledger lookup. Omit the archived `CapturePlan.generator_run_id` requirement. Use a Raw capture ID for retries.

```text
Raw invocation → resume pending plan or load last published offsets
→ establish a complete transaction boundary and observe dictionaries
→ read bounded Kafka ranges → resolve writer schemas → decode → validate → write changed Iceberg tables
→ publish snapshot references and next offsets → exit
```

| Since the previous publication | Expected outcome |
| --- | --- |
| Several source commits, including updates to older orders | Preserve each distinct change in order. Never filter by business date or collapse intermediate updates. |
| No new CDC rows but a dictionary changed | Publish the verified dictionary differences. |
| No business changes | Record a successful no-op after verifying catch-up. Reuse table references and advance only verified control positions. |
| Writes continue during capture | Freeze a finite complete boundary. Leave later transactions for the next run. |
| Missing history, ambiguous delivery or incomplete transaction | Stop without advancing published offsets. Report the affected boundary and retry or recover under §5. |

For example, two separate commits may assign and then update tracking for order 42 between Raw runs. One run captures both changes. A second run with no further changes writes no duplicate rows. A later correction to order 42 is still eligible.

## 5. Boundaries, replay and publication

### Establish the baseline

1. Establish a new Raw epoch corresponding to the current source bootstrap and Kafka topic generation. Record the source identity, topic IDs, partition inventory, verified initial offsets, Registry identity, wire format and contract fingerprint.

2. Consume the initial Debezium snapshot produced by `snapshot.mode=initial`. Baseline rows are represented by `op=r` events. Do not perform an additional PostgreSQL JDBC seed for CDC tables.

3. Verify snapshot completion and reconcile baseline coverage against bootstrap evidence. Validate unique physical keys within the accepted baseline and confirm that the required initial Kafka ranges remain available. Do not infer baseline completeness solely from current topic offsets.

4. Process subsequent `c`, `u` and `d` events in source order. Initial snapshot events must precede incremental changes for the corresponding physical keys. Validate snapshot events separately from transactional CDC events because snapshot reads do not necessarily contain transaction metadata.

5. Establish the initial PostgreSQL observations for the seven non-CDC tables independently. Record their observation time and publish their baseline rows using the same Raw event contract.

6. Publish the initial Raw state only after validating baseline coverage and the complete transaction boundary of any included incremental changes. Record the accepted Iceberg snapshot references and next Kafka offsets.

7. On missing initial history, expired Kafka offsets, unexpected topic recreation or an invalidated source epoch, stop without advancing published offsets. Coordinate an explicit recovery procedure. Never reset the source or connector automatically.

The initial snapshot establishes source state at the beginning of the captured history. It does not reconstruct mutations that occurred before that snapshot.

### Prove each capture

- Establish a finite source WAL target for this Raw run. Verify connector delivery through that target before accepting a quiet result. Choose a complete transaction boundary covering the target and derive consistent per-partition ends, including transaction metadata. Never advance past an excluded record. Prove this under concurrent writes, lag and zero business writes before automation. An empty poll, heartbeat or elapsed delay alone is insufficient.
- Track each data partition and the transaction topic. For partition 0, `[100,105)` starts at 100 and resumes at 105. Gaps can occur. Never infer event counts by subtraction or compare offsets across partitions. Require stable key partitioning and fail on lost history, recreated topics or unexpected partitions.
- Reconcile complete transactions against END counts per collection and total before publication. Row and END IDs can have different WAL suffixes for the same PostgreSQL transaction number (work log 463). Match within one source, epoch and unambiguous transaction window. Account separately for recognized logical messages. Hold incomplete transactions and reject ambiguous matches. Never publish half a commit. On incomplete delivery, hold publication and re-establish a complete boundary before freezing a new plan.
- Decode `r/c/u` from the after image and `d` from the Kafka key with any available before fields. Count a null Kafka value as a tombstone only. Reject unexpected truncation, unknown operations or invalid keys. Check baseline reads separately from transactional records.
- Distinguish physical retries by epoch, topic ID, partition and offset from connector redelivery at a different offset. Verify a stable source identity using transaction, WAL position, order within transaction, table, operation and key against replay samples. Reject conflicting payloads. Keep deduplication evidence across runs and prevent stale retries from reversing newer changes.
- Validate initial snapshot events independently of transactional END counts. Snapshot events must not be rejected solely because transaction metadata is absent.
- Accept `before=null` for valid update events. PostgreSQL `REPLICA IDENTITY DEFAULT` does not guarantee a complete previous row image.
- Use the Kafka key as the authoritative physical key for delete events. Do not require a complete before image.
- Retain Kafka coordinates and resolved writer schema IDs as transient validation evidence until publication succeeds.
- Preserve every distinct business mutation. Do not collapse multiple updates to the same physical key within a capture.
- Do not require the generator to finish before Raw starts. Capture completeness is determined by the accepted source and Kafka boundaries.

### Publish and recover

Use isolated `raw_control.capture_plans` and `raw_control.publications`. Persist an immutable plan with predecessor, epoch, source boundary, versions, input references and ranges before business writes. Serialize writers. Reuse the plan on retry. Never silently substitute a newer input.

Each Iceberg table commits separately. Record each table's exact snapshot ID or an explicit empty result. Reuse the previous reference for unchanged tables. Verify uncertain writes before retrying. Commit one publication last with all table references, counts and next offsets, rejecting a stale predecessor. Readers resolve one completed publication and use its pinned snapshots. Reading current table heads can expose a partial run. On lost acknowledgment check for the existing publication first. A verified quiet run can advance progress without creating data files.

Retain referenced snapshots and inputs through downstream consumption and recovery. Back up Registry ID mappings, writer schemas, Iceberg data, metadata, control state and matching resume positions separately after the load works. Restore into an isolated warehouse and replay from the saved boundary. Check for missing and duplicate changes. Size Kafka retention for backup age, outage, restore and catch-up. A slot failure, expired input or unknown epoch blocks progress. Preserve existing data and coordinate recovery with Bohr.

## 6. Deployment and operations

Use a dedicated SparkApplication image and template with `SafeSparkKubernetesOperator`. Keep the existing Spark ETL image intact. The current Raw Dockerfile targets Spark 4.1.0 and Scala 2.13 and does not explicitly install Spark Avro. Verify and supply the matching `org.apache.spark:spark-avro_2.13:4.1.0` module for local Spark and the application image. Bohr verifies the corresponding Spark Connect server module. Verify read-only Registry access from each planning client, including Windows DEV and the cluster driver. Check the chosen Spark, Scala, Kafka SQL connector, Iceberg runtime and Python versions together on both driver and executors. Verify Kafka, catalog and object storage access and any baseline PostgreSQL access independently. A successful Spark Connect notebook covers only its own server.

Connection references to verify before use

- Kafka `ampere-cdc`, Connect `ampere-cdc-connect`, endpoint `ampere-cdc-kafka-bootstrap.ampere.svc:9094`, mutual TLS Secrets `ampere-source-spark` and `ampere-cdc-cluster-ca-cert` mounted read-only. Use unique read groups under `ampere-source-spark-`.
- Debezium connector `ampere-source-cdc-pg18` is configured for Avro serialization and `snapshot.mode=initial`. Retain the slot, publication and topic prefix `ampere_source_cdc`. Consume the nine configured business topics and `ampere_source_cdc.transaction`.
- Apicurio Registry endpoint: `https://apicurio-registry.ampere.svc:8443/apis/registry/v3`. Use read-only Registry credentials and trusted CA material supplied through mounted Kubernetes resources. Verify access from the Raw Spark driver independently of Kafka Connect and Kafbat.
- Resolve schemas on the Spark driver. Executors receive the resolved schema definitions required for native Avro decoding and do not require direct Registry access.
- PostgreSQL JDBC access is required for the seven snapshot tables and source reconciliation, not for seeding CDC tables.
- Verify a dedicated Lakekeeper warehouse and non-overlapping MinIO location before writing. Treat `s3://ampere-raw/` as a candidate only. Verify ownership, ACLs and catalog `iceberg_ampere_raw` and namespaces `ampere_raw` and `raw_control`. Never reuse legacy transfer state, offsets, checkpoints or storage paths.

Keep validation manual. Allow independent Raw invocations with one active publisher. Resume pending work before planning fresh ranges. No automatic Bronze trigger. Monitor slot lag and disk independently from Kafka retention and consumer lag. Report run ID, epoch, offsets, operation counts, rejected rows, duplicates, timings and Iceberg references without payloads. Pause new publication on failure and retain the last accepted boundary. Continue monitoring retention while paused.

### 6.1 Performance comparison

Compare representative legacy and v2 workloads by orders, lines, updates, elapsed time, WAL bytes, full-page images, checkpoints, container writes, net growth, peak retained WAL and recovery time. Normalize MiB per 1,000 orders and account for concurrent work. Measure Spark CPU, parse time, shuffle, bytes read/written, file counts and node4 headroom. Compare equivalent source boundaries, including retries. Defer final WAL sizing until representative evidence exists. Escalate disk or retention risks immediately.

## 7. Bronze integration and switch

Implement a separate reader only after approval. Checkpoint accepted Raw publications independently. Replace legacy batch filters, transfer acknowledgments and sequence guards. Do not generate synthetic `_batch_id`, `_batch_sequence`, `_source_row_id` or `_change_id` in new Raw. Preserve the legacy layer definitions and jobs.

Project tracking pickup and delivery from their non-null timestamps into the expected status events (1 pick up, 2 delivery). Deduplicate repeated milestones and handle timestamp corrections and removals. Check status joins, product lineage, delivery type, snapshot dates and point-in-time cost joins. Verify business schemas, grain and totals. Compare incremental Bronze with a full rebuild from the same v2 boundary. Independent generators may produce different orders.

Run a shadow Bronze through Gold comparison and verify Curie refresh compatibility in isolation. Record the final old checkpoint and the new accepted publication. Require a separately approved switch with one downstream trigger owner. On rollback disable the new trigger, return to the preserved legacy chain and reconcile intervening dates before resuming. A successful Raw run alone never authorizes cutover.

## 8. Review invariants

- **R1 Isolation.** Independent storage, credentials by reference, checkpoints and trigger ownership.
- **R2 Fidelity.** Cover all 16 business tables with complete physical keys, source types and justified metadata only.
- **R3 Completeness.** Prove baseline, transaction boundaries, late updates, deletes and SCD2 corrections.
- **R4 Recovery.** Partial commits and acknowledgment loss yield one accepted result. Missing history blocks publication.
- **R5 Compatibility.** Demonstrate incremental and rebuilt Bronze equivalence and downstream compatibility before switching.
- **R6 Operability.** Demonstrate offline exploration, live reconciliation, replay, restore and actionable lag reporting.

Review actual changes by severity with milestone, invariant, file and line, consequence, smallest correction and one useful verification. Distinguish notebook examples, deployed evidence and end-to-end success.

## 9. Task 10 roadmap

| Milestone | Deliverable | Exit evidence |
| --- | --- | --- |
| M0 | CDC infrastructure and Avro readiness | Nine CDC tables, initial snapshot, incremental generator and sample Avro deserialization verified. |
| M1 | Typed configuration and source-derived specs | Contract reflects nine CDC tables and seven PostgreSQL snapshot tables. |
| M2 | Binary Kafka reader | Bounded reads return actual Avro keys, values and Kafka coordinates without JSON conversion. |
| M3.1 | Wire framing and Registry resolution | Global IDs extracted from actual Kafka records. Writer schemas and references resolved and cached. |
| M3.2 | Native Avro decoder | Spark `from_avro` decodes actual writer schemas, including mixed versions and logical types. |
| M3.3 | Typed CDC projection | Initial reads, inserts, updates, deletes and tombstones handled correctly using shared table specifications. |
| M3.4 | Capture planning and completeness | Frozen ranges, source epoch validation, baseline coverage and complete transaction boundaries verified. |
| M3.5 | PostgreSQL snapshot ingestion | Seven snapshot tables reconciled, including observed updates and removals. |
| M4 | Idempotent Iceberg publication | Retry after a partial write produces one accepted publication. Restore and replay verified. |
| M5 | Packaging and orchestration | Independent SparkApplication and Airflow execution with restart and lag handling demonstrated. |
| M6 | Readiness review | Performance comparison, reconciliation and separate Bronze migration proposal with rollback. |

## 10. Technical references

- [Debezium Avro converters](https://debezium.io/documentation/reference/configuration/avro.html) and [Apicurio serialization](https://www.apicur.io/registry/docs/apicurio-registry/3.0.x/getting-started/assembly-configuring-kafka-client-serdes.html) describe registration and configurable ID encoding.
- [Spark Avro](https://spark.apache.org/docs/4.1.0/sql-data-sources-avro.html) covers the module and schema argument for binary decoding.

- [Spark Kafka integration](https://spark.apache.org/docs/4.1.0/streaming/structured-streaming-kafka-integration.html) covers binary records, explicit offsets and client packaging.
- [Iceberg Spark queries](https://iceberg.apache.org/docs/latest/spark-queries/) covers reading a pinned snapshot.
- [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/3.4/connectors/postgresql.html) covers logical decoding, snapshots and transaction metadata. Verify deployed versions before implementation.
