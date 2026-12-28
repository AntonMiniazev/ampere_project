# Ampere data platform

Ampere generates dark-store business data in PostgreSQL and publishes Iceberg datasets on MinIO through Lakekeeper.

```mermaid
flowchart LR
    G[Python generator] --> P[PostgreSQL ampere_source]
    P -->|Debezium and Kafka| R[ampere_raw]
    P -->|Spark JDBC dictionaries| R
    R -->|Spark| B[ampere_bronze]
    B -->|dbt and DuckDB| S[ampere_silver]
    S -->|dbt and DuckDB| A[ampere_gold]
    A -->|Flight SQL| C[Curie]
```

The daily generator runs at 04:15 UTC. Downstream DAGs run after their upstream publication succeeds. Full rebuilds run manually in Bronze, Silver, Gold order after Raw has loaded its inputs.

| Directory | Responsibility |
| --- | --- |
| `docker/ampere_bootstrap` | Source bootstrap, coordinated CDC and Raw resets, and downstream catalog initialization |
| `docker/ampere_generator` | Daily generation and historical backfill |
| `docker/ampere_raw` | Structured Streaming ingestion, JDBC observations and Raw compaction |
| `docker/ampere_bronze` | Spark reconstruction of current source state |
| `docker/ampere_dbt` | Silver facts and dimensions, Gold aggregations, and Iceberg publication |
| `dags` | Airflow orchestration and SparkApplication manifests |
| `tools/contracts` | Iceberg schemas, layout, and publication state |

Branch CI builds changed image folders and publishes candidate digests. The coordinated release workflow promotes verified digests under one tag. Airflow uses `ampere_pipeline_image_tag` for all five packages.

See the [architecture and deployment notes](docs/README.md).
