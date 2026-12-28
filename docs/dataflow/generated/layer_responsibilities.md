# Layer responsibilities

| Layer | Status | Engine | Storage | Catalog | Responsibility |
|---|---|---|---|---|---|
| Source PostgreSQL | implemented | Python, PostgreSQL | - | - | Generate batches and commit business rows. Debezium streams committed changes to Kafka. |
| Ampere Raw | implemented | Spark, Kafka, Iceberg | MinIO | ampere-raw / ampere_raw | Merge CDC events from nine topics and append changes from seven JDBC observations. |
| Ampere Bronze | implemented | Spark, Iceberg | MinIO | ampere-bronze / ampere_bronze | Reconstruct current rows by physical key from pinned Raw snapshots. |
| Ampere Silver | implemented | dbt, DuckDB, Iceberg | MinIO | ampere-silver / ampere_silver | Publish facts and dimensions, affected order slices and client lifecycle history. |
| Ampere Gold | implemented | dbt, DuckDB, Iceberg | MinIO | ampere-gold / ampere_gold | Recompute complete months and publish eight analytical tables. |
| Curie | gated | Flight SQL | - | - | Refresh cache from the Gold publication when enabled. |
