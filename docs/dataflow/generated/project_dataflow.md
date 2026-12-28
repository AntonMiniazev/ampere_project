# Project dataflow

This flowchart shows the high-level layer transitions, the main logic inside each layer, and the engine used between layers.

```mermaid
flowchart LR
    L_SOURCE["Source PostgreSQL<br/>Python, PostgreSQL"]
    L_RAW["Ampere Raw<br/>Spark, Kafka, Iceberg<br/>MinIO<br/>ampere-raw"]
    L_BRONZE["Ampere Bronze<br/>Spark, Iceberg<br/>MinIO<br/>ampere-bronze"]
    L_SILVER["Ampere Silver<br/>dbt, DuckDB, Iceberg<br/>MinIO<br/>ampere-silver"]
    L_GOLD["Ampere Gold<br/>dbt, DuckDB, Iceberg<br/>MinIO<br/>ampere-gold"]
    L_SERVING["Curie<br/>Flight SQL"]

    L_SOURCE -->|"Debezium and Kafka, plus Spark JDBC"| L_RAW
    L_RAW -->|"Spark"| L_BRONZE
    L_BRONZE -->|"dbt and DuckDB"| L_SILVER
    L_SILVER -->|"dbt and DuckDB"| L_GOLD
    L_GOLD -->|"Flight SQL and Curie cache refresh"| L_SERVING
```
