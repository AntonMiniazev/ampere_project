# Airflow DAG orchestration

Generated from the DAG definitions and `docs/dataflow/dataflow.yml`. The diagram shows configured handoffs independent of live pause state.

The scheduled generator starts daily ingestion and publication. Run each full rebuild separately in Bronze, Silver, Gold order. Curie refresh is controlled by the cache cutover flag.

```mermaid
flowchart TD
    START(["Scheduled daily start<br/>04:15"])
    D_AMPERE__BRONZE__RAW_TO_ICEBERG__DAILY["bronze<br/>raw_to_iceberg<br/>daily<br/>schedule: upstream or manual"]
    D_AMPERE__BRONZE__RAW_TO_ICEBERG__FULL_REBUILD["bronze<br/>raw_to_iceberg<br/>full_rebuild<br/>schedule: manual"]
    D_AMPERE__BRONZE__SPARK_STREAMING__TEST["bronze<br/>spark_streaming<br/>test<br/>schedule: manual / triggered"]
    D_AMPERE__CURIE__CACHE__DAILY["curie<br/>cache<br/>daily<br/>schedule: upstream or manual"]
    D_AMPERE__GOLD__DBT_DUCKDB__DAILY["gold<br/>dbt_duckdb<br/>daily<br/>schedule: upstream or manual"]
    D_AMPERE__GOLD__DBT_DUCKDB__FULL_REBUILD["gold<br/>dbt_duckdb<br/>full_rebuild<br/>schedule: manual"]
    D_AMPERE__HOUSEKEEPING__ICEBERG_METADATA__WEEKLY["housekeeping<br/>iceberg_metadata<br/>weekly<br/>schedule: manual / triggered"]
    D_AMPERE__RAW__SOURCE_TO_ICEBERG["raw<br/>source_to_iceberg<br/>schedule: manual / triggered"]
    D_AMPERE__SILVER__DBT_DUCKDB__DAILY["silver<br/>dbt_duckdb<br/>daily<br/>schedule: upstream or manual"]
    D_AMPERE__SILVER__DBT_DUCKDB__FULL_REBUILD["silver<br/>dbt_duckdb<br/>full_rebuild<br/>schedule: manual"]
    D_AMPERE__SOURCE__GENERATORS__BACKFILL["source<br/>generators<br/>backfill<br/>schedule: manual / triggered"]
    D_AMPERE__SOURCE__GENERATORS__DAILY["source<br/>generators<br/>daily<br/>schedule: 15 4 * * *"]
    D_AMPERE__SOURCE__GENERATORS__INIT["source<br/>generators<br/>init<br/>schedule: manual / triggered"]

    START --> D_AMPERE__SOURCE__GENERATORS__DAILY
    D_AMPERE__BRONZE__RAW_TO_ICEBERG__DAILY -->|"both Bronze stages published; does not wait"| D_AMPERE__SILVER__DBT_DUCKDB__DAILY
    D_AMPERE__GOLD__DBT_DUCKDB__DAILY -->|"Gold published and cache cutover enabled; does not wait"| D_AMPERE__CURIE__CACHE__DAILY
    D_AMPERE__RAW__SOURCE_TO_ICEBERG -->|"daily generation with CDC sample verified; does not wait"| D_AMPERE__BRONZE__RAW_TO_ICEBERG__DAILY
    D_AMPERE__SILVER__DBT_DUCKDB__DAILY -->|"Silver published; does not wait"| D_AMPERE__GOLD__DBT_DUCKDB__DAILY
    D_AMPERE__SOURCE__GENERATORS__DAILY -->|"upstream success; does not wait"| D_AMPERE__RAW__SOURCE_TO_ICEBERG

    D_AMPERE__BRONZE__RAW_TO_ICEBERG__FULL_REBUILD:::manual
    D_AMPERE__SILVER__DBT_DUCKDB__FULL_REBUILD:::manual
    D_AMPERE__GOLD__DBT_DUCKDB__FULL_REBUILD:::manual
    D_AMPERE__SOURCE__GENERATORS__INIT:::manual
    classDef manual fill:#dbeafe,stroke:#2563eb,color:#111827,stroke-dasharray: 4 3
```

## DAG Inventory

| DAG | Schedule | Tags | Source file |
|---|---|---|---|
| `ampere__bronze__raw_to_iceberg__daily` | upstream or manual | generation:v2, format:iceberg, layer:bronze, system:raw_to_iceberg, mode:daily | `dags/my_dags/ampere__bronze__raw_to_iceberg__daily.py` |
| `ampere__bronze__raw_to_iceberg__full_rebuild` | manual | generation:v2, format:iceberg, layer:bronze, system:raw_to_iceberg, mode:full_rebuild | `dags/my_dags/ampere__bronze__raw_to_iceberg__full_rebuild.py` |
| `ampere__bronze__spark_streaming__test` | manual / triggered | layer:bronze, format:iceberg, system:spark, mode:test | `dags/my_dags/ampere__bronze__spark_streaming__test.py` |
| `ampere__curie__cache__daily` | upstream or manual | generation:v2, format:iceberg, layer:curie, system:cache, mode:daily | `dags/my_dags/ampere__curie__cache__daily.py` |
| `ampere__gold__dbt_duckdb__daily` | upstream or manual | generation:v2, format:iceberg, layer:gold, system:dbt_duckdb, mode:daily | `dags/my_dags/ampere__gold__dbt_duckdb__daily.py` |
| `ampere__gold__dbt_duckdb__full_rebuild` | manual | generation:v2, format:iceberg, layer:gold, system:dbt_duckdb, mode:full_rebuild | `dags/my_dags/ampere__gold__dbt_duckdb__full_rebuild.py` |
| `ampere__housekeeping__iceberg_metadata__weekly` | manual / triggered | layer:housekeeping, format:iceberg, system:spark, mode:weekly, generation:v2 | `dags/my_dags/ampere__housekeeping__iceberg_metadata__weekly.py` |
| `ampere__raw__source_to_iceberg` | manual / triggered | layer:raw, system:spark, generation:v2 | `dags/my_dags/ampere__raw__source_to_iceberg.py` |
| `ampere__silver__dbt_duckdb__daily` | upstream or manual | generation:v2, format:iceberg, layer:silver, system:dbt_duckdb, mode:daily | `dags/my_dags/ampere__silver__dbt_duckdb__daily.py` |
| `ampere__silver__dbt_duckdb__full_rebuild` | manual | generation:v2, format:iceberg, layer:silver, system:dbt_duckdb, mode:full_rebuild | `dags/my_dags/ampere__silver__dbt_duckdb__full_rebuild.py` |
| `ampere__source__generators__backfill` | manual / triggered | layer:source, system:postgres, mode:backfill, generation:v2 | `dags/my_dags/ampere__source__generators__backfill.py` |
| `ampere__source__generators__daily` | 15 4 * * * | layer:source, system:postgres, mode:daily, generation:v2 | `dags/my_dags/ampere__source__generators__daily.py` |
| `ampere__source__generators__init` | manual / triggered | layer:source, system:postgres, mode:init, generation:v2 | `dags/my_dags/ampere__source__generators__init.py` |

## Cross-DAG Triggers

| Source DAG | Target DAG | Task | Condition |
|---|---|---|---|
| `ampere__bronze__raw_to_iceberg__daily` | `ampere__silver__dbt_duckdb__daily` | `trigger__silver__daily` | both Bronze stages published; does not wait |
| `ampere__gold__dbt_duckdb__daily` | `ampere__curie__cache__daily` | `trigger__curie__daily` | Gold published and cache cutover enabled; does not wait |
| `ampere__raw__source_to_iceberg` | `ampere__bronze__raw_to_iceberg__daily` | `trigger__bronze__daily` | daily generation with CDC sample verified; does not wait |
| `ampere__silver__dbt_duckdb__daily` | `ampere__gold__dbt_duckdb__daily` | `trigger__gold__daily` | Silver published; does not wait |
| `ampere__source__generators__daily` | `ampere__raw__source_to_iceberg` | `trigger__raw__source_to_iceberg` | upstream success; does not wait |
