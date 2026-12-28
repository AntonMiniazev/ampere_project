# Source generation and backfills

The daily generator runs at 04:15 UTC and triggers Source to Raw after a committed batch. Raw verifies one order sample before publishing its snapshot boundary for Bronze.

For historical generation, run `ampere__source__generators__backfill` for the inclusive date range. Allow Debezium to deliver the captured changes, then run `ampere__raw__source_to_iceberg` manually. If more events arrive, rerun Raw to resume from its native checkpoints. A manual Raw run ends after ingestion.

To initialize downstream history, trigger `ampere__bronze__raw_to_iceberg__full_rebuild`, `ampere__silver__dbt_duckdb__full_rebuild` and `ampere__gold__dbt_duckdb__full_rebuild` in that order. Verify publication before starting the next layer. Bootstrap reset scopes delete data and require a separate decision.

See [Raw architecture](../docker/ampere_raw/ampere_raw_architecture.md) for checkpoint and reset behavior.
