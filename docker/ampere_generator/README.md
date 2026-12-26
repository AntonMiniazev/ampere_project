
## Weekly backfill

One Airflow run covers the inclusive date range. Each transaction ends on
`execution.commit_weekday` (Sunday by default, Monday is 0) or the last requested
date, whichever comes first. January 2026 commits on January 4, 11, 18, 25 and 31.
After each commit Debezium can publish the completed dates while generation continues.
Retry the same range to resume at the first uncommitted date. Daily generation still
commits one business date.

Within a buffered date the writer combines compatible store mutations by lifecycle
phase. Generated IDs require ordered INSERT RETURNING. PostgreSQL COPY streams order
lines, status history, tracking inserts and payments on the same connection when
no returned images are required. The SQL batch size defaults to 1,024 rows.
It bounds SQL batches and the Python row buffer for COPY. Buffer flushes stay in
the surrounding transaction and do not advance the weekly commit boundary.
