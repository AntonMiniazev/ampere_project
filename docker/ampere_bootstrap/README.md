# Ampere bootstrap v2

This package provisions a PostgreSQL source schema for Ampere generator v2. It loads static dictionaries and generates repeatable clients, couriers, and store assortments. Orders and their lifecycle tables start empty.

- `model/configs/` contains the default YAML policy.
- `model/seed/` loads packaged CSV dictionaries and builds source rows using independent random streams. The CSVs use the shared bootstrap's catalog as the starting point.
- `model/persistence/` defines the source tables, foreign keys, CDC keys, and transactional bootstrap.
- `tests/` verifies policy resolution, seed data, and schema behavior.

## Run locally

Bootstrap reads PostgreSQL coordinates from `target:` in its own packaged `model/configs/default.yaml`. Use `--config` to supply a different bootstrap target file. Supply `PGUSER` and `PGPASSWORD` through `.env` or the process environment. A supplied `postgresql+psycopg` `DATABASE_URL` must use the configured host, port, and database in local YAML mode.

```bash
uv run --locked --package ampere_bootstrap --env-file .env python -m ampere_bootstrap --check
```

`--check` validates settings and generates seed rows without connecting. Override YAML defaults with `--policy path/to/settings.yaml`. The environment variables `PROJECT_START_DATE`, `N_OF_INIT_CLIENTS`, `N_DELIVERY_RESOURCE`, and `AMPERE_BOOTSTRAP_SEED` take precedence.

If the source tables already exist, the bootstrap leaves them in place. To recreate and reseed the Ampere tables in the selected schema, add `--reset` and answer `Y`. This also clears the generator's batch history for that source so a new run can start from the first date. PostgreSQL blocks reset when outside objects depend on the Ampere tables.

## Container

From the repository root, build with `docker build -f docker/ampere_bootstrap/Dockerfile -t ampere-bootstrap:local .`. For Kubernetes, pass `--target-from-env` and inject `PGHOST`, `PGPORT`, `PGDATABASE`, and `SCHEMA_INIT` into the pod. Use the existing Secret references for `PGUSER` and `PGPASSWORD`.

## Tests

Run `uv run --locked --package ampere_bootstrap pytest docker/ampere_bootstrap/tests` from the repository root. Set `AMPERE_BOOTSTRAP_TEST_DATABASE_URL` to a disposable PostgreSQL instance with a role that can create databases. The transactional test creates and removes its own database.

## CDC boundary

PostgreSQL stores the initial business rows. The bootstrap creates primary keys for the v2 tables, including `payments(order_id)` and `delivery_tracking(order_id)`, and stores the selected `orders.delivery_type_id` for restart recovery. Delivery tracking stores one current row with assignment, pickup, and delivery timestamps. Existing development schemas with the old two-row layout need a confirmed reset or a separate data migration. The default bootstrap uses PostgreSQL only. The opt-in homelab reset also resets the configured CDC stream.

## Homelab reset with CDC

Use `--reset --reset-cdc` from Git Bash on the Windows development machine.
Supply the Kubernetes context and a Kafka admin client JSON file. The
PostgreSQL role must own the publication and have permission to drop the
connector's replication slot. Use the Ampere PG18 connector configured for
`snapshot.mode=initial`. The reset clears connector offsets, then waits for
Debezium to publish the four seeded dimension tables. The five fact topics are
expected to remain empty until generation. Coordinate GitOps reconciliation
if it would override connector state while the reset runs.

```json
{
  "security.protocol": "SSL",
  "ssl.ca.location": "/var/run/ampere-cdc-admin/ca.crt",
  "ssl.certificate.location": "/var/run/ampere-cdc-admin/user.crt",
  "ssl.key.location": "/var/run/ampere-cdc-admin/user.key"
}
```

This example uses PEM files for mutual TLS. Set the paths for the environment
running bootstrap and keep the actual client config and credentials outside
Git. Use librdkafka option names. Java client properties and Java keystore or
truststore settings must be converted for the native client. The bootstrap
forces broker certificate and hostname verification.

```bash
uv run --locked --package ampere_bootstrap --env-file .env python -m ampere_bootstrap \
  --reset --reset-cdc \
  --kube-context kubernetes-admin@ampere-main \
  --kafka-broker "$AMPERE_KAFKA_BROKER" \
  --kafka-client-config "$AMPERE_KAFKA_ADMIN_JSON"
```

Pause the generator and Raw reader before confirming. Bootstrap waits for Debezium to stop, recreates the source, and reattaches its publication. It resets connector offsets and the replication slot and recreates the nine table topics and the transaction topic under their existing names. It verifies that the five fact topics are empty and four dimension snapshots match the seed and the Debezium task and slot are active before reporting success. Run the generator after success. Raw needs a new epoch and checkpoint because the recreated topics reuse offset numbers.

If a step fails, keep the generator and Raw reader paused. Check the connector state and confirm which reset stages ran before retrying. PostgreSQL, Kafka, and Connect operations commit separately, and retrying the full command recreates the source again.

## Run CDC reset from Airflow

Pause generation and Raw and drain queued jobs before triggering the manual
`ampere__source__generators__init` DAG. Select one required `reset_scope`.

- `ampere_raw` purges only the 16 parallel Raw tables and clears the dedicated
  `s3a://ampere-raw/checkpoints/ampere_raw/` tree. It recreates and validates the
  contract. Verify Kafka still retains all required records before choosing this option.
- `cdc_and_ampere_raw` preserves the source tables and generator progress. It
  replaces the replication slot, connector offsets and CDC topics, verifies
  that Kafka retains the initial snapshot of all nine tables, then resets Raw.
  Run the Raw backfill from its new checkpoints. The snapshot reflects current
  PostgreSQL rows and cannot recover CDC events Kafka already deleted.
- `source_and_ampere_raw` first runs the source bootstrap with CDC reset, including
  all nine business topics and transaction metadata. It then performs the same Raw reset.
  Run the generator separately after both tasks succeed.

The v2 reset tasks use the `ampere-bootstrap` package selected by
`ampere_pipeline_image_tag` or a candidate digest supplied as `image_override`.
The source-preserving option requires a build with `--reset-cdc-preserve-source`.

CDC reset creates one partition per topic with seven-day time retention.
The business topic size limits total 39 GiB. The limits are 16 GiB for
`order_product`, 7 GiB for `order_status_history`, 6 GiB for `delivery_tracking`,
4 GiB for `payments`, 2 GiB for `orders`, and 1 GiB per dimension.
The transaction topic has a separate 1 GiB limit. Check broker disk headroom
before a large snapshot. Kafka deletes whole segments and disk use can exceed these limits.

The [Raw stage](model/raw_reset.py) uses PyIceberg to request server-side purge
through Lakekeeper and boto3 for the dedicated MinIO checkpoint prefix. It
invalidates `_READY` before purge and restores it only after successful validation.
This pod receives Lakekeeper and MinIO credentials separately from the source pod.

The manual legacy catalog DAG continues to use `ampere_bootstrap_image` and the [Python initializer](model/iceberg.py)
for Raw, Bronze, Silver and Gold. It creates missing tables, permits the supported
nullable lineage and zone additions, and checks existing metadata. It receives
only the Lakekeeper client credentials and never calls the Raw reset.
The two stages are separate transactions. Keep all writers stopped on failure and
retry the failed stage before permitting loads. Do not replay a successful source reset.

Publish the coordinated v2 release containing the native clients and set
`ampere_pipeline_image_tag` to its verified version.

The reset defaults to the internal TLS listener at
`ampere-cdc-kafka-bootstrap.ampere.svc:9093`. Set the optional
`ampere_cdc_admin_broker` Airflow Variable to use another approved listener.
The source reset pod uses the `ampere-bootstrap-cdc-reset` service account and mounts
`ampere-bootstrap-cdc-admin` in the `ampere` namespace. Provide `client.json`
and the TLS files it references under `/var/run/ampere-cdc-admin`. The service
account needs to read Kafka `ampere-cdc` and read and patch KafkaConnector
`ampere-source-cdc-pg18`. The Kafka identity needs describe, create and delete
access to the nine table topics and transaction topic. The pod must be able to
reach the approved Kafka listener.
