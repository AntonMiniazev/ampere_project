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

Use `--reset --reset-cdc` from Git Bash on the Windows development machine. Supply the Ampere Kubernetes context, Kafka CLI installation and local Kafka admin properties. The properties file must use the existing verified TLS configuration and permissions to describe, delete and create topics. The PostgreSQL role must own the publication and have permission to drop the connector's replication slot. Use this mode with the Ampere PG18 connector configured for `snapshot.mode=no_data`. Suspend GitOps reconciliation if it would override connector state while the reset runs.

```bash
uv run --locked --package ampere_bootstrap --env-file .env python -m ampere_bootstrap \
  --reset --reset-cdc \
  --kube-context kubernetes-admin@ampere-main \
  --kafka-bin "$AMPERE_KAFKA_BIN" \
  --kafka-broker "$AMPERE_KAFKA_BROKER" \
  --kafka-client-config "$AMPERE_KAFKA_ADMIN_PROPERTIES"
```

Pause the generator and Raw reader before confirming. Bootstrap waits for Debezium to stop, recreates the source, and reattaches its publication. It resets connector offsets and the replication slot and recreates the five table topics and the transaction topic under their existing names. It verifies that the data topics are empty and the Debezium task and slot are active before reporting success. Run the generator after success. Raw needs a new epoch and checkpoint because the recreated topics reuse offset numbers.

If a step fails, keep the generator and Raw reader paused. Check the connector state and confirm which reset stages ran before retrying. PostgreSQL, Kafka, and Connect operations commit separately, and retrying the full command recreates the source again.

## Run CDC reset from Airflow

Choose a required `mode` when triggering the manual `ampere__source__generators__init` DAG.

| Mode | Operation |
| --- | --- |
| `reset_postgres` | Recreate the PostgreSQL source and reset generator progress. |
| `reset_postgres_and_kafka` | Recreate PostgreSQL, reattach the publication, and reset the CDC topics and offsets. |

Pause generation and Raw before either reset. For an active CDC source, use the
combined reset to keep the publication, Kafka topics, and new source aligned.
If you do a PostgreSQL-only reset, rebind the publication and establish a fresh
CDC boundary before using those topics again. After a successful combined reset,
run the generator separately and use a fresh Raw epoch and checkpoint.

Build the reset image from the matching bootstrap build. In Git Bash from the
repository root, supply the base image, a kubectl version compatible with the
cluster, and the published checksums for the Kafka 4.2.0 archive and the Linux
kubectl binary for the image architecture.

```bash
docker build -f docker/ampere_bootstrap/Dockerfile.cdc-reset \
  --build-arg BOOTSTRAP_IMAGE="$AMPERE_BOOTSTRAP_IMAGE" \
  --build-arg KAFKA_SHA512="$AMPERE_KAFKA_SHA512" \
  --build-arg KUBECTL_VERSION="$AMPERE_KUBECTL_VERSION" \
  --build-arg KUBECTL_SHA256="$AMPERE_KUBECTL_SHA256" \
  -t ampere-bootstrap-cdc-reset:local .
```

For deployment, configure `ampere_bootstrap_cdc_reset_image` and
`ampere_cdc_admin_broker` in Airflow. The reset pod uses the
`ampere-bootstrap-cdc-reset` service account and mounts the
`ampere-bootstrap-cdc-admin` Secret in the `ampere` namespace. Its
`client.properties` and referenced TLS files must be readable at
`/var/run/ampere-cdc-admin`. The service account needs to read the Ampere Kafka
resource and read and patch the designated Debezium connector. The Kafka
identity needs the topic administration permissions described above. The pod
must be able to reach the approved Kafka listener.
