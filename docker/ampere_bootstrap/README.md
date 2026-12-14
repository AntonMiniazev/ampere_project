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

PostgreSQL stores the initial business rows. The bootstrap creates primary keys for the v2 tables, including `payments(order_id)` and `delivery_tracking(order_id)`, and stores the selected `orders.delivery_type_id` for restart recovery. Delivery tracking stores one current row with assignment, pickup, and delivery timestamps. Existing development schemas with the old two-row layout need a confirmed reset or a separate data migration. Provisioning uses PostgreSQL only. Connector setup and staged MinIO publication are separate integration work.
