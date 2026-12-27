"""Reset the isolated Ampere CDC stream around a source bootstrap.

Use this module with the opt-in bootstrap CLI. The reset coordinates Strimzi,
PostgreSQL, and Kafka and requires the generator and Raw reader to be paused.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.engine import URL, Connection, Engine

from ampere_bootstrap.cdc_clients import KafkaAdmin, StrimziAdmin
from ampere_bootstrap.cdc_tables import DIMENSION_TABLES, FACT_TABLES, TABLES

PREFIX = "ampere_source_cdc"
CONNECTOR = "ampere-source-cdc-pg18"
CLUSTER = "ampere-cdc"
NAMESPACE = "ampere"
SCHEMA = "ampere_source"
FACT_TOPICS = tuple(f"{PREFIX}.{SCHEMA}.{name}" for name in FACT_TABLES)

DIMENSION_TOPICS = tuple(f"{PREFIX}.{SCHEMA}.{name}" for name in DIMENSION_TABLES)

BUSINESS_TOPICS = FACT_TOPICS + DIMENSION_TOPICS
TOPICS = BUSINESS_TOPICS + (f"{PREFIX}.transaction",)
SNAPSHOT_TIMEOUT_SECONDS = 4 * 60 * 60


@dataclass(frozen=True)
class CdcReset:
    """Administrative controls for an Ampere CDC reset.

    Attributes:
        broker: Kafka bootstrap address for the selected cluster.
        strimzi: Kubernetes client scoped to the Ampere namespace.
        kafka: Admin client for the same Kafka cluster.
        timeout: Time limit in seconds for a readiness check.
    """

    broker: str
    strimzi: StrimziAdmin
    kafka: KafkaAdmin
    timeout: int = 120

    def _connector(self) -> dict:
        return self.strimzi.get("kafkaconnectors", CONNECTOR)

    def _wait(
        self, description: str, predicate: Callable[[], bool], *, timeout: int | None = None, interval: int = 2
    ) -> None:
        """Poll until the readiness check succeeds or times out.

        Args:
            description: Condition named in the timeout error.
            predicate: Check that returns True when the condition is met.
            timeout: Override for long-running checks, in seconds.
            interval: Time between checks, in seconds.

        Raises:
            ValueError: The condition was not met before the timeout.
        """
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(interval)
        raise ValueError(f"Timed out waiting for {description}")

    def preflight(self, engine: Engine, url: URL, schema: str, *, preserve_source: bool = False) -> None:
        """Validate the reset targets before stopping the connector.

        Args:
            engine: Connection factory for the bootstrap database.
            url: Resolved bootstrap database URL.
            schema: Source schema selected for bootstrap.
            preserve_source: Require an existing publication covering the full source.

        Raises:
            ValueError: The target or available admin access does not match
                the required reset configuration.
            SQLAlchemyError: PostgreSQL rejected the preflight queries.
        """
        connector = self._connector()
        config = connector["spec"]["config"]
        expected = {
            "database.dbname": "ampere_db",
            "publication.name": PREFIX,
            "slot.name": PREFIX,
            "topic.prefix": PREFIX,
            "publication.autocreate.mode": "disabled",
            "snapshot.mode": "initial",
        }
        pattern = {rf"{schema}\.{name}" for name in TABLES}
        if (
            schema != SCHEMA
            or url.database != "ampere_db"
            or connector["metadata"]["labels"].get("strimzi.io/cluster") != f"{CLUSTER}-connect"
            or any(str(config.get(k)) != v for k, v in expected.items())
            or set(config.get("table.include.list", "").split(",")) != pattern
        ):
            raise ValueError("CDC reset target does not match the Ampere source connector")
        if preserve_source and (
            config.get("snapshot.include.collection.list") or config.get("snapshot.select.statement.overrides")
        ):
            raise ValueError("Source-preserving reset requires an unfiltered initial snapshot")
        kafka = self.strimzi.get("kafkas", CLUSTER)
        status = kafka.get("status", {})
        endpoints = {item["bootstrapServers"] for item in status.get("listeners", []) if item.get("bootstrapServers")}
        for listener in kafka.get("spec", {}).get("kafka", {}).get("listeners", []):
            for broker in listener.get("configuration", {}).get("brokers", []):
                if broker.get("advertisedHost"):
                    endpoints.add(f"{broker['advertisedHost']}:{broker.get('advertisedPort', listener['port'])}")
        if self.broker not in endpoints:
            raise ValueError("Kafka bootstrap server is not a listener on the selected Ampere Kafka resource")
        expected_cluster_id = status.get("clusterId")
        if not expected_cluster_id or self.kafka.metadata().cluster_id != expected_cluster_id:
            raise ValueError("Kafka broker cluster ID does not match the Strimzi resource")
        with engine.connect() as conn:
            publication_owner = conn.execute(
                text("""
                SELECT pg_has_role(pubowner, 'USAGE') OR
                       (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)
                FROM pg_publication WHERE pubname = :name AND NOT puballtables
                """),
                {"name": PREFIX},
            ).scalar_one_or_none()
            members = set(
                conn.execute(
                    text("""
                SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = :name
                """),
                    {"name": PREFIX},
                ).tuples()
            )
            slot = conn.execute(
                text("""
                SELECT database, plugin FROM pg_replication_slots WHERE slot_name = :name
                """),
                {"name": PREFIX},
            ).one_or_none()
            required_members = {(SCHEMA, table) for table in TABLES}
            if not members.issubset(required_members):
                raise ValueError("The publication includes tables outside the Ampere CDC contract")
            if preserve_source and members != required_members:
                raise ValueError("Source-preserving reset requires all nine tables in the publication")
            if slot is not None and tuple(slot) != (url.database, "pgoutput"):
                raise ValueError("The existing replication slot does not match the Ampere CDC contract")
            if publication_owner is not True:
                raise ValueError("CDC reset requires ownership of the existing nine-table publication")

    def _set_state(self, state: str) -> None:
        self.strimzi.patch_connector(CONNECTOR, {"spec": {"state": state}})

    def stop(self) -> None:
        """Stop Debezium and wait for Kafka Connect to report it stopped.

        Raises:
            ValueError: Strimzi could not stop the connector or confirm its
                stopped state before the timeout.
        """
        self._set_state("stopped")
        self._wait("Debezium to stop", lambda: self._connector_status().get("connector", {}).get("state") == "STOPPED")

    def _connector_status(self) -> dict:
        return self._connector().get("status", {}).get("connectorStatus", {}) or {}

    def finish(self, engine: Engine, *, preserve_source: bool = False) -> None:
        """Recreate the CDC stream and verify its initial snapshot.

        Call after stopping Debezium and rebinding its publication. Keep the
        source writers and Raw readers paused. Check all nine topics when
        preserving the source. For a fresh source, verify the seeded dimensions
        and require empty fact topics.

        A failure can leave the reset partly applied because PostgreSQL,
        Kafka, and Kafka Connect commit separately.

        Args:
            engine: Connection factory for the recreated source database.
            preserve_source: Snapshot the existing fact and dimension rows.

        Raises:
            ValueError: An admin command or readiness check failed.
            SQLAlchemyError: A PostgreSQL operation failed.
        """
        tables = TABLES if preserve_source else DIMENSION_TABLES
        expected_offsets = self._expected_offsets(engine, tables)
        with engine.begin() as conn:
            conn.execute(
                text("""
                SELECT pg_drop_replication_slot(slot_name)
                FROM pg_replication_slots
                WHERE slot_name = :name AND database = current_database()
                """),
                {"name": PREFIX},
            )
        annotation = "strimzi.io/connector-offsets"
        self.strimzi.patch_connector(CONNECTOR, {"metadata": {"annotations": {annotation: "reset"}}})
        self._wait(
            "Strimzi to clear connector offsets",
            lambda: annotation not in self._connector()["metadata"].get("annotations", {}),
        )

        existing = self.kafka.metadata().topics
        self.kafka.delete_topics([topic for topic in TOPICS if topic in existing])
        self._wait(
            "old CDC topics to disappear",
            lambda: not set(TOPICS).intersection(self.kafka.metadata().topics),
        )
        self.kafka.create_topics(TOPICS)
        self._wait("the recreated CDC topics to be empty", lambda: self.kafka.empty_topics(TOPICS))
        self._set_state("running")
        self._wait("Debezium connector and task to run", self._running)
        if preserve_source:
            # Debezium can export the initial snapshot before it starts WAL streaming.
            self._wait(
                "Debezium to publish the complete source snapshot",
                lambda: self._snapshot_available(expected_offsets),
                timeout=SNAPSHOT_TIMEOUT_SECONDS,
                interval=10,
            )
        self._wait(
            "Debezium to activate its PostgreSQL slot",
            lambda: self._slot_active(engine),
        )
        if not preserve_source:
            self._wait(
                "Debezium to publish initial dimension records",
                lambda: self.kafka.end_offsets(DIMENSION_TOPICS) == expected_offsets,
            )
        if not preserve_source and not self.kafka.empty_topics(FACT_TOPICS):
            raise ValueError("Unexpected records in the recreated fact topics. Keep the generator paused and inspect.")

    def _snapshot_available(self, expected: dict[str, int]) -> bool:
        """Check that every expected record remains available for Raw."""
        if not self._running():
            raise ValueError("Debezium stopped running during the source snapshot")
        topics = tuple(expected)
        ends = self.kafka.end_offsets(topics)
        if any(self.kafka.start_offsets(topics).values()):
            raise ValueError("Kafka retention deleted part of the source snapshot before Raw could read it")
        if any(ends[topic] > count for topic, count in expected.items()):
            raise ValueError("Unexpected CDC records during the source snapshot. Keep source writers paused.")
        return ends == expected

    def _running(self) -> bool:
        status = self._connector_status()
        return status.get("connector", {}).get("state") == "RUNNING" and [
            task.get("state") for task in status.get("tasks", [])
        ] == ["RUNNING"]

    @staticmethod
    def _slot_active(engine: Engine) -> bool:
        """Return whether the source database has an active CDC slot."""
        with engine.connect() as conn:
            return (
                conn.execute(
                    text("""
                SELECT active FROM pg_replication_slots
                WHERE slot_name = :name AND database = current_database() AND plugin = 'pgoutput'
                """),
                    {"name": PREFIX},
                ).scalar_one_or_none()
                is True
            )

    @staticmethod
    def _expected_offsets(engine: Engine, tables: tuple[str, ...]) -> dict[str, int]:
        """Return expected Kafka offsets from the paused source's row counts."""
        with engine.connect() as conn:
            return {
                f"{PREFIX}.{SCHEMA}.{table}": conn.execute(text(f"SELECT COUNT(*) FROM {SCHEMA}.{table}")).scalar_one()
                for table in tables
            }


def rebind_publication(conn: Connection, schema: str) -> None:
    """Restore CDC table privileges and rebind the publication.

    Grant SELECT privileges on recreated source tables to the CDC role
    before attaching them to the publication. Both operations run
    within the source bootstrap transaction.

    Schema-level USAGE privileges must be provisioned separately.

    Args:
        conn: Connection inside the source bootstrap transaction.
        schema: Ampere source schema whose new tables to publish.

    Raises:
        ValueError: The schema is not the expected Ampere source schema.
        SQLAlchemyError: PostgreSQL rejected a privilege grant or
            publication change.
    """
    if schema != SCHEMA:
        raise ValueError("CDC publication reset requires the ampere_source schema")

    quote = conn.dialect.identifier_preparer.quote_identifier
    names = ", ".join(f"{quote(schema)}.{quote(name)}" for name in TABLES)
    role = quote("ampere_cdc")

    conn.exec_driver_sql(f"GRANT SELECT ON TABLE {names} TO {role}")
    for name in TABLES:
        table = f"{quote(schema)}.{quote(name)}"
        conn.exec_driver_sql(f"ALTER TABLE {table} REPLICA IDENTITY FULL")
    conn.exec_driver_sql(f"ALTER PUBLICATION {quote(PREFIX)} SET TABLE {names}")
