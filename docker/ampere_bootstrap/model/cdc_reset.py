"""Reset the isolated Ampere CDC stream around a source bootstrap.

Use this module with the opt-in bootstrap CLI. The reset coordinates Strimzi,
PostgreSQL, and Kafka and requires the generator and Raw reader to be paused.
"""

import json
import re
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import URL, Connection, Engine

TABLES = ("orders", "order_product", "order_status_history", "payments", "delivery_tracking")
PREFIX = "ampere_source_cdc"
CONNECTOR = "ampere-source-cdc-pg18"
CLUSTER = "ampere-cdc"
NAMESPACE = "ampere"
SCHEMA = "ampere_source"
TOPICS = tuple(f"{PREFIX}.{SCHEMA}.{name}" for name in TABLES) + (f"{PREFIX}.transaction",)


@dataclass(frozen=True)
class CdcReset:
    """Administrative controls for an Ampere CDC reset.

    Attributes:
        context: Kubernetes context, or None to use the pod service account.
        kafka_bin: Directory containing the Kafka CLI shell scripts.
        broker: Kafka bootstrap address for the selected cluster.
        client_config: Path to the Kafka admin client properties file.
        timeout: Time limit in seconds for a command or readiness check.
    """

    context: str | None
    kafka_bin: Path
    broker: str
    client_config: Path
    timeout: int = 120

    def _run(self, *args: str) -> str:
        """Run an administrative command and return its standard output.

        Args:
            *args: Executable and arguments passed directly to the subprocess.

        Returns:
            Standard output from the successful command.

        Raises:
            ValueError: The command could not run, failed, or timed out.
        """
        try:
            result = subprocess.run(args, capture_output=True, text=True, check=True, timeout=self.timeout)
        except (OSError, subprocess.TimeoutExpired, subprocess.CalledProcessError) as exc:
            raise ValueError(f"{Path(args[0]).name} failed during CDC reset ({type(exc).__name__})") from exc
        return result.stdout

    def _kubectl(self, *args: str) -> str:
        context_flags = ("--context", self.context) if self.context else ()
        return self._run("kubectl", *context_flags, "--namespace", NAMESPACE, *args)

    def _connector(self) -> dict:
        return json.loads(self._kubectl("get", "kafkaconnector", CONNECTOR, "-o", "json"))

    def _kafka(self, command: str, *args: str) -> str:
        # Use the standard Kafka shell tools from Git Bash or a Linux installation.
        """Run a Kafka CLI operation against the configured broker.

        Args:
            command: Kafka shell script name without its extension.
            *args: Options specific to the Kafka operation.

        Returns:
            Standard output from the successful command.
        """
        return self._run(
            "bash",
            str(self.kafka_bin / f"{command}.sh"),
            "--bootstrap-server",
            self.broker,
            "--command-config",
            str(self.client_config),
            *args,
        )

    def _wait(self, description: str, predicate: Callable[[], bool]) -> None:
        """Poll until the readiness check succeeds or times out.

        Args:
            description: Condition named in the timeout error.
            predicate: Check that returns True when the condition is met.

        Raises:
            ValueError: The condition was not met before the timeout.
        """
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(2)
        raise ValueError(f"Timed out waiting for {description}")

    def preflight(self, engine: Engine, url: URL, schema: str) -> None:
        """Validate the reset targets before stopping the connector.

        Args:
            engine: Connection factory for the bootstrap database.
            url: Resolved bootstrap database URL.
            schema: Source schema selected for bootstrap.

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
            "snapshot.mode": "no_data",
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
        kafka = json.loads(self._kubectl("get", "kafka", CLUSTER, "-o", "json"))
        endpoints = {item["bootstrapServers"] for item in kafka["status"]["listeners"]}
        for listener in kafka["spec"]["listeners"]:
            for broker in listener.get("configuration", {}).get("brokers", []):
                if broker.get("advertisedHost"):
                    endpoints.add(f"{broker['advertisedHost']}:{broker.get('advertisedPort', listener['port'])}")
        if self.broker not in endpoints:
            raise ValueError("Kafka bootstrap server is not a listener on the selected Ampere Kafka resource")
        if not self.client_config.is_file():
            raise ValueError("Kafka admin client properties file is missing")
        # Fail before stopping the connector if the supported admin clients are unavailable.
        self._kafka("kafka-topics", "--list")
        self._kafka("kafka-get-offsets", "--topic", TOPICS[0], "--time", "-1")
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
            if not members.issubset({(SCHEMA, table) for table in TABLES}):
                raise ValueError("The publication includes tables outside the Ampere CDC contract")
            if slot is not None and tuple(slot) != (url.database, "pgoutput"):
                raise ValueError("The existing replication slot does not match the Ampere CDC contract")
            if publication_owner is not True:
                raise ValueError("CDC reset requires ownership of the existing five-table publication")

    def _set_state(self, state: str) -> None:
        self._kubectl(
            "patch", "kafkaconnector", CONNECTOR, "--type=merge", "-p", json.dumps({"spec": {"state": state}})
        )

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

    def finish(self, engine: Engine) -> None:
        # Drop only the stopped connector's slot and clear only its Connect offsets.
        """Recreate the CDC stream after the source reset commits.

        Call after stopping Debezium and rebinding its publication. Keep the
        generator paused until this method verifies the empty table topics
        and an active replication slot. A failure can leave the reset partly
        applied because PostgreSQL, Kafka, and Connect commit separately.

        Args:
            engine: Connection factory for the recreated source database.

        Raises:
            ValueError: An admin command or readiness check failed.
            SQLAlchemyError: PostgreSQL rejected a slot operation.
        """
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
        self._kubectl("annotate", "kafkaconnector", CONNECTOR, f"{annotation}=reset", "--overwrite")
        self._wait(
            "Strimzi to clear connector offsets",
            lambda: annotation not in self._connector()["metadata"].get("annotations", {}),
        )

        existing = set(self._kafka("kafka-topics", "--list").splitlines())
        for topic in TOPICS:
            if topic in existing:
                self._kafka("kafka-topics", "--delete", "--topic", re.escape(topic))
        self._wait(
            "old CDC topics to disappear",
            lambda: not set(TOPICS).intersection(self._kafka("kafka-topics", "--list").splitlines()),
        )
        for topic in TOPICS:
            self._kafka(
                "kafka-topics",
                "--create",
                "--topic",
                topic,
                "--partitions",
                "1",
                "--replication-factor",
                "1",
                "--config",
                "cleanup.policy=delete",
                "--config",
                "retention.ms=604800000",
                "--config",
                "retention.bytes=1073741824",
            )
        for topic in TOPICS:
            offsets = self._kafka("kafka-get-offsets", "--topic", re.escape(topic), "--time", "-1")
            if offsets.strip() != f"{topic}:0:0":
                raise ValueError(f"Expected empty CDC topic {topic}. Keep the generator paused and inspect the reset.")
        self._set_state("running")
        self._wait("Debezium connector and task to run", self._running)
        self._wait("Debezium to activate its PostgreSQL slot", lambda: self._slot_active(engine))
        for topic in TOPICS[:-1]:
            offsets = self._kafka("kafka-get-offsets", "--topic", re.escape(topic), "--time", "-1")
            if offsets.strip() != f"{topic}:0:0":
                raise ValueError(f"Unexpected records in {topic}. Keep the generator paused and inspect the reset.")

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


def rebind_publication(conn: Connection, schema: str) -> None:
    """Attach the publication to the recreated source tables.

    Args:
        conn: Connection inside the source bootstrap transaction.
        schema: Ampere source schema whose new tables to publish.

    Raises:
        SQLAlchemyError: PostgreSQL rejected the publication change.
    """
    if schema != SCHEMA:
        raise ValueError("CDC publication reset requires the ampere_source schema")
    quote = conn.dialect.identifier_preparer.quote_identifier
    names = ", ".join(f"{quote(schema)}.{quote(name)}" for name in TABLES)
    conn.exec_driver_sql(f"ALTER PUBLICATION {quote(PREFIX)} SET TABLE {names}")
