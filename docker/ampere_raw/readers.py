"""Read Kafka events, Registry schemas and PostgreSQL snapshots for Raw."""

import base64
import json
from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from urllib.parse import quote
from urllib.request import OpenerDirector, Request, build_opener

from pyspark.sql import DataFrame, SparkSession

from ampere_raw.config import PostgresConfig, RawConfig
from ampere_raw.contracts import TableSpec


class RegistryClient:
    """Look up writer schemas by global ID using an injected HTTP opener."""

    def __init__(self, api_base: str, opener: OpenerDirector, *, timeout: float):
        """Configure a read-only Registry client.

        Args:
            api_base: Base URL ending in /apis/registry/v3.
            opener: HTTP opener configured with Registry trust and credentials.
            timeout: Request timeout in seconds.
        """
        self.api_base = api_base.rstrip("/")
        self.opener = opener
        self.timeout = timeout
        self._authorization: str | None = None
        self._cached_writer_schema = lru_cache(maxsize=128)(self._fetch_writer_schema)

    @classmethod
    def authenticated(cls, api_base: str, username: str, password: str, *, timeout: float) -> RegistryClient:
        """Send reader credentials only to the requested HTTPS endpoint."""
        if not api_base.startswith("https://"):
            raise ValueError("Registry credentials require HTTPS")
        client = cls(api_base, build_opener(), timeout=timeout)
        client._authorization = "Basic " + base64.b64encode(f"{username}:{password}".encode()).decode()
        return client

    def writer_schema(self, schema_id: int) -> str:
        """Fetch the Avro record schema for a global ID.

        Args:
            schema_id: Apicurio global ID read from the Kafka frame.

        Returns:
            Writer schema JSON with dereferencing requested from Registry.

        Raises:
            URLError: Registry could not return the requested schema.
            ValueError: The response is invalid JSON or has no Avro record.
        """
        return self._cached_writer_schema(schema_id)

    def topic_schema_ids(self, topic: str, suffix: str, *, limit: int) -> list[int]:
        """List the registered versions of a Debezium key or value artifact."""
        artifact = quote(f"{topic}-{suffix}", safe="")
        result = json.loads(self._get(f"groups/ampere/artifacts/{artifact}/versions?limit={limit}"))
        ids = [entry["globalId"] for entry in result["versions"]]
        if len(ids) != result["count"] or len(ids) > limit:
            raise ValueError(f"Too many Registry versions for {topic}-{suffix}")
        return sorted(set(ids))

    def _get(self, path: str) -> str:
        request = Request(
            f"{self.api_base}/{path}",
            headers={"Accept": "application/json"},
        )
        if self._authorization:
            request.add_unredirected_header("Authorization", self._authorization)
        with self.opener.open(request, timeout=self.timeout) as response:
            return response.read().decode("utf-8")

    def _fetch_writer_schema(self, schema_id: int) -> str:
        content = self._get(f"ids/globalIds/{schema_id}?references=DEREFERENCE")
        schema = json.loads(content)
        if not isinstance(schema, dict) or schema.get("type") != "record":
            raise ValueError(f"Expected an Avro record for global ID {schema_id}")
        return content


class KafkaReader:
    def __init__(self, spark: SparkSession, connection_options: dict[str, str]):
        self.spark = spark
        self.connection_options = dict(connection_options)

    def stream(self, topics: list[str], config: RawConfig, *, starting_offsets: str | None = None) -> DataFrame:
        """Build a Kafka source with the selected query budget."""
        if not topics:
            raise ValueError("No CDC topics in the contract")
        return (
            self.spark.readStream.format("kafka")
            .options(**self.connection_options)
            .options(
                subscribe=",".join(sorted(topics)),
                startingOffsets=starting_offsets or config.kafka.starting_offsets,
                failOnDataLoss=str(config.kafka.fail_on_data_loss).lower(),
                maxOffsetsPerTrigger=str(config.kafka.max_offsets_per_trigger),
                maxRecordsPerPartition=str(config.kafka.max_records_per_partition),
            )
            .load()
            .select("topic", "partition", "offset", "timestamp", "key", "value")
        )

    def read(self, topic: str, start: dict[int, int], end: dict[int, int]) -> DataFrame:
        bounds = build_kafka_options(topic, start, end)
        events = self.spark.read.format("kafka").options(**self.connection_options).options(**bounds).load()
        return events.select("topic", "partition", "offset", "timestamp", "key", "value")


def dictionary_specs(specs: Mapping[str, TableSpec]) -> dict[str, TableSpec]:
    """Select tables whose Raw input comes from a PostgreSQL snapshot."""
    return {name: spec for name, spec in specs.items() if spec.kind == "dictionary_snapshot"}


def kafka_connection_options(brokers: str, group_prefix: str, tls_options: dict[str, str]) -> dict[str, str]:
    if any(not key.startswith("kafka.ssl.") for key in tls_options):
        raise ValueError("Expected only kafka.ssl.* options")
    return {
        "kafka.bootstrap.servers": brokers,
        "kafka.security.protocol": "SSL",
        "groupIdPrefix": group_prefix,
        **tls_options,
    }


def input_clients(
    spark: SparkSession, config: RawConfig, env: Mapping[str, str]
) -> tuple[KafkaReader, RegistryClient]:
    """Build driver clients from injected endpoints and mounted TLS files."""
    tls_options = {
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.location": env["AMPERE_RAW_KAFKA_CA_FILE"],
    }
    if keystore := env.get("AMPERE_RAW_KAFKA_CLIENT_PKCS12"):
        password_file = Path(env["AMPERE_RAW_KAFKA_CLIENT_PASSWORD_FILE"])
        tls_options.update(
            {
                "kafka.ssl.keystore.type": "PKCS12",
                "kafka.ssl.keystore.location": keystore,
                "kafka.ssl.keystore.password": password_file.read_bytes().decode("utf-8"),
            }
        )
    else:
        tls_options.update(
            {
                "kafka.ssl.keystore.type": "PEM",
                "kafka.ssl.keystore.location": env["AMPERE_RAW_KAFKA_CLIENT_PEM"],
            }
        )
    options = kafka_connection_options(
        env["AMPERE_RAW_KAFKA_BROKER"],
        config.kafka.group_id_prefix,
        tls_options,
    )
    registry = RegistryClient.authenticated(
        env["AMPERE_RAW_REGISTRY_API_BASE"],
        env["AMPERE_RAW_REGISTRY_USERNAME"],
        env["AMPERE_RAW_REGISTRY_PASSWORD"],
        timeout=config.registry.timeout_seconds,
    )
    return KafkaReader(spark, options), registry


def build_kafka_options(topic: str, start: dict[int, int], end: dict[int, int]) -> dict[str, str]:
    """Build Spark options for one topic's bounded Kafka batch read.

    Args:
        topic: Kafka topic to read.
        start: First included offset for each assigned partition.
        end: First excluded offset for each assigned partition.

    Returns:
        String options for assignment, offsets and data-loss detection.

    Raises:
        ValueError: The partition sets are empty or differ, a partition or
            offset is invalid, or an end offset precedes its start.
    """
    if not start or start.keys() != end.keys():
        raise ValueError("Start and end must specify the same nonempty set of partitions")

    # Check both maps because Python compares True and 1 as equal keys.
    for bounds in (start, end):
        for partition, offset in bounds.items():
            if type(partition) is not int or partition < 0:
                raise ValueError("Kafka partition numbers must be nonnegative integers")
            if type(offset) is not int or offset < 0:
                raise ValueError("Kafka offsets must be nonnegative integers")

    for partition, start_offset in start.items():
        if end[partition] < start_offset:
            raise ValueError(f"Ending offset precedes starting offset for partition {partition}")

    return {
        "assign": json.dumps({topic: sorted(start)}),
        "startingOffsets": json.dumps({topic: start}),
        "endingOffsets": json.dumps({topic: end}),
        "failOnDataLoss": "true",
    }


def postgres_options(env: Mapping[str, str]) -> dict[str, str]:
    """Build PostgreSQL JDBC options from the driver environment."""
    if env["PGDATABASE"] != "ampere_db":
        raise ValueError("Expected the ampere_db source database")
    return {
        "driver": "org.postgresql.Driver",
        "url": f"jdbc:postgresql://{env['PGHOST']}:{int(env['PGPORT'])}/ampere_db",
        "user": env["PGUSER"],
        "password": env["PGPASSWORD"],
        "readOnly": "true",
    }


def read_snapshot(
    spark: SparkSession, spec: TableSpec, config: PostgresConfig, options: Mapping[str, str]
) -> DataFrame:
    """Read one complete dictionary table using its contract column order.

    Spark reads lazily. Materialize the result before comparing or writing
    changes so subsequent actions can reuse the same observation.
    """
    if spec.kind != "dictionary_snapshot":
        raise ValueError(f"{spec.name} belongs to the CDC stream")
    frame = (
        spark.read.format("jdbc")
        .options(**options)
        .options(
            dbtable=f'"{config.schema}"."{spec.name}"',
            fetchsize=str(config.fetch_size),
            numPartitions=str(config.num_partitions),
        )
        .load()
        .select(*(field.name for field in spec.fields))
    )
    # PostgreSQL smallint maps to Spark short. Iceberg stores these keys as int.
    frame = frame.withColumns(
        {
            field.name: frame[field.name].cast("int")
            for field in spec.fields
            if field.source_type == "SMALLINT" and frame.schema[field.name].dataType.simpleString() == "smallint"
        }
    )
    if frame.schema.simpleString() != spec.business_schema().simpleString():
        raise ValueError(f"Unexpected JDBC types for {spec.name}: {frame.schema.simpleString()}")
    return frame
