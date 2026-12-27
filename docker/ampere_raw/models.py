"""Project native Avro records into the Ampere Raw business contract."""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from functools import reduce
from operator import or_

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.avro.functions import from_avro

from ampere_raw.contracts import TableSpec
from ampere_raw.readers import RegistryClient

_SOURCE = T.StructType().add("lsn", T.LongType()).add("txId", T.LongType())
_TRANSACTION = T.StructType().add("total_order", T.LongType()).add("data_collection_order", T.LongType())


def _business_field(parent: Column, actual: T.StructType, target: T.StructField) -> Column:
    """Select a native Avro field and normalize timezone-free timestamps."""
    source = actual[target.name].dataType
    value = parent[target.name]
    if source == target.dataType:
        return value
    if isinstance(source, T.TimestampType) and isinstance(target.dataType, T.TimestampNTZType):
        return value.cast(target.dataType)
    raise ValueError(f"Unexpected Avro type for {target.name}: {source} -> {target.dataType}")


def _row_image(image: Column, actual: T.StructType, target: T.StructType) -> Column:
    return F.when(
        image.isNotNull(),
        F.struct(*(_business_field(image, actual, field).alias(field.name) for field in target)),
    )


@dataclass(frozen=True, slots=True)
class CdcProjector:
    """Project decoded Debezium keys and envelopes for one business table."""

    spec: TableSpec

    def __post_init__(self) -> None:
        if self.spec.kind != "wal_cdc":
            raise ValueError(f"{self.spec.name} requires a dictionary snapshot")

    def project(self, events: DataFrame) -> DataFrame:
        """Return typed changes, Kafka coordinates, and validation errors.

        Args:
            events: A single writer branch with decoded_key and decoded_value.
                Use a UTC Spark session for timezone-free source timestamps.
        """
        schema = self.spec.business_schema()
        kafka_key = F.col("decoded_key")
        key_schema = events.schema["decoded_key"].dataType
        typed_keys = {name: _business_field(kafka_key, key_schema, schema[name]) for name in self.spec.keys}
        invalid_key = reduce(or_, (key.isNull() for key in typed_keys.values()))
        business_key = F.when(~invalid_key, F.struct(*(key.alias(name) for name, key in typed_keys.items())))

        event = F.col("decoded_value")
        envelope = events.schema["decoded_value"].dataType
        if isinstance(envelope, T.NullType):
            # Give an empty or tombstone branch the same output shape as a business branch.
            envelope = (
                T.StructType()
                .add("op", T.StringType())
                .add("before", schema)
                .add("after", schema)
                .add("source", _SOURCE)
                .add("transaction", _TRANSACTION)
            )
            event = event.cast(envelope)
        elif any(isinstance(field.dataType, T.TimestampNTZType) for field in schema):
            if events.sparkSession.conf.get("spark.sql.session.timeZone") not in {"UTC", "Etc/UTC", "Z", "+00:00"}:
                raise ValueError("Use a UTC Spark session to preserve PostgreSQL timestamp wall-clock values")

        op = event["op"]
        after = _row_image(event["after"], envelope["after"].dataType, schema)
        before = _row_image(event["before"], envelope["before"].dataType, schema)
        tombstone = F.col("value").isNull()
        live_image = op.isin("r", "c", "u")
        mismatch = reduce(or_, (~key.eqNullSafe(after[name]) for name, key in typed_keys.items()))
        missing_required = reduce(
            or_, (after[field.name].isNull() for field in schema if not field.nullable), F.lit(False)
        )
        error = (
            F.when(invalid_key, F.lit("invalid_key"))
            .when(tombstone, F.lit(None).cast("string"))
            .when(event.isNull(), F.lit("invalid_envelope"))
            .when(op.isNull() | ~op.isin("r", "c", "u", "d"), F.lit("invalid_operation"))
            .when(live_image & after.isNull(), F.lit("missing_after_image"))
            .when(live_image & mismatch, F.lit("key_image_mismatch"))
            .when(live_image & missing_required, F.lit("missing_required_field"))
        )
        kafka_columns = [name for name in events.columns if name not in {"decoded_key", "decoded_value"}]
        return events.select(
            *kafka_columns,
            business_key.alias("business_key"),
            F.when(op == "d", before).otherwise(after).alias("row_image"),
            op.alias("_op"),
            event["source"]["lsn"].alias("_lsn"),
            event["source"]["txId"].alias("_tx_id"),
            event["transaction"]["total_order"].alias("_tx_order"),
            event["transaction"]["data_collection_order"].alias("_collection_order"),
            tombstone.alias("_is_tombstone"),
            error.alias("_error"),
        )


def _valid_frame(data: Column) -> Column:
    """Check the magic byte and minimum length of an Apicurio frame."""
    return (F.length(data) >= 5) & (F.hex(F.substring(data, 1, 1)) == "00")


def _global_id(data: Column) -> Column:
    """Read the four-byte unsigned global ID from a validated frame."""
    return F.conv(F.hex(F.substring(data, 2, 4)), 16, 10).cast("long")


def annotate_schema_ids(frame: DataFrame) -> DataFrame:
    """Annotate binary Kafka records with schema IDs and framing validity.

    Args:
        frame: Bounded Kafka records with binary key and value columns.

    Returns:
        The original columns plus key_schema_id, value_schema_id and
        invalid_framing. Tombstones keep a null value schema ID.
    """
    key, value = F.col("key"), F.col("value")
    valid_key = F.coalesce(_valid_frame(key), F.lit(False))
    valid_value = F.coalesce(_valid_frame(value), F.lit(False))
    return frame.withColumns(
        {
            "key_schema_id": F.when(valid_key, _global_id(key)),
            "value_schema_id": F.when(valid_value, _global_id(value)),
            "invalid_framing": ~valid_key | (value.isNotNull() & ~valid_value),
        }
    )


def discover_schemas(
    frame: DataFrame, *, max_schema_ids: int, topics: set[str]
) -> dict[str, list[tuple[int, int | None]]]:
    """Collect only distinct topic and writer combinations in one bounded Spark action.

    Each key ID can pair with any value ID or a null tombstone. Reject
    incomplete metadata instead of silently dropping a branch.
    """
    if max_schema_ids < 1:
        raise ValueError("max_schema_ids must be positive")
    limit = len(topics) * max_schema_ids * (max_schema_ids + 1)
    rows = (
        frame.select("topic", "key_schema_id", "value_schema_id", "invalid_framing")
        .distinct()
        .limit(limit + 1)
        .collect()
    )
    if len(rows) > limit:
        raise ValueError("Too many writer schema combinations")
    pairs: dict[str, list[tuple[int, int | None]]] = {}
    ids: set[int] = set()
    for topic, key_id, value_id, invalid in rows:
        if invalid or key_id is None:
            raise ValueError("Invalid Apicurio framing in Kafka input")
        if topic not in topics:
            raise ValueError(f"Unexpected Kafka topic {topic}")
        ids.add(key_id)
        if value_id is not None:
            ids.add(value_id)
        if len(ids) > max_schema_ids:
            raise ValueError("Too many writer schema IDs in micro-batch")
        pairs.setdefault(topic, []).append((key_id, value_id))
    return pairs


def decode_payload(data: Column, writer_schema: str) -> Column:
    """Decode an Apicurio-framed payload with its exact Avro writer schema."""
    payload = F.substring(data, 6, F.length(data) - 5)
    return from_avro(payload, writer_schema, {"mode": "FAILFAST"})


def iter_decoded_branches(
    frame: DataFrame, pairs: list[tuple[int, int | None]], registry: RegistryClient
) -> Iterator[DataFrame]:
    """Decode the observed writer pairs in a frame validated by preparation.

    Each branch can have a different decoded schema. A tombstone retains
    its decoded key and a null decoded value.
    """
    for key_id, value_id in pairs:
        branch = frame.where((F.col("key_schema_id") == key_id) & F.col("value_schema_id").eqNullSafe(value_id))
        yield branch.withColumns(
            {
                "decoded_key": decode_payload(F.col("key"), registry.writer_schema(key_id)),
                "decoded_value": (
                    decode_payload(F.col("value"), registry.writer_schema(value_id))
                    if value_id is not None
                    else F.lit(None)
                ),
            }
        )


def decode_batch(
    batch: DataFrame, registry: RegistryClient, topics: Mapping[str, TableSpec], *, max_schema_ids: int
) -> Iterator[tuple[TableSpec, DataFrame]]:
    """Yield typed changes for active business topics without collecting payloads."""
    annotated = annotate_schema_ids(batch)
    observed = discover_schemas(annotated, max_schema_ids=max_schema_ids, topics=set(topics))
    for topic in sorted(observed):
        spec = topics[topic]
        projector = CdcProjector(spec)
        frame = annotated.where(F.col("topic") == topic)
        branches = iter_decoded_branches(frame, observed[topic], registry)
        yield (
            spec,
            reduce(lambda left, right: left.unionByName(right), (projector.project(branch) for branch in branches)),
        )


def project_stream(
    stream: DataFrame, registry: RegistryClient, topic: str, spec: TableSpec, *, max_schema_ids: int
) -> DataFrame:
    """Use registered writer versions in a projection over a single Kafka source."""
    frame = annotate_schema_ids(stream)
    schema = spec.business_schema()

    def decode_versions(suffix: str) -> Column:
        is_key = suffix == "key"
        data = F.col(suffix)
        schema_id_column = F.col(f"{suffix}_schema_id")
        reported_id = F.coalesce(schema_id_column.cast("string"), F.lit("missing"))
        result = F.raise_error(F.concat(F.lit(f"Unregistered {suffix} schema ID "), reported_id))
        for schema_id in registry.topic_schema_ids(topic, suffix, limit=max_schema_ids):
            branch = frame.select(decode_payload(data, registry.writer_schema(schema_id)).alias("decoded"))
            actual = branch.schema["decoded"].dataType
            decoded = decode_payload(data, registry.writer_schema(schema_id))
            try:
                if is_key:
                    value = F.struct(*(_business_field(decoded, actual, schema[name]).alias(name) for name in spec.keys))
                else:
                    value = F.struct(
                        decoded["op"].alias("op"),
                        _row_image(decoded["before"], actual["before"].dataType, schema).alias("before"),
                        _row_image(decoded["after"], actual["after"].dataType, schema).alias("after"),
                        F.struct(*(decoded["source"][field.name].alias(field.name) for field in _SOURCE)).alias("source"),
                        F.struct(*(decoded["transaction"][field.name].alias(field.name) for field in _TRANSACTION)).alias("transaction"),
                    )
            except (KeyError, ValueError):
                # The Registry retains historical contracts after Kafka is rebuilt.
                # Stop the query if an incompatible version is actually encountered.
                value = F.raise_error(F.lit(f"Incompatible {suffix} schema ID {schema_id} for {topic}"))
            result = F.when(schema_id_column == schema_id, value).otherwise(result)
        return result if is_key else F.when(data.isNotNull(), result)

    decoded = frame.withColumns({"decoded_key": decode_versions("key"), "decoded_value": decode_versions("value")})
    return CdcProjector(spec).project(decoded)


def latest_dictionary_rows(history: DataFrame, spec: TableSpec) -> DataFrame:
    """Recover the last visible image per key, including removal semantics."""
    by_key = Window.partitionBy(*spec.keys).orderBy(F.col("_source_order").desc())
    return (
        history.withColumn("_rank", F.row_number().over(by_key))
        .where((F.col("_rank") == 1) & (F.col("_op") != "d"))
        .select(*(field.name for field in spec.fields))
    )


def diff_dictionary_snapshot(
    current: DataFrame,
    spec: TableSpec,
    previous: DataFrame | None,
) -> DataFrame:
    """Return observed baseline, insert, update and key-only removal events."""
    schema = spec.business_schema()
    keys = F.struct(*(F.col(name) for name in spec.keys))
    image = F.struct(*(F.col(field.name) for field in schema))
    observed = current.select(keys.alias("business_key"), image.alias("current_image"))
    if previous is None:
        return observed.select("business_key", F.col("current_image").alias("row_image"), F.lit("r").alias("_op"))

    published = previous.select(keys.alias("business_key"), image.alias("previous_image"))
    joined = observed.join(published, "business_key", "full")
    current_image, previous_image = F.col("current_image"), F.col("previous_image")
    return joined.where(~current_image.eqNullSafe(previous_image)).select(
        "business_key",
        current_image.alias("row_image"),
        F.when(previous_image.isNull(), F.lit("c"))
        .when(current_image.isNull(), F.lit("d"))
        .otherwise(F.lit("u"))
        .alias("_op"),
    )
