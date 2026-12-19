"""Project Kafka keys and Debezium envelopes into typed changes with Spark expressions."""

from dataclasses import dataclass
from functools import reduce
from operator import or_

from pyspark.sql import Column, DataFrame, functions as F, types as T

from ampere_raw.contracts import TableSpec

_WIRE_TYPES = {
    T.DateType: T.IntegerType(),
    T.DecimalType: T.StringType(),
    T.TimestampNTZType: T.LongType(),
}
_CORRUPT_RECORD = "_corrupt_record"
_JSON_OPTIONS = {"columnNameOfCorruptRecord": _CORRUPT_RECORD, "allowSingleQuotes": "false"}


def wire_schema(schema: T.StructType) -> T.StructType:
    return T.StructType(
        [
            T.StructField(
                field.name,
                _WIRE_TYPES.get(type(field.dataType), field.dataType),
                nullable=True,
            )
            for field in schema
        ]
    )


@dataclass(frozen=True, slots=True)
class CdcProjector:
    spec: TableSpec

    def __post_init__(self) -> None:
        if self.spec.kind != "wal_cdc":
            raise ValueError(f"{self.spec.name} requires a dictionary snapshot")

    def envelope_schema(self) -> T.StructType:
        image = wire_schema(self.spec.business_schema())
        source = T.StructType().add("lsn", T.LongType()).add("txId", T.LongType())
        transaction = T.StructType().add("total_order", T.LongType()).add("data_collection_order", T.LongType())
        return (
            T.StructType()
            .add("op", T.StringType())
            .add("before", image)
            .add("after", image)
            .add("source", source)
            .add("transaction", transaction)
        )

    def project(self, events: DataFrame) -> DataFrame:
        schema = self.spec.business_schema()
        keys = self.spec.keys
        wire = wire_schema(schema)
        key_schema = T.StructType([wire[name] for name in keys])
        parsed_key = _parse_json_object(F.col("key"), key_schema)
        event = _parse_json_object(F.col("value"), self.envelope_schema())
        op = event["op"]
        wire_image = F.when(op == "d", event["before"]).otherwise(event["after"])
        tombstone = F.col("value").isNull()

        typed_keys = {name: _decode_field(parsed_key[name], schema[name].dataType) for name in keys}
        invalid_key = reduce(or_, (value.isNull() for value in typed_keys.values()))
        business_key = F.when(
            ~invalid_key,
            F.struct(*(value.alias(name) for name, value in typed_keys.items())),
        )

        key_mismatch = reduce(
            or_,
            (~parsed_key[name].eqNullSafe(wire_image[name]) for name in keys),
        )
        row_image = F.when(
            wire_image.isNotNull(),
            F.struct(*(_decode_field(wire_image[field.name], field.dataType).alias(field.name) for field in schema)),
        )

        projected = events.select(
            "*",
            business_key.alias("business_key"),
            row_image.alias("row_image"),
            op.alias("_op"),
            event["source"]["lsn"].alias("_lsn"),
            event["source"]["txId"].alias("_tx_id"),
            event["transaction"]["total_order"].alias("_tx_order"),
            event["transaction"]["data_collection_order"].alias("_collection_order"),
            tombstone.alias("_is_tombstone"),
            wire_image.alias("_wire_image"),
            key_mismatch.alias("_key_mismatch"),
            event.isNull().alias("_invalid_json"),
        )
        live_image = F.col("_op").isin("r", "c", "u")
        missing_required = reduce(
            or_, (F.col(f"row_image.{field.name}").isNull() for field in schema if not field.nullable)
        )
        invalid_field = reduce(
            or_,
            (
                F.col(f"_wire_image.{field.name}").isNotNull() & F.col(f"row_image.{field.name}").isNull()
                for field in schema
                if type(field.dataType) in _WIRE_TYPES
            ),
            F.lit(False),
        )
        error = (
            F.when(F.col("business_key").isNull(), F.lit("invalid_key"))
            .when(F.col("_is_tombstone"), F.lit(None).cast("string"))
            .when(F.col("_invalid_json"), F.lit("invalid_envelope"))
            .when(F.col("_op").isNull() | ~F.col("_op").isin("r", "c", "u", "d"), F.lit("invalid_operation"))
            .when(live_image & F.col("row_image").isNull(), F.lit("missing_after_image"))
            .when(live_image & F.col("_key_mismatch"), F.lit("key_image_mismatch"))
            .when(invalid_field, F.lit("invalid_row_field"))
            .when(live_image & missing_required, F.lit("missing_required_field"))
        )
        return projected.withColumn("_error", error).drop("_wire_image", "_key_mismatch", "_invalid_json")


def _parse_json_object(value: Column, schema: T.StructType) -> Column:
    # Spark can stop parsing after the first JSON object. Read a field after
    # the object so ordinary trailing garbage is caught as malformed input.
    wrapper_schema = (
        T.StructType().add("record", schema).add("complete", T.BooleanType()).add(_CORRUPT_RECORD, T.StringType())
    )
    wrapper = F.from_json(
        F.concat(F.lit('{"record":'), value.cast("string"), F.lit(',"complete":true}')),
        wrapper_schema,
        _JSON_OPTIONS,
    )
    return F.when(wrapper["complete"] & wrapper[_CORRUPT_RECORD].isNull(), wrapper["record"])


def _decode_field(value: Column, target: T.DataType) -> Column:
    if isinstance(target, T.DecimalType):
        return value.try_cast(target)
    if isinstance(target, T.DateType):
        return F.date_from_unix_date(value)
    if isinstance(target, T.TimestampNTZType):
        epoch = F.lit("1970-01-01 00:00:00").cast("timestamp_ntz")
        return F.when(
            value.between(-9_223_372_036_854_775, 9_223_372_036_854_775),
            F.timestamp_add("MILLISECOND", value, epoch),
        )
    return value
