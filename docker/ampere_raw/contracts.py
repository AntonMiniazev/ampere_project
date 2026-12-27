"""Resolve ampere_raw table specifications and Spark types from the shared contract."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Self

from pyspark.sql import types as T

from tools.contracts.ampere_contract import AmpereContract, ResolvedTable


@dataclass(frozen=True, slots=True)
class SourceField:
    name: str
    source_type: str
    type_text: str
    source_nullable: bool


@dataclass(frozen=True, slots=True)
class TableSpec:
    name: str
    kind: str
    keys: tuple[str, ...]
    fields: tuple[SourceField, ...]
    month_column: str | None = None

    @classmethod
    def from_table(cls, table: ResolvedTable) -> Self:
        policy = table.ingestion
        if table.layer != "ampere_raw" or policy is None:
            raise ValueError("Expected an ampere_raw table")
        fields = tuple(
            SourceField(
                name=column["name"],
                source_type=column["source_type"],
                type_text=column["type_text"],
                source_nullable=column["source_nullable"],
            )
            for column in table.columns
            if column["name"] in policy["business_columns"]
        )
        month_column = None
        if table.partition_spec:
            if len(table.partition_spec) != 1 or table.partition_spec[0]["transform"] != "months":
                raise ValueError(f"Unsupported Raw partition spec for {table.name}")
            month_column = table.partition_spec[0]["source"]
        return cls(table.name, policy["kind"], policy["entity_keys"], fields, month_column)

    def business_schema(self) -> T.StructType:
        return T.StructType(
            [
                T.StructField(
                    field.name,
                    spark_type(field.type_text),
                    field.source_nullable,
                )
                for field in self.fields
            ]
        )


def build_specs(contract: AmpereContract) -> Mapping[str, TableSpec]:
    tables = contract.layer_tables("ampere_raw")
    if not tables:
        raise ValueError("No ampere_raw tables found in contract")

    specs = {table.name: TableSpec.from_table(table) for table in tables}
    return MappingProxyType(specs)


def spark_type(type_text: str) -> T.DataType:
    constructors = {
        "int": T.IntegerType,
        "string": T.StringType,
        "boolean": T.BooleanType,
        "date": T.DateType,
        "timestamp_ntz": T.TimestampNTZType,
    }
    if type_text in constructors:
        return constructors[type_text]()
    decimal = re.fullmatch(r"decimal\((\d+),(\d+)\)", type_text)
    if decimal:
        return T.DecimalType(int(decimal[1]), int(decimal[2]))
    raise ValueError(f"Unsupported Raw type {type_text!r}")
