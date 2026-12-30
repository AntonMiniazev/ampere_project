"""Run Bronze streaming or rebuild against a published Raw boundary."""

from argparse import ArgumentParser
from collections.abc import Iterable
from hashlib import sha256
import json
import logging
import os
import re
from time import monotonic
from typing import Any
from urllib.parse import urlsplit

from pyspark.sql import SparkSession

from ampere_bronze.iceberg import (
    BRONZE_CATALOG,
    FACT_TABLES,
    RAW_CATALOG,
    Table,
    current_version,
    latest_events,
    read_version,
    replace_table,
    validate_events,
    validate_target,
    validate_winners,
)
from ampere_bronze.maintenance import CATALOGS as MAINTENANCE_CATALOGS, compact
from tools.contracts.ampere_contract import load_contract
from ampere_bronze.streaming import stream_table
from tools.contracts.publications import begin, complete, save_work

logger = logging.getLogger("ampere_bronze")
LAYER = "bronze"
STATE_VERSION = 2
RAW_PUBLICATIONS = "s3a://ampere-raw/checkpoints/ampere_raw/publications"


def table_specs() -> tuple[Table, ...]:
    """Resolve the Bronze schemas and the corresponding Raw physical keys."""
    contract = load_contract()
    tables = tuple(Table(raw, contract.table("ampere_bronze", raw.name)) for raw in contract.layer_tables("ampere_raw"))
    if not FACT_TABLES < {table.name for table in tables}:
        raise ValueError("Bronze contract must include the lookup and fact tables")
    for table in tables:
        if table.raw.ingestion is None or table.columns != table.raw.ingestion["business_columns"]:
            raise ValueError(f"Bronze and Raw business columns disagree for {table.name}")
    return tables


def work_location(prefix: str, publication_id: str) -> str:
    """Allocate a retry-stable directory when a new checkpoint is needed."""
    location = urlsplit(prefix)
    if (
        location.scheme != "s3a"
        or not location.hostname
        or not location.path.strip("/")
        or location.username
        or location.password
        or location.port
        or location.query
        or location.fragment
        or any(part in {".", ".."} for part in location.path.split("/"))
    ):
        raise ValueError("Supply a dedicated s3a://bucket/prefix for Bronze publication work")
    directory = sha256(publication_id.encode("utf-8")).hexdigest()
    return f"{prefix.rstrip('/')}/{directory}"


def freeze_input(spark: SparkSession, tables: Iterable[Table], root: str, input_id: str | None) -> dict[str, Any]:
    """Use the Raw run's exact versions, or pin current inputs for a manual run."""
    if input_id is None:
        versions = {table.name: current_version(spark, table.source) for table in tables}
    else:
        if not re.fullmatch(r"[0-9a-f]{64}", input_id):
            raise ValueError("Invalid Raw publication ID")
        rows = spark.read.text(f"{RAW_PUBLICATIONS}/{input_id}.json", wholetext=True).take(2)
        if len(rows) != 1:
            raise ValueError("Expected one Raw publication manifest")
        versions = json.loads(rows[0]["value"])
        if not isinstance(versions, dict) or set(versions) != {table.name for table in tables}:
            raise ValueError("Raw publication does not cover all contracted tables")
        for version in versions.values():
            if (
                not isinstance(version, dict)
                or not isinstance(version.get("uuid"), str)
                or not version["uuid"]
                or "snapshot_id" not in version
                or (version["snapshot_id"] is not None and type(version["snapshot_id"]) is not int)
            ):
                raise ValueError("Invalid table version in Raw publication")
    return {
        "version": STATE_VERSION,
        "root": root,
        "raw": versions,
        "tables": {},
    }


def rebuild_table(spark: SparkSession, table: Table, source: dict) -> None:
    """Recover a complete target from one pinned Raw snapshot."""
    raw = read_version(spark, table.source, source)
    validate_events(raw, table)
    winners = latest_events(raw, table).persist()
    try:
        validate_winners(winners, table)
        replace_table(winners, table)
    finally:
        winners.unpersist()


def run(
    spark: SparkSession,
    mode: str,
    stage: str,
    publication_id: str,
    input_id: str | None,
    root: str,
) -> None:
    """Resume finished tables and publish only after both stages complete."""
    publication = begin(LAYER, publication_id, mode, input_id)
    if publication["completed"]:
        logger.info("Bronze publication already complete id=%s", publication_id)
        return

    specs = table_specs()
    names = {table.name for table in specs}
    previous = publication["previous"].get("tables", {})
    if mode == "daily" and set(previous) != names:
        raise RuntimeError("Complete the Bronze full rebuild before starting daily loads")

    work = publication["work"]
    if not work:
        if stage != "dimensions":
            raise RuntimeError("Complete the Bronze dimensions stage before starting facts")
        work = freeze_input(spark, specs, root, input_id)
        save_work(LAYER, publication_id, work)
    if work["version"] != STATE_VERSION or work["root"] != root or set(work["raw"]) != names:
        raise RuntimeError("Bronze work layout changed during publication")
    if stage == "facts" and not (names - FACT_TABLES) <= work["tables"].keys():
        raise RuntimeError("Complete the Bronze dimensions stage before starting facts")

    for table in specs:
        if (table.name in FACT_TABLES) != (stage == "facts") or table.name in work["tables"]:
            continue
        started = monotonic()
        raw_version = work["raw"][table.name]
        validate_target(spark, table)
        before = previous.get(table.name)
        checkpoint = None
        if mode == "full":
            rebuild_table(spark, table, raw_version)
        else:
            if current_version(spark, table.target)["uuid"] != before["uuid"]:
                raise RuntimeError(f"{table.target} was recreated. Rebuild Bronze.")
            checkpoint = stream_table(spark, table, raw_version, before, root)
        spark.catalog.refreshTable(table.target)
        work["tables"][table.name] = {
            **current_version(spark, table.target),
            "raw_uuid": raw_version["uuid"],
            "raw_snapshot_id": raw_version["snapshot_id"],
            "checkpoint": checkpoint,
        }
        save_work(LAYER, publication_id, work)
        logger.info("Bronze table complete mode=%s table=%s seconds=%.1f", mode, table.name, monotonic() - started)

    if stage == "facts":
        if set(work["tables"]) != names:
            raise RuntimeError("Bronze publication does not cover all contracted tables")
        for table in specs:
            if current_version(spark, table.source)["uuid"] != work["raw"][table.name]["uuid"]:
                raise RuntimeError(f"{table.source} was recreated during publication")
            current = current_version(spark, table.target)
            output = work["tables"][table.name]
            if current["uuid"] != output["uuid"] or current["snapshot_id"] != output["snapshot_id"]:
                raise RuntimeError(f"{table.target} changed outside the pending publication")
        complete(LAYER, publication_id, {"tables": work["tables"]})
        logger.info("Bronze publication complete id=%s", publication_id)


def main() -> None:
    """Read SparkApplication arguments and inject catalog credentials."""
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("full", "daily"))
    parser.add_argument("--stage", required=True, choices=("dimensions", "facts", "maintenance"))
    parser.add_argument("--publication-id")
    parser.add_argument("--input-publication-id")
    parser.add_argument("--work-prefix")
    args = parser.parse_args()
    if args.stage != "maintenance" and not all((args.mode, args.publication_id, args.work_prefix)):
        parser.error("Bronze loading requires --mode, --publication-id and --work-prefix")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARN)

    spark = (
        SparkSession.builder.appName(f"ampere-bronze-{args.stage}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        credential = os.environ["LAKEKEEPER_CLIENT_ID"] + ":" + os.environ["LAKEKEEPER_CLIENT_SECRET"]
        if args.stage == "maintenance":
            for catalog in MAINTENANCE_CATALOGS.values():
                spark.conf.set(f"spark.sql.catalog.{catalog}.credential", credential)
            compact(spark)
        else:
            for catalog in (RAW_CATALOG, BRONZE_CATALOG):
                spark.conf.set(f"spark.sql.catalog.{catalog}.credential", credential)
            root = work_location(args.work_prefix, args.publication_id)
            run(spark, args.mode, args.stage, args.publication_id, args.input_publication_id or None, root)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
