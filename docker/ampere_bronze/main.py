"""Run a single Bronze stage against an immutable set of Raw table versions."""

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

from pyspark.sql import SparkSession, functions as F

from ampere_bronze.iceberg import (
    BRONZE_CATALOG,
    FACT_TABLES,
    RAW_CATALOG,
    Table,
    current_version,
    latest_events,
    merge_table,
    read_version,
    replace_table,
    stage_changes,
    validate_events,
    validate_target,
    validate_winners,
)
from ampere_bronze.maintenance import CATALOGS as MAINTENANCE_CATALOGS, compact
from tools.contracts.ampere_contract import load_contract
from tools.contracts.publications import begin, complete, save_work

logger = logging.getLogger("ampere_bronze")
LAYER = "bronze"
STATE_VERSION = 1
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
    """Use a stable directory per publication under an isolated S3 prefix."""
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
        "prepared": {},
        "tables": {},
        "changes": {},
    }


def delete_finished_staging(spark: SparkSession, root: str) -> None:
    """Free staged winners after publication and retain downstream change images."""
    try:
        path = spark._jvm.org.apache.hadoop.fs.Path(f"{root}/winners")
        fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        if fs.exists(path) and not fs.delete(path, True):
            logger.warning("Could not remove Bronze staging at %s", path)
    except Exception:
        logger.warning("Could not remove Bronze staging at %s", root, exc_info=True)


def prepare_table(
    spark: SparkSession,
    table: Table,
    mode: str,
    raw_version: dict[str, Any],
    before: dict[str, Any] | None,
    prefix: str,
) -> dict[str, Any]:
    """Stage the winning rows and prior relationships used for a retry."""
    validate_target(spark, table)
    initial = current_version(spark, table.target)
    prior = before or initial

    if mode == "daily":
        if before is None:
            raise RuntimeError(f"Missing Bronze baseline for {table.name}. Start a full rebuild.")
        if initial["uuid"] != before["uuid"]:
            raise RuntimeError(f"{table.target} was recreated. Start a full rebuild.")
        if raw_version["uuid"] != before["raw_uuid"]:
            raise RuntimeError(f"{table.source} was recreated. Start a full rebuild.")

    raw = read_version(spark, table.source, raw_version)
    low = prior.get("source_order") if mode == "daily" else None
    if mode == "daily" and raw_version["snapshot_id"] == prior["raw_snapshot_id"]:
        return {"target_uuid": initial["uuid"], "high": low, "staged": None, "changes": None}

    high = raw.agg(F.max("_source_order").alias("high")).first()["high"]
    if low is not None and (high is None or high < low):
        raise RuntimeError(f"Raw source order regressed for {table.name}. Start a full rebuild.")
    if mode == "daily" and low == high:
        return {"target_uuid": initial["uuid"], "high": high, "staged": None, "changes": None}

    changes = raw.where(F.col("_source_order") > F.lit(low)) if low is not None else raw
    validate_events(changes, table)
    staged = f"{prefix}/winners/{table.name}"
    latest_events(changes, table).write.mode("overwrite").parquet(staged)
    winners = spark.read.parquet(staged)
    validate_winners(winners, table)
    change_path = None
    if mode == "daily":
        change_path = f"{prefix}/changes/{table.name}"
        stage_changes(spark, winners, table, prior, change_path)
    return {"target_uuid": initial["uuid"], "high": high, "staged": staged, "changes": change_path}


def apply_table(
    spark: SparkSession,
    table: Table,
    mode: str,
    raw_version: dict[str, Any],
    prepared: dict[str, Any],
) -> dict[str, Any]:
    """Commit one table and record its exact output version."""
    if current_version(spark, table.source)["uuid"] != raw_version["uuid"]:
        raise RuntimeError(f"{table.source} was recreated during publication")
    current = current_version(spark, table.target)
    if current["uuid"] != prepared["target_uuid"]:
        raise RuntimeError(f"{table.target} was recreated during publication")
    if prepared["staged"] is not None:
        staged = spark.read.parquet(prepared["staged"])
        if mode == "full":
            replace_table(staged, table)
        else:
            merge_table(spark, staged, table, spark.read.parquet(prepared["changes"]))
        current = current_version(spark, table.target)
    return {
        **current,
        "raw_uuid": raw_version["uuid"],
        "raw_snapshot_id": raw_version["snapshot_id"],
        "source_order": prepared["high"],
    }


def run(
    spark: SparkSession,
    mode: str,
    stage: str,
    publication_id: str,
    input_id: str | None,
    root: str,
) -> None:
    """Resume prepared tables and publish only after both stages complete."""
    publication = begin(LAYER, publication_id, mode, input_id)
    if publication["completed"]:
        if publication["previous"].get("work_root") == root:
            delete_finished_staging(spark, root)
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
        prepared = work["prepared"].get(table.name)
        if prepared is None:
            prepared = prepare_table(spark, table, mode, raw_version, previous.get(table.name), root)
            work["prepared"][table.name] = prepared
            save_work(LAYER, publication_id, work)
        work["tables"][table.name] = apply_table(spark, table, mode, raw_version, prepared)
        if prepared["changes"] is not None:
            work["changes"][table.name] = prepared["changes"]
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
        complete(
            LAYER,
            publication_id,
            {"tables": work["tables"], "changes": work["changes"], "work_root": root},
        )
        delete_finished_staging(spark, root)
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
