"""Reset only the parallel Raw warehouse and native streaming checkpoints."""

import argparse
import logging
import os
from contextlib import suppress

import boto3
from botocore.config import Config
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NoSuchTableError
from tools.contracts.ampere_contract import AmpereContract, load_contract

from ampere_bootstrap.iceberg import definition, ensure_table, open_catalog

WAREHOUSE = "ampere-raw"
PREFIX = "checkpoints/ampere_raw/"
READY = PREFIX + "_READY"


def reset_raw(catalog: RestCatalog, storage, contract: AmpereContract) -> None:
    """Invalidate readiness, purge owned tables, clear checkpoints and rebuild."""
    if catalog.name != WAREHOUSE or catalog.properties.get("warehouse") != WAREHOUSE:
        raise ValueError("Refusing to reset another warehouse")
    tables = contract.layer_tables("ampere_raw")
    if not tables or any(t.namespace != "ampere_raw" or t.layer != "ampere_raw" for t in tables):
        raise ValueError("Invalid Raw contract")
    plans = [(table, definition(table)) for table in tables]
    catalog.create_namespace_if_not_exists("ampere_raw")
    storage.delete_object(Bucket=WAREHOUSE, Key=READY)
    for _, spec in plans:
        with suppress(NoSuchTableError):
            catalog.purge_table(spec["identifier"])
    # Re-list the first page after each delete to verify the prefix is empty.
    while page := storage.list_objects_v2(Bucket=WAREHOUSE, Prefix=PREFIX, MaxKeys=1000).get("Contents"):
        objects = [{"Key": item["Key"]} for item in page]
        result = storage.delete_objects(Bucket=WAREHOUSE, Delete={"Objects": objects})
        if result.get("Errors") or len(result.get("Deleted", [])) != len(objects):
            raise RuntimeError("Failed to clear Raw checkpoints")
    for table, spec in plans:
        ensure_table(catalog, table, spec, fresh=True)
    storage.put_object(Bucket=WAREHOUSE, Key=READY, Body=b"")


def main() -> None:
    """Require explicit confirmation before opening the dedicated Raw clients."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm-reset-ampere-raw", action="store_true", required=True)
    parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    storage = boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    reset_raw(open_catalog(WAREHOUSE), storage, load_contract())


if __name__ == "__main__":
    main()
