"""Prepare private DuckDB catalogs backed by published Iceberg snapshots."""

from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import urlparse

import duckdb
import yaml

from duckdb_runtime import httpfs_settings, runtime_settings
from tools.contracts.ampere_contract import load_contract

CONTRACT = load_contract()
EXTENSIONS = ("httpfs", "avro", "iceberg")


def required(name: str) -> str:
    """Read a required deployment setting."""
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Missing required setting: {name}")
    return value


def ident(value: str) -> str:
    """Quote a DuckDB identifier."""
    return '"' + value.replace('"', '""') + '"'


def literal(value: str) -> str:
    """Quote a DuckDB string literal."""
    return "'" + value.replace("'", "''") + "'"


def connect(workspace: Path) -> duckdb.DuckDBPyConnection:
    """Open DuckDB with preinstalled, version-matched extensions."""
    tls = httpfs_settings()
    con = duckdb.connect(str(workspace), config=runtime_settings(workspace))
    try:
        for extension in EXTENSIONS:
            con.execute(f"LOAD {extension}")
        # httpfs registers its TLS options only after loading.
        for key, value in tls.items():
            con.execute(f"SET {key} = ?", [value])
    except Exception:
        con.close()
        raise
    return con


def prepare_secrets(con: duckdb.DuckDBPyConnection) -> None:
    """Configure pod-local Lakekeeper and MinIO credentials."""
    endpoint = required("MINIO_S3_ENDPOINT")
    parsed = urlparse(endpoint if "://" in endpoint else "http://" + endpoint)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("MINIO_S3_ENDPOINT must be an HTTP(S) host without credentials")
    con.execute(
        "CREATE OR REPLACE PERSISTENT SECRET analytics_s3 (TYPE S3, PROVIDER CONFIG, "
        f"KEY_ID {literal(required('MINIO_ACCESS_KEY'))}, "
        f"SECRET {literal(required('MINIO_SECRET_KEY'))}, "
        f"ENDPOINT {literal(parsed.netloc)}, REGION 'us-east-1', URL_STYLE 'path', "
        f"USE_SSL {'true' if parsed.scheme == 'https' else 'false'})"
    )
    con.execute(
        "CREATE OR REPLACE PERSISTENT SECRET analytics_lakekeeper (TYPE ICEBERG, "
        f"CLIENT_ID {literal(required('LAKEKEEPER_CLIENT_ID'))}, "
        f"CLIENT_SECRET {literal(required('LAKEKEEPER_CLIENT_SECRET'))}, "
        f"OAUTH2_SERVER_URI {literal(required('LAKEKEEPER_OAUTH_URI'))}, "
        f"OAUTH2_SCOPE {literal(required('LAKEKEEPER_SCOPE'))}, "
        f"ENDPOINT {literal(required('LAKEKEEPER_CATALOG_URI'))})"
    )


def warehouse(layer: str) -> str:
    """Reject warehouses outside the explicit Ampere downstream bindings."""
    value = required(f"ICEBERG_{layer.upper()}_WAREHOUSE")
    if value != f"ampere-{layer}":
        raise ValueError(f"Expected the isolated ampere-{layer} warehouse for {layer}")
    return value


def attach_iceberg(con, layer: str, alias: str, *, read_only: bool) -> None:
    """Attach only the named Ampere warehouse."""
    mode = ", READ_ONLY" if read_only else ""
    con.execute(f"ATTACH {literal(warehouse(layer))} AS {ident(alias)} (TYPE iceberg{mode})")


def attach_pinned_input(con, workspace: Path, layer: str, *, read_only: bool) -> None:
    """Attach the catalog and the local views that reference its pinned snapshots."""
    attach_iceberg(con, layer, "published_input", read_only=True)
    options = " (READ_ONLY)" if read_only else ""
    pinned = literal(str(workspace.parent / "pinned.duckdb"))
    con.execute(f"ATTACH {pinned} AS {ident(f'iceberg_{layer}')}{options}")


def metadata(con, table: str) -> tuple[str, int | None]:
    """Read one table identity and current snapshot from its REST response."""
    row = con.execute(
        f"""SELECT variant_extract(metadata, 'table-uuid')::VARCHAR,
                   variant_extract(metadata, 'current-snapshot-id')::BIGINT
            FROM iceberg_load_table_response({table})"""
    ).fetchone()
    if row is None or row[0] is None:
        raise RuntimeError(f"No Iceberg table UUID for {table}")
    return row[0], None if row[1] in (None, -1) else row[1]


def relation(catalog: str, schema: str, table: str) -> str:
    """Format a fully qualified DuckDB relation."""
    return ".".join(map(ident, (catalog, schema, table)))


def pinned_sql(con, remote: str, entry: dict) -> str:
    """Return a named table query that checks identity and freezes the snapshot."""
    uuid, _ = metadata(con, remote)
    if uuid != entry["uuid"]:
        raise RuntimeError(f"Iceberg table changed identity for {remote}")
    snapshot_id = entry["snapshot_id"]
    if snapshot_id is None:
        # The publication observed an empty table. Even if it now has a
        # snapshot, preserve the empty input and use its contracted columns.
        return f"SELECT * FROM {remote} WHERE false"
    if not isinstance(snapshot_id, int) or snapshot_id < 0:
        raise ValueError(f"Invalid snapshot ID for {remote}")
    return f"SELECT * FROM {remote} AT (VERSION => {snapshot_id})"


def prepare_pinned(con, upstream: str, inputs: dict) -> None:
    """Create views that remain reproducible between dbt connections."""
    local = f"iceberg_{upstream}"
    con.execute(f"CREATE SCHEMA {ident(local)}.{ident(upstream)}")
    versions = inputs.get("tables", {})
    expected = {spec.name for spec in CONTRACT.layer_tables(f"ampere_{upstream}")}
    if set(versions) != expected:
        raise ValueError(f"{upstream} publication has an incomplete Iceberg table set")
    for table, entry in sorted(versions.items()):
        remote = relation("published_input", f"ampere_{upstream}", table)
        view = relation(local, upstream, table)
        con.execute(f"CREATE VIEW {view} AS {pinned_sql(con, remote, entry)}")


def write_profile(workspace: Path, upstream: str, layer: str, profile_dir: Path) -> None:
    """Configure the same workspace, extensions and attachments for dbt."""
    profile_dir.mkdir(parents=True)
    profile = {
        "ampere_analytics": {
            "target": "local",
            "outputs": {
                "local": {
                    "type": "duckdb",
                    "path": str(workspace),
                    "schema": "main",
                    "threads": int(os.getenv("DBT_THREADS", "1")),
                    "extensions": list(EXTENSIONS),
                    "settings": {**runtime_settings(workspace), **httpfs_settings()},
                    "attach": [
                        {"path": warehouse(upstream), "alias": "published_input", "type": "iceberg"},
                        {"path": str(workspace.parent / "pinned.duckdb"), "alias": f"iceberg_{upstream}"},
                        {"path": str(workspace.parent / "staged.duckdb"), "alias": f"iceberg_{layer}"},
                    ],
                },
            },
        },
    }
    (profile_dir / "profiles.yml").write_text(yaml.safe_dump(profile, sort_keys=False), encoding="utf-8")
