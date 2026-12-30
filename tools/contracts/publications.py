"""Record reproducible Ampere inputs and completed Iceberg publications in PostgreSQL.

Only small manifests belong here. Airflow's mutation pool serializes actual table
writes. Transactions below protect ledger transitions, never span Spark or dbt jobs.
"""

from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

UPSTREAM = {"bronze": None, "silver": "bronze", "gold": "silver"}


@contextmanager
def _transaction():
    """Use the pod's PostgreSQL environment and isolate the new control schema."""
    with psycopg.connect(connect_timeout=15, row_factory=dict_row) as connection:
        connection.execute("SELECT pg_advisory_xact_lock(hashtext('ampere_pipeline.publications'))")
        if connection.execute("SELECT to_regnamespace('ampere_pipeline') AS namespace").fetchone()["namespace"] is None:
            connection.execute("CREATE SCHEMA ampere_pipeline")
        connection.execute("""
            CREATE TABLE IF NOT EXISTS ampere_pipeline.publications (
                seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                layer text NOT NULL,
                id text NOT NULL,
                mode text NOT NULL,
                input_id text,
                upstream_seq bigint REFERENCES ampere_pipeline.publications(seq),
                work jsonb NOT NULL DEFAULT '{}',
                output jsonb,
                created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                completed_at timestamptz,
                UNIQUE (layer, id)
            )
        """)
        yield connection


def _latest(db, layer):
    return db.execute(
        "SELECT * FROM ampere_pipeline.publications WHERE layer = %s ORDER BY seq DESC LIMIT 1", (layer,)
    ).fetchone()


def _check_input(layer, mode, input_id, previous, source):
    """Reject ambiguous handoffs, stale inputs and daily loads across a rebuild."""
    if mode == "daily" and previous is None:
        raise RuntimeError(f"Initialize {layer} with a full rebuild first")
    if layer == "bronze":
        return
    if not source or source["output"] is None:
        raise RuntimeError("Upstream publication is missing or incomplete")
    if input_id and input_id != source["id"]:
        raise RuntimeError("Requested input is no longer the latest upstream publication")
    if mode == "daily" and source["seq"] < previous["upstream_seq"]:
        raise RuntimeError("Upstream publication regressed")


def begin(layer, publication_id, mode, input_id=None):
    """Freeze the upstream boundary, or resume exactly the same unfinished run."""
    if layer not in UPSTREAM or not publication_id or mode not in {"daily", "full"}:
        raise ValueError("Expected an Ampere layer, publication ID and daily or full mode")
    with _transaction() as db:
        current = _latest(db, layer)
        parent = UPSTREAM[layer]
        if current and current["id"] == publication_id:
            if current["mode"] != mode or current["input_id"] != (input_id or None):
                raise RuntimeError("Publication ID already belongs to a different request")
            if current["output"] is not None:
                return dict(
                    id=publication_id,
                    mode=mode,
                    completed=True,
                    inputs={},
                    previous=current["output"],
                    work={},
                    pending=[],
                )
            run = current
            previous = db.execute(
                """SELECT * FROM ampere_pipeline.publications
                   WHERE layer=%s AND seq < %s AND output IS NOT NULL ORDER BY seq DESC LIMIT 1""",
                (layer, run["seq"]),
            ).fetchone()
        else:
            if current and current["output"] is None and mode != "full":
                raise RuntimeError(f"Resume pending {layer} publication {current['id']} first")
            # A manually requested full replacement can recover from an expired
            # snapshot. Keep the interrupted row for diagnosis and fence stale writes.
            previous = current if mode == "daily" else None
            source = _latest(db, parent) if parent else None
            _check_input(layer, mode, input_id, previous, source)
            run = db.execute(
                """INSERT INTO ampere_pipeline.publications (layer,id,mode,input_id,upstream_seq)
                   VALUES (%s,%s,%s,%s,%s) RETURNING *""",
                (layer, publication_id, mode, input_id or None, source["seq"] if source else None),
            ).fetchone()

        inputs, previous_inputs, pending = {}, {}, []
        if parent:
            inputs = db.execute(
                "SELECT output FROM ampere_pipeline.publications WHERE seq=%s", (run["upstream_seq"],)
            ).fetchone()["output"]
            if mode == "daily":
                if layer == "silver":
                    previous_inputs = db.execute(
                        "SELECT output FROM ampere_pipeline.publications WHERE seq=%s",
                        (previous["upstream_seq"],),
                    ).fetchone()["output"]
                changes = db.execute(
                    """SELECT mode,output FROM ampere_pipeline.publications
                       WHERE layer=%s AND seq > %s AND seq <= %s ORDER BY seq""",
                    (parent, previous["upstream_seq"], run["upstream_seq"]),
                ).fetchall()
                if any(row["mode"] == "full" for row in changes):
                    raise RuntimeError(f"Run a full {layer} rebuild after the upstream rebuild")
                pending = [row["output"] for row in changes]
        return dict(
            id=publication_id,
            mode=mode,
            completed=False,
            inputs=inputs,
            previous_inputs=previous_inputs,
            previous=previous["output"] if previous and mode == "daily" else {},
            work=run["work"],
            pending=pending,
        )


def save_work(layer, publication_id, work):
    """Persist resumable progress and invalidations before changing targets."""
    with _transaction() as db:
        current = _latest(db, layer)
        if not current or current["id"] != publication_id:
            raise RuntimeError("Publication has been superseded")
        result = db.execute(
            "UPDATE ampere_pipeline.publications SET work=%s WHERE layer=%s AND id=%s AND output IS NULL",
            (Jsonb(work), layer, publication_id),
        )
        if result.rowcount != 1:
            raise RuntimeError("No matching pending publication")


def complete(layer, publication_id, output):
    """Make one validated set of snapshots available to the next layer."""
    if not output.get("tables"):
        raise ValueError("A publication requires output table versions")
    with _transaction() as db:
        current = _latest(db, layer)
        if not current or current["id"] != publication_id:
            raise RuntimeError("Publication has been superseded")
        result = db.execute(
            """UPDATE ampere_pipeline.publications SET output=%s, completed_at=clock_timestamp(), work='{}'
               WHERE layer=%s AND id=%s AND output IS NULL""",
            (Jsonb(output), layer, publication_id),
        )
        if result.rowcount != 1:
            raise RuntimeError("No matching pending publication")


def require_latest_gold(publication_id):
    """Prevent refreshing Curie with a stale or partially published Gold layer."""
    with _transaction() as db:
        current = _latest(db, "gold")
        if not current or current["id"] != publication_id or current["output"] is None:
            raise RuntimeError("Expected the latest completed Gold publication")
