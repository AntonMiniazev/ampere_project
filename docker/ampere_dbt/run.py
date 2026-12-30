"""Build one isolated Silver or Gold publication and record complete outputs."""

from __future__ import annotations

import os
import shutil
import subprocess
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from catalog import attach_iceberg, attach_pinned_input, connect, prepare_pinned, prepare_secrets, required, write_profile
from publish import attach_staged, load_models, publish, published_versions
from scope import gold_months, prepare_changed_rows, prepare_previous_silver, write_affected_ids
from tools.contracts.publications import begin, complete, save_work

UPSTREAM = {"silver": "bronze", "gold": "silver"}


def build(layer: str, mode: str, scratch: Path, job: dict) -> dict:
    """Build validated dbt outputs and merge isolated Iceberg tables."""
    workspace = scratch / "ampere_work.duckdb"
    profile = scratch / "profiles"
    target_dir = scratch / "dbt_target"
    project_dir = Path(required("DBT_PROJECT_DIR"))
    upstream = UPSTREAM[layer]
    changed = set()
    with connect(workspace) as con:
        prepare_secrets(con)
        attach_pinned_input(con, workspace, upstream, read_only=False)
        prepare_pinned(con, upstream, job["inputs"])
        if layer == "silver" and mode == "daily":
            changed = prepare_changed_rows(con, job["previous_inputs"]["tables"], job["inputs"]["tables"])
            write_affected_ids(con, changed)
    write_profile(workspace, upstream, layer, profile)

    months = sorted({
        date.fromisoformat(value).replace(day=1).isoformat()
        for entry in job["pending"] for value in entry.get("affected_months", ())
    })
    if layer == "gold" and mode == "daily" and not months:
        return {"tables": job["previous"]["tables"], "affected_months": months}
    env = {
        **os.environ,
        "GOLD_AFFECTED_MONTHS": ",".join(months),
        "DBT_LOG_PATH": str(scratch / "logs"),
        "DBT_TARGET_PATH": str(target_dir),
    }
    subprocess.run(
        [
            "dbt", "build", "--select", f"tag:{layer}",
            "--project-dir", str(project_dir), "--profiles-dir", str(profile),
            "--target-path", str(target_dir),
        ],
        env=env, check=True,
    )
    specs = load_models(target_dir / "manifest.json", layer)
    with connect(workspace) as con:
        attach_staged(con, workspace)
        con.execute("SET ignore_target_file_size_for_partitioned_tables=true")
        if layer == "silver" and mode == "daily":
            # Derive old date slices from the previous immutable Silver outputs,
            # so retries still remove rows that moved after a partial publish.
            attach_iceberg(con, "silver", "silver_before", read_only=True)
            prepare_previous_silver(con, job["previous"])
            months = job["work"].get("affected_months")
            if months is None:
                # The post-dbt connection does not inherit dbt's attachments.
                attach_pinned_input(con, workspace, upstream, read_only=True)
                months = gold_months(con, changed)
                save_work(layer, job["id"], {"affected_months": months})
        publish(con, layer, mode, specs, months, job["previous"])
    return {"tables": published_versions(workspace, layer), "affected_months": months}


def main() -> None:
    """Begin or resume an isolated dbt publication."""
    layer = required("ICEBERG_LAYER")
    if layer not in UPSTREAM:
        raise ValueError("ICEBERG_LAYER must be silver or gold")
    run_mode = required("ICEBERG_RUN_MODE")
    mode = {"full_history": "full", "daily_refresh": "daily"}.get(run_mode)
    if not mode:
        raise ValueError("ICEBERG_RUN_MODE must be full_history or daily_refresh")
    run_id = required("AMPERE_PUBLICATION_ID")
    input_id = os.getenv("AMPERE_INPUT_PUBLICATION_ID", "").strip() or None
    scratch_root = Path(os.getenv("DUCKDB_SCRATCH_ROOT", "/app/artifacts"))
    scratch_root.mkdir(parents=True, exist_ok=True)
    if mode == "full":
        minimum = int(os.getenv("ICEBERG_FULL_STAGE_MIN_FREE_GB", "16")) * 1024**3
        if shutil.disk_usage(scratch_root).free < minimum:
            raise RuntimeError(f"Full rebuild requires {minimum // 1024**3} GiB free DuckDB scratch")
    job = begin(layer, run_id, mode, input_id)
    if job["completed"]:
        print(f"Reused completed {layer} publication {run_id}", flush=True)
        return
    with TemporaryDirectory(dir=scratch_root, prefix=f"{layer}_") as run_dir:
        output = build(layer, mode, Path(run_dir), job)
    complete(layer, run_id, output)
    print(f"Completed {layer} publication {run_id}", flush=True)


if __name__ == "__main__":
    main()
