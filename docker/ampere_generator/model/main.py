"""Run PostgreSQL generation, source reads, and target checks.

The CLI resolves settings, selects daily or backfill execution, and reports the
committed batch identifiers.
"""

import argparse
import os
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from uuid import UUID

import yaml
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from ampere_generator.config import RuntimePolicy, load_runtime_policy
from ampere_generator.domain.models import RunSpec
from ampere_generator.persistence.batches import BatchLedger
from ampere_generator.persistence.readers import managed_engine, read_stores
from ampere_generator.runner import run_backfill, run_daily
from ampere_generator.settings import ClusterDatasetSettings, DatabaseSettings


def build_parser() -> argparse.ArgumentParser:
    """Define the target checks, reads, and generation commands."""
    parser = argparse.ArgumentParser(prog="ampere_generator")
    parser.add_argument(
        "--env-file",
        default=None,
        type=Path,
        help="When omitted, settings read the process environment",
    )
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument("--check-target", action="store_true")
    actions.add_argument("--list-stores", action="store_true")
    actions.add_argument("--run-date", type=date.fromisoformat)
    actions.add_argument("--start-date", type=date.fromisoformat)
    parser.add_argument("--end-date", type=date.fromisoformat)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--generation-request-id")
    parser.add_argument(
        "--inflation",
        type=str.lower,
        choices=("true", "false"),
        nargs="?",
        const="true",
        default="false",
        help="Apply the catalog policy to each requested date, including non-Mondays",
    )
    parser.add_argument("--config", type=Path)
    parser.add_argument("--target-from-env", action="store_true", help="Read the target from environment variables")
    return parser


def run_generation(
    database: DatabaseSettings,
    policy: RuntimePolicy,
    spec: RunSpec,
    *,
    dataset_id: UUID,
    contract_version: int,
    is_range: bool,
    force_inflation: bool = False,
) -> None:
    """Run one daily request or backfill and report committed batches.

    Args:
        database: Resolved PostgreSQL connection settings.
        policy: Validated generation policy and execution limits.
        spec: Inclusive business dates and optional seed or request ID.
        dataset_id: Registered dataset to generate.
        contract_version: Source contract version recorded in the ledger.
        is_range: Whether to dispatch to the range runner, even for one date.
        force_inflation: Whether to apply the catalog policy outside Mondays.
    """
    schema = database.schema_name
    ledger = BatchLedger(control_schema=schema, source_schema=schema)
    options = {
        **policy.runner_arguments(force_inflation=force_inflation),
        "contract_version": contract_version,
        "name_factory": None,
        "force_inflation": force_inflation,
    }
    with managed_engine(database) as engine:
        if is_range:
            run_backfill(engine, ledger, dataset_id, spec, **options)
        else:
            run_daily(
                engine,
                ledger,
                dataset_id,
                spec.start_date,
                root_seed=spec.seed,
                request_id=spec.request_id,
                manual_run_id=os.environ.get("AMPERE_MANUAL_RUN_ID") or None,
                **options,
            )


def main(argv: Sequence[str] | None = None) -> int:
    """Run a generator command and report its exit status.

    Args:
        argv: Command-line arguments, or None to read the process arguments.

    Returns:
        Zero when the command finishes successfully.

    Raises:
        SystemExit: Argument parsing fails or a command exits with an error.
    """
    parser = build_parser()
    args = parser.parse_args(argv)

    is_range = args.start_date is not None
    if is_range != (args.end_date is not None):
        parser.error("--start-date and --end-date must be supplied together")

    request_id = args.generation_request_id
    if request_id is not None:
        request_id = request_id.strip()
        if args.run_date is None or not request_id:
            parser.error("--generation-request-id requires --run-date and a nonblank ID")

    if args.seed is not None and not -(2**63) <= args.seed < 2**63:
        parser.error("--seed must fit the PostgreSQL bigint used by the ledger")

    if is_range and args.start_date > args.end_date:
        parser.error("--start-date must be on or before --end-date")

    spec = None
    if args.run_date is not None:
        spec = RunSpec(args.run_date, args.run_date, seed=args.seed, request_id=request_id)
    elif is_range:
        spec = RunSpec(args.start_date, args.end_date, seed=args.seed)
    if args.inflation == "true" and spec is None:
        parser.error("--inflation requires a daily or range generation request")

    if args.env_file is not None and not args.env_file.is_file():
        parser.error("the requested dotenv file does not exist")

    try:
        policy = load_runtime_policy(args.config)
    except (OSError, UnicodeError, yaml.YAMLError, ValueError):
        parser.error("could not load valid generator configuration")

    try:
        if args.target_from_env:
            database = DatabaseSettings(_env_file=args.env_file)
            dataset = ClusterDatasetSettings(_env_file=args.env_file)
            url = database.sqlalchemy_url()
            if not url.host or url.query:
                raise ValueError("The PostgreSQL target requires a host and no URL query overrides")
        else:
            dataset = policy.target
            database = DatabaseSettings.from_target(policy.target, args.env_file)
    except (OSError, UnicodeError, ValidationError):
        parser.error("invalid PostgreSQL or dataset settings")
    except ValueError as error:
        parser.error(str(error))

    if args.check_target:
        print(f"Target check passed for {database.sqlalchemy_url().database}.{database.schema_name}")
        return 0

    if spec is not None:
        try:
            run_generation(
                database,
                policy,
                spec,
                dataset_id=dataset.dataset_id,
                contract_version=dataset.contract_version,
                is_range=is_range,
                force_inflation=args.inflation == "true",
            )
        except SQLAlchemyError:
            parser.exit(1, "ampere_generator: PostgreSQL generation failed\n")
        except (ValueError, RuntimeError, OSError) as error:
            parser.exit(1, f"ampere_generator: {error}\n")
        return 0

    try:
        stores = read_stores(database)
    except (SQLAlchemyError, ValueError):
        parser.error("could not read stores from the selected PostgreSQL target")

    print(f"Loaded {len(stores)} stores")
    for store in stores:
        zones = ", ".join(str(zone_id) for zone_id in store.zone_ids)
        print(f"{store.id}: {store.name} ({store.city}) — zones: {zones}")
    return 0
