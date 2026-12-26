"""Select the PostgreSQL target and run the v2 bootstrap command.

Use the check action to validate and generate seed data without connecting.
Replacing a source requires confirmation through the prompt or CLI flag. Use the CDC
reset option to recreate its Kafka topics as part of a homelab reset.
"""

import argparse
import os
import sys
from pathlib import Path

from confluent_kafka import KafkaException
from sqlalchemy import create_engine
from sqlalchemy.exc import SQLAlchemyError
from yaml import YAMLError

from ampere_bootstrap.cdc_clients import KafkaAdmin, StrimziAdmin
from ampere_bootstrap.cdc_reset import NAMESPACE, CdcReset, rebind_publication
from ampere_bootstrap.config import load_policy
from ampere_bootstrap.persistence.bootstrap import PostgresBootstrap
from ampere_bootstrap.seed.catalog import load_catalog
from ampere_bootstrap.seed.population import build_seed_rows
from ampere_bootstrap.settings import DatabaseSettings, PolicyOverrides, load_postgres_target


def main(argv: list[str] | None = None) -> int:
    """Run the requested bootstrap action.

    Args:
        argv: Command-line arguments, or None to read the process arguments.

    Returns:
        Zero for success or a cancelled reset, or one for a reported failure.

    Raises:
        SystemExit: Argument parsing requested help or rejected the command.
    """
    parser = argparse.ArgumentParser(description="Provision the PostgreSQL source for Ampere generator v2.")
    targets = parser.add_mutually_exclusive_group()
    targets.add_argument("--config", type=Path, help="Bootstrap YAML with a PostgreSQL target")
    targets.add_argument("--target-from-env", action="store_true", help="Read the target from environment variables")
    parser.add_argument("--policy", type=Path, help="YAML overrides for the packaged bootstrap policy")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--check", action="store_true", help="Validate settings and seed data without connecting")
    action.add_argument("--reset", action="store_true", help="Replace the selected v2 dataset after confirmation")
    action.add_argument(
        "--reset-cdc-preserve-source",
        action="store_true",
        help="Recreate CDC topics and snapshot the existing source after confirmation",
    )
    parser.add_argument("--reset-cdc", action="store_true", help="Also reset the Ampere CDC topics")
    parser.add_argument("--confirm-reset", action="store_true", help="Confirm reset in a noninteractive job")
    cluster_target = parser.add_mutually_exclusive_group()
    cluster_target.add_argument("--kube-context", help="Kubernetes context for the CDC reset")
    cluster_target.add_argument("--in-cluster", action="store_true", help="Use the bootstrap pod's service account")
    parser.add_argument("--kafka-broker", help="Ampere Kafka bootstrap server")
    parser.add_argument("--kafka-client-config", type=Path, help="Kafka admin client JSON file")
    args = parser.parse_args(argv)
    cdc_options = (args.kafka_broker, args.kafka_client_config)
    preserve_source = args.reset_cdc_preserve_source
    reset_cdc = args.reset_cdc or preserve_source
    if args.confirm_reset and not (args.reset or preserve_source):
        parser.error("--confirm-reset requires a reset action")
    if args.reset_cdc and not args.reset:
        parser.error("--reset-cdc requires --reset")
    if reset_cdc:
        if not all(cdc_options) or not (args.kube_context or args.in_cluster):
            parser.error("CDC reset requires a Kubernetes target and both Kafka client options")
        if args.in_cluster and not os.environ.get("KUBERNETES_SERVICE_HOST"):
            parser.error("--in-cluster requires a Kubernetes pod")
    else:
        if any(cdc_options) or args.kube_context or args.in_cluster:
            parser.error("Kafka and Kubernetes options require a CDC reset action")

    try:
        target = (
            DatabaseSettings()
            if args.target_from_env
            else DatabaseSettings.from_target(load_postgres_target(args.config))
        )
        overrides = PolicyOverrides().model_dump(exclude_none=True)
        policy = load_policy(args.policy, overrides)
        url = target.sqlalchemy_url()
        if args.check:
            rows = build_seed_rows(policy, load_catalog())
            print(f"Validated {url.database}.{target.schema_name} with {sum(map(len, rows.values()))} seed rows")
            return 0

        if args.reset:
            print(
                f"Reset {url.database}.{target.schema_name} on {url.host}:{url.port or 5432}. "
                "This permanently removes the existing Ampere tables and their data, then recreates them. "
                "It also clears the generator's recorded progress for this source. "
                f"It seeds {policy.n_of_init_clients:,} clients and {policy.n_delivery_resource:,} couriers. "
                "Orders, payments, and tracking history will start empty."
            )
            if args.reset_cdc:
                print(
                    "This also stops the Ampere CDC connector and permanently recreates "
                    "the nine data topics and their transaction topic. "
                    "Keep the generator and all readers paused until the reset finishes. "
                    "Raw readers require a new epoch and checkpoint."
                )
        if preserve_source:
            print(
                f"Reset CDC for {url.database}.{target.schema_name} on {url.host}:{url.port or 5432}. "
                "This replaces the CDC topics, connector offsets, and replication slot. "
                "The existing PostgreSQL data will be snapshotted. "
                "Keep all source writers and Raw readers paused until Raw has been reset."
            )
        if (args.reset or preserve_source) and not args.confirm_reset:
            try:
                answer = input("Continue? [y/N] ")
            except EOFError, KeyboardInterrupt:
                answer = ""
            if answer.strip().lower() != "y":
                print("Reset cancelled.")
                return 0

        engine = create_engine(url)
        try:
            if reset_cdc:
                kafka = KafkaAdmin(*cdc_options, timeout=120)
                strimzi = StrimziAdmin(args.kube_context, NAMESPACE, timeout=30)
                try:
                    cdc = CdcReset(args.kafka_broker, strimzi, kafka)
                    cdc.preflight(engine, url, target.schema_name, preserve_source=preserve_source)
                    cdc.stop()
                    if not preserve_source:
                        result = PostgresBootstrap(engine).run(
                            target.schema_name, policy, reset=True, after_seed=rebind_publication
                        )
                    cdc.finish(engine, preserve_source=preserve_source)
                finally:
                    strimzi.close()
                if preserve_source:
                    print("CDC reset verified. All nine topics contain the retained source snapshot.")
                    return 0
                print("CDC reset verified. The five fact topics are empty and ready for the generator.")
            else:
                result = PostgresBootstrap(engine).run(target.schema_name, policy, reset=args.reset)
        finally:
            engine.dispose()
    except YAMLError:
        print("Ampere bootstrap: invalid YAML configuration", file=sys.stderr)
        return 1
    except (ValueError, OSError) as exc:
        print(f"Ampere bootstrap: {exc}", file=sys.stderr)
        return 1
    except KafkaException as exc:
        error = exc.args[0]
        print(f"Ampere bootstrap: Kafka reset failed ({error.name()})", file=sys.stderr)
        return 1
    except SQLAlchemyError as exc:
        detail = getattr(getattr(exc, "orig", None), "sqlstate", None)
        suffix = f" (SQLSTATE {detail})" if detail else ""
        print(f"Ampere bootstrap: PostgreSQL provisioning failed{suffix}", file=sys.stderr)
        return 1

    state = "initialized" if result.created else "source tables already exist (use --reset to reseed)"
    print(f"{url.database}.{result.schema} {state}")
    return 0
