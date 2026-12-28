"""Start Ampere notebook compute and connect through the direct gRPC gateway."""

import subprocess
from typing import TYPE_CHECKING

from tools.py_utils.spark_connect import (
    SparkConnectEndpoint,
    check_spark_connect_grpc,
    create_spark_session,
    parse_spark_remote,
    spark_remote,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

_AMPERE_ENDPOINT = SparkConnectEndpoint("sparkconnect.local", 443, True)


def _kubectl(*args: str) -> str:
    """Run kubectl against the Ampere namespace regardless of the active context."""
    result = subprocess.run(
        ["kubectl", "--context", "kubernetes-admin@ampere-main", "-n", "ampere", *args],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
        timeout=195,
    )
    return result.stdout.strip()


def get_spark(app_name: str = "ampere-notebook", *, start_server: bool = True) -> SparkSession:
    """Connect to Spark, starting the shared Ampere deployment when needed.

    Args:
        app_name: Application name passed to the PySpark session builder.
        start_server: Manage startup for the Ampere TLS endpoint. Set to False
            to connect without kubectl. Custom endpoints are always client-only.

    Returns:
        A Spark Connect session for interactive queries.
    """
    remote = spark_remote()
    if start_server and parse_spark_remote(remote) == _AMPERE_ENDPOINT:
        deployment = "deployment/spark-connect"
        replicas = _kubectl("get", deployment, "-o", "jsonpath={.spec.replicas}")
        if replicas == "0":
            _kubectl("scale", deployment, "--replicas=1")
        _kubectl("rollout", "status", deployment, "--timeout=3m")

    check_spark_connect_grpc(remote, timeout_seconds=10)
    return create_spark_session(app_name, remote=remote)


def stop_spark(spark: SparkSession, *, shutdown_server: bool = False) -> None:
    """Close the notebook session and optionally stop shared Ampere compute.

    Args:
        spark: Session to close.
        shutdown_server: Scale the Ampere deployment to zero. This ends every
            notebook session on that server. Use only when all users are done.
    """
    spark.stop()
    if shutdown_server:
        if parse_spark_remote() != _AMPERE_ENDPOINT:
            raise ValueError("Shared shutdown requires the Ampere Spark Connect endpoint.")
        _kubectl("scale", "deployment/spark-connect", "--replicas=0")
