"""Configure the native Kafka and Kubernetes clients used by CDC reset."""

import json
from pathlib import Path

from confluent_kafka import KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from kubernetes.config.config_exception import ConfigException

from ampere_bootstrap.cdc_tables import RETENTION_GIB


class StrimziAdmin:
    """Access selected Strimzi resources through the Kubernetes API."""

    def __init__(self, context: str | None, namespace: str, timeout: int) -> None:
        """Load Kubernetes credentials for the requested target.

        Args:
            context: Local kubeconfig context, or None for in-cluster auth.
            namespace: Namespace containing the Kafka and connector resources.
            timeout: Kubernetes request timeout in seconds.

        Raises:
            ValueError: The requested Kubernetes credentials could not load.
        """
        try:
            if context is None:
                cfg = client.Configuration()
                config.load_incluster_config(client_configuration=cfg)
                self._client = client.ApiClient(cfg)
            else:
                self._client = config.new_client_from_config(context=context, persist_config=False)
        except ConfigException as exc:
            raise ValueError("Cannot load Kubernetes credentials for the CDC reset") from exc
        if not self._client.configuration.verify_ssl:
            self._client.close()
            raise ValueError("Kubernetes TLS verification is required for the CDC reset")
        self._api = client.CustomObjectsApi(self._client)
        self._namespace = namespace
        self._timeout = timeout

    def close(self) -> None:
        """Release the Kubernetes client."""
        self._client.close()

    def get(self, plural: str, name: str) -> dict:
        """Return a Strimzi custom resource from the configured namespace.

        Args:
            plural: Strimzi resource kind in plural form.
            name: Name of the resource.

        Returns:
            The resource as returned by the Kubernetes API.

        Raises:
            ValueError: Kubernetes rejected the request.
        """
        try:
            return self._api.get_namespaced_custom_object(
                "kafka.strimzi.io", "v1", self._namespace, plural, name, _request_timeout=self._timeout
            )
        except ApiException as exc:
            raise ValueError(f"Cannot read {plural}/{name} from Kubernetes (HTTP {exc.status})") from exc

    def patch_connector(self, name: str, body: dict) -> None:
        """Apply a merge patch to a Strimzi KafkaConnector.

        Args:
            name: Connector resource name.
            body: Fields to update.

        Raises:
            ValueError: Kubernetes rejected the patch.
        """
        try:
            self._api.patch_namespaced_custom_object(
                "kafka.strimzi.io",
                "v1",
                self._namespace,
                "kafkaconnectors",
                name,
                body,
                _content_type="application/merge-patch+json",
                _request_timeout=self._timeout,
            )
        except ApiException as exc:
            raise ValueError(f"Cannot patch connector {name} (HTTP {exc.status})") from exc


class KafkaAdmin:
    """Manage exact Kafka topic names through the broker Admin API."""

    def __init__(self, broker: str, client_config: Path, timeout: int) -> None:
        """Configure an authenticated TLS connection to the selected broker.

        Args:
            broker: Kafka bootstrap address from the deployment configuration.
            client_config: JSON file containing librdkafka client options.
            timeout: Kafka request timeout in seconds.

        Raises:
            ValueError: The client configuration is invalid or does not use TLS.
            OSError: The client configuration could not be read.
        """
        try:
            settings = json.loads(client_config.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError("Kafka client configuration must be a JSON object") from exc
        if not isinstance(settings, dict) or any(not isinstance(v, (str, int, float, bool)) for v in settings.values()):
            raise ValueError("Kafka client configuration must map option names to scalar values")
        if settings.get("security.protocol") not in {"SSL", "SASL_SSL", "ssl", "sasl_ssl"}:
            raise ValueError("Kafka reset requires an SSL or SASL_SSL connection")
        settings.update(
            {
                "bootstrap.servers": broker,
                "enable.ssl.certificate.verification": True,
                "ssl.endpoint.identification.algorithm": "https",
            }
        )
        try:
            self._admin = AdminClient(settings)
        except (KafkaException, TypeError, ValueError) as exc:
            raise ValueError("Cannot initialize Kafka admin client from the configured options") from exc
        self._timeout = timeout

    def metadata(self):
        """Return broker cluster metadata and the visible topic inventory."""
        return self._admin.list_topics(timeout=self._timeout)

    def delete_topics(self, topics: list[str]) -> None:
        """Delete the named topics and wait for the broker acknowledgments.

        Args:
            topics: Exact names of the topics to delete.
        """
        if topics:
            for result in self._admin.delete_topics(topics, request_timeout=self._timeout).values():
                result.result()

    def create_topics(self, topics: tuple[str, ...]) -> None:
        """Recreate the named CDC topics with the Ampere retention settings.

        Args:
            topics: Exact names of the topics to create.
        """
        requests = [
            NewTopic(
                name,
                num_partitions=1,
                replication_factor=1,
                config={
                    "cleanup.policy": "delete",
                    "retention.ms": "604800000",
                    "retention.bytes": str(RETENTION_GIB.get(name.rsplit(".", 1)[-1], 1) * 1024**3),
                },
            )
            for name in topics
        ]
        for result in self._admin.create_topics(requests, request_timeout=self._timeout).values():
            result.result()

    def empty_topics(self, topics: tuple[str, ...]) -> bool:
        """Return whether all requested topics have one empty partition at zero.

        Args:
            topics: Exact names of the topics to verify.
        """
        metadata = self.metadata().topics
        if any(name not in metadata or set(metadata[name].partitions) != {0} for name in topics):
            return False
        requests = {TopicPartition(name, 0): OffsetSpec.latest() for name in topics}
        return all(
            result.result().offset == 0
            for result in self._admin.list_offsets(requests, request_timeout=self._timeout).values()
        )

    def end_offsets(self, topics: tuple[str, ...]) -> dict[str, int]:
        """Return end offsets for single-partition CDC topics."""
        return self._offsets(topics, OffsetSpec.latest())

    def start_offsets(self, topics: tuple[str, ...]) -> dict[str, int]:
        """Return the earliest retained offset for each single-partition CDC topic."""
        return self._offsets(topics, OffsetSpec.earliest())

    def _offsets(self, topics: tuple[str, ...], offset: OffsetSpec) -> dict[str, int]:
        metadata = self.metadata().topics

        for name in topics:
            if name not in metadata or set(metadata[name].partitions) != {0}:
                raise ValueError(f"Invalid CDC topic: {name}")

        requests = {TopicPartition(name, 0): offset for name in topics}

        results = self._admin.list_offsets(
            requests,
            request_timeout=self._timeout,
        )

        return {partition.topic: future.result().offset for partition, future in results.items()}
