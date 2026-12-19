"""Build Spark, Kafka, PostgreSQL and catalog connection options at runtime."""


def kafka_connection_options(brokers: str, group_prefix: str, tls_options: dict[str, str]) -> dict[str, str]:
    if any(not key.startswith("kafka.ssl.") for key in tls_options):
        raise ValueError("Expected only kafka.ssl.* options")
    return {
        "kafka.bootstrap.servers": brokers,
        "kafka.security.protocol": "SSL",
        "groupIdPrefix": group_prefix,
        **tls_options,
    }
