"""Read bounded Kafka records and consistent dictionary snapshots using injected connections."""

import json
from pyspark.sql import DataFrame, SparkSession


def build_kafka_options(topic: str, start: dict[int, int], end: dict[int, int]) -> dict[str, str]:
    """Build Spark options for one topic's bounded Kafka batch read.

    Args:
        topic: Kafka topic to read.
        start: First included offset for each assigned partition.
        end: First excluded offset for each assigned partition.

    Returns:
        String options for assignment, offsets and data-loss detection.

    Raises:
        ValueError: The partition sets are empty or differ, a partition or
            offset is invalid, or an end offset precedes its start.
    """
    if not start or start.keys() != end.keys():
        raise ValueError("Start and end must specify the same nonempty set of partitions")

    # Check both maps because Python compares True and 1 as equal keys.
    for bounds in (start, end):
        for partition, offset in bounds.items():
            if type(partition) is not int or partition < 0:
                raise ValueError("Kafka partition numbers must be nonnegative integers")
            if type(offset) is not int or offset < 0:
                raise ValueError("Kafka offsets must be nonnegative integers")

    for partition, start_offset in start.items():
        if end[partition] < start_offset:
            raise ValueError(f"Ending offset precedes starting offset for partition {partition}")

    return {
        "assign": json.dumps({topic: sorted(start)}),
        "startingOffsets": json.dumps({topic: start}),
        "endingOffsets": json.dumps({topic: end}),
        "failOnDataLoss": "true",
    }


class KafkaReader:
    def __init__(self, spark: SparkSession, connection_options: dict[str, str]):
        self.spark = spark
        self.connection_options = dict(connection_options)

    def read(self, topic: str, start: dict[int, int], end: dict[int, int]) -> DataFrame:
        bounds = build_kafka_options(topic, start, end)
        events = self.spark.read.format("kafka").options(**self.connection_options).options(**bounds).load()
        return events.select("topic", "partition", "offset", "timestamp", "key", "value")
