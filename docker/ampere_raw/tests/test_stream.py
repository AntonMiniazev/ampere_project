"""Exercise the Raw stream contract without accessing Kafka or production storage."""

import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

import yaml
from ampere_raw.config import load_config
from ampere_raw.main import run_stream
from ampere_raw.models import discover_schemas
from ampere_raw.readers import KafkaReader
from jinja2 import Environment

from docker.ampere_bootstrap.model.cdc_tables import TABLES

CHECKPOINT = "s3a://isolated-test/checkpoints/ampere_raw/one"


class RawStreamTests(unittest.TestCase):
    def test_sequential_topics_with_independent_checkpoints(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "stream.yaml"
            path.write_text(
                "kafka:\n  max_offsets_per_trigger: 301\n  max_records_per_partition: 51\nstreaming:\n  query_name: test_query\n",
                encoding="utf-8",
            )
            config = load_config(path)
        spark = MagicMock()
        source = spark.readStream.format.return_value
        source.options.return_value = source
        frame = source.load.return_value.select.return_value
        writer = frame.writeStream
        for method in (writer.queryName, writer.option, writer.trigger, writer.format, writer.outputMode):
            method.return_value = writer

        with (
            patch("ampere_raw.main.cutover_offsets", return_value=None),
            patch("ampere_raw.main.project_stream", return_value=frame),
            patch("ampere_raw.main.raw_events", return_value=frame),
        ):
            run_stream(KafkaReader(spark, {}), MagicMock(), config, CHECKPOINT)

        self.assertEqual(spark.readStream.format.call_count, len(TABLES))
        calls = [c.kwargs for c in source.options.call_args_list if "subscribe" in c.kwargs]
        names = [c["subscribe"].split(".")[-1] for c in calls]
        self.assertCountEqual(names, TABLES)
        for name, options, checkpoint, query in zip(
            names, calls, writer.option.call_args_list, writer.queryName.call_args_list, strict=True
        ):
            self.assertEqual(options["subscribe"], f"ampere_source_cdc.ampere_source.{name}")
            self.assertEqual(options["maxOffsetsPerTrigger"], "301")
            self.assertEqual(options["maxRecordsPerPartition"], "51")
            self.assertEqual(options["startingOffsets"], "earliest")
            self.assertEqual(options["failOnDataLoss"], "true")
            self.assertEqual(checkpoint.args, ("checkpointLocation", f"{CHECKPOINT}/native/{name}"))
            self.assertEqual(query.args, (f"test_query_{name}",))
        self.assertEqual(writer.toTable.return_value.awaitTermination.call_count, len(TABLES))
        self.assertEqual([c.kwargs for c in writer.trigger.call_args_list], [{"availableNow": True}] * len(TABLES))

        self.assertEqual(
            [call.args for call in writer.toTable.call_args_list],
            [(f"`iceberg_ampere_raw`.`ampere_raw`.`{name}`",) for name in names],
        )

    def test_reject_invalid_limits_and_missing_checkpoint_prefix(self):
        config = load_config()
        for value in (0, -1, True):
            with self.assertRaises(ValueError):
                replace(config, kafka=replace(config.kafka, max_offsets_per_trigger=value))
        for path in ("", "file:///tmp/test", "s3a://bucket/"):
            with self.assertRaises(ValueError):
                run_stream(MagicMock(), MagicMock(), config, path)

    def test_one_metadata_collection_for_all_topics(self):
        frame = MagicMock()
        collect = frame.select.return_value.distinct.return_value.limit.return_value.collect
        collect.return_value = [("orders", 1, 2, False), ("orders", 1, None, False), ("payments", 3, 4, False)]
        topics = {"orders", "payments"}
        self.assertEqual(
            discover_schemas(frame, max_schema_ids=4, topics=topics),
            {"orders": [(1, 2), (1, None)], "payments": [(3, 4)]},
        )
        collect.assert_called_once_with()
        with self.assertRaisesRegex(ValueError, "Too many"):
            discover_schemas(frame, max_schema_ids=3, topics=topics)
        collect.return_value = [("orders", 1, None, True)]
        with self.assertRaisesRegex(ValueError, "framing"):
            discover_schemas(frame, max_schema_ids=4, topics=topics)
        collect.return_value = []
        self.assertEqual(discover_schemas(frame, max_schema_ids=4, topics=topics), {})

    def test_required_placement_on_both_roles(self):
        template = Path(__file__).resolve().parents[3] / "dags/sparkapplications/ampere_raw_cdc_template.yaml"
        render = Environment(autoescape=False).from_string(template.read_text(encoding="utf-8"))
        candidate = f"ghcr.io/antonminiazev/ampere-raw@sha256:{'a' * 64}"
        for override in (None, candidate):
            rendered = render.render(
                raw={},
                params={"image_override": override},
                var={"value": {"ampere_pipeline_image_tag": "v1.2.14"}},
            )
            spec = yaml.safe_load(rendered)["spec"]
            self.assertEqual(spec["image"], override or "ghcr.io/antonminiazev/ampere-raw:v1.2.14")
            driver, executor = spec["driver"], spec["executor"]
            self.assertEqual(spec["sparkVersion"], "4.1.4")
            for role in (driver, executor):
                ivy = next(mount for mount in role["volumeMounts"] if mount["name"] == "ivy-cache")
                self.assertEqual(ivy["subPath"], "ampere-raw/spark-4.1.4-v1")
                self.assertTrue(ivy["readOnly"])
            self.assertEqual(driver["nodeSelector"]["kubernetes.io/hostname"], "ampere-k8s-node3")
            self.assertEqual((driver["memory"], driver["memoryOverhead"]), ("2048m", "1024m"))
            self.assertEqual(executor["nodeSelector"]["kubernetes.io/hostname"], "ampere-k8s-node4")
            self.assertEqual((executor["memory"], executor["memoryOverhead"]), ("3840m", "1024m"))
            self.assertEqual((executor["cores"], executor["coreRequest"]), (2, "1500m"))
            self.assertEqual(executor["instances"], 2)
            self.assertEqual(spec["sparkConf"]["spark.dynamicAllocation.enabled"], "false")
            self.assertEqual(spec["sparkConf"]["spark.log.level"], "WARN")
            self.assertEqual(spec["sparkConf"]["spark.sql.codegen.wholeStage"], "false")
            self.assertEqual(load_config().kafka.max_offsets_per_trigger, 80000)
