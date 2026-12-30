"""Keep extension-owned settings out of the initial DuckDB connection."""

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import call, patch

from catalog import connect


class RuntimeTests(TestCase):
    def test_tls_is_configured_after_httpfs_load(self):
        with TemporaryDirectory() as directory:
            workspace = Path(directory) / "ampere_work.duckdb"
            ca_file = workspace.parent / "ca.pem"
            ca_file.touch()
            with (
                patch.dict("os.environ", {"DUCKDB_CA_CERT_FILE": str(ca_file)}),
                patch("catalog.duckdb.connect") as open_connection,
            ):
                con = connect(workspace)
        config = open_connection.call_args.kwargs["config"]
        self.assertNotIn("ca_cert_file", config)
        self.assertNotIn("enable_server_cert_verification", config)
        self.assertEqual(
            con.execute.call_args_list,
            [
                call("LOAD httpfs"),
                call("LOAD avro"),
                call("LOAD iceberg"),
                call("SET ca_cert_file = ?", [str(ca_file)]),
                call("SET enable_server_cert_verification = ?", [True]),
            ],
        )

    def test_daily_silver_restores_pinned_bronze_after_dbt(self):
        from contextlib import ExitStack
        from unittest.mock import MagicMock

        from run import build

        first, second = MagicMock(), MagicMock()

        def month_scope(con, changed):
            self.assertIs(con, second)
            self.assertEqual(changed, {"clients"})
            attach.assert_called_with(second, Path("scratch/ampere_work.duckdb"), "bronze", read_only=True)
            return ["2026-05-01"]

        patch_outputs = {
            "required": "project",
            "prepare_changed_rows": {"clients"},
            "published_versions": {"fact_orders": {"snapshot_id": 12}},
        }
        with ExitStack() as stack:
            connect = stack.enter_context(patch("run.connect"))
            connections = [MagicMock(), MagicMock()]
            connect.side_effect = connections
            for connection, handle in zip(connections, (first, second), strict=True):
                connection.__enter__.return_value = handle
            attach = stack.enter_context(patch("run.attach_pinned_input"))
            for name in (
                "prepare_secrets", "prepare_pinned", "write_affected_ids", "write_profile",
                "subprocess.run", "load_models", "attach_staged", "attach_iceberg",
                "prepare_previous_silver", "save_work", "publish",
            ):
                stack.enter_context(patch(f"run.{name}"))
            for name, value in patch_outputs.items():
                stack.enter_context(patch(f"run.{name}", return_value=value))
            stack.enter_context(patch("run.gold_months", side_effect=month_scope))
            job = {"id": "silver-test", "inputs": {"tables": {}}, "previous_inputs": {"tables": {}}, "previous": {}, "pending": [], "work": {}}
            result = build("silver", "daily", Path("scratch"), job)
        self.assertEqual(result["affected_months"], ["2026-05-01"])
