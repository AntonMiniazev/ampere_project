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
