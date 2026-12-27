"""Refresh Curie from a completed Gold publication after cutover."""

# Run the ledger check and refresh in one pod to hold the mutation pool slot.
REFRESH_COMMAND = """
import json
import os
import time
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from tools.contracts.ampere_contract import load_contract
from tools.contracts.publications import require_latest_gold

publication_id = os.environ["AMPERE_INPUT_PUBLICATION_ID"]
require_latest_gold(publication_id)
base_url = os.environ["CURIE_API_BASE_URL"].strip().rstrip("/")
destination = urlsplit(base_url)
if destination.scheme not in {"https", "http"} or not destination.hostname or destination.username:
    raise ValueError("Configure the Curie API URL after cutover")

status_url = base_url + "/api/cache/status_flightsql"
refresh_url = base_url + "/api/cache/refresh_flightsql"
expected_tables = {table.name for table in load_contract().layer_tables("ampere_gold")}


class RejectRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError("The configured Curie endpoint returned a redirect")


client = build_opener(RejectRedirects())


def read_status():
    with client.open(status_url, timeout=30) as response:
        return json.load(response)


active_before = read_status().get("active_release_id")
with client.open(
    Request(
        refresh_url,
        data=b"",
        headers={"X-Curie-Admin-Key": os.environ["CURIE_API_ADMIN_KEY"]},
        method="POST",
    ),
    timeout=30,
) as response:
    if response.status != 202:
        raise RuntimeError("Curie did not accept the refresh")
    job = json.load(response)
    print(f"Curie refresh accepted for publication {publication_id}: {job.get('job_id')}")

deadline = time.monotonic() + 2700
while time.monotonic() < deadline:
    time.sleep(30)
    status = read_status()
    release_id = status.get("active_release_id")
    if not release_id or release_id == active_before:
        continue
    tables = status.get("tables", [])
    if not status.get("configured") or len(tables) != len(expected_tables):
        raise RuntimeError("The new Curie release has incomplete table metadata")
    if {row["name"] for row in tables} != expected_tables:
        raise RuntimeError("The Curie table set does not match the Gold contract")
    for row in tables:
        if type(row.get("row_count")) is not int or row["row_count"] < 0 or not row.get("checksum"):
            raise RuntimeError(f"Invalid Curie metadata for {row['name']}")
        print(f"{row['name']}: {row['row_count']} rows, checksum {row['checksum']}")
    print(f"Curie release {release_id} is active")
    break
else:
    raise TimeoutError("Curie did not activate a new release before timeout")
"""
