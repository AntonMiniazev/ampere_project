"""Check v2 image planning and PR publication races without a registry."""

import importlib.util
from pathlib import Path
from unittest.mock import patch

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / ".github/scripts/ampere_v2_images.py"
spec = importlib.util.spec_from_file_location("ampere_v2_images", SCRIPT)
images = importlib.util.module_from_spec(spec)
spec.loader.exec_module(images)


def test_main_reuses_only_matching_images():
    changes = b"docker/ampere_raw/main.py\0docker/ampere_bootstrap/model/main.py\0"
    with (
        patch.object(images, "git", return_value=changes),
        patch.object(images, "fingerprint", return_value="key"),
        patch.object(images, "release_image_digest", side_effect=["sha256:existing", None]),
        patch.object(images, "write_summary") as summary,
    ):
        assert len(images.get_matrix("tip", "base")) == 2
        matrix = images.get_matrix("tip", "base", reuse_owner="Owner")
        assert [item["image"] for item in matrix] == ["ampere-raw"]
        summary.assert_called_once()


@pytest.mark.parametrize("published", [True, False])
def test_pr_rechecks_exact_merge_inputs_after_build(published):
    with (
        patch.object(images, "IMAGES", {"ampere-raw": None}),
        patch.object(images, "fingerprint", side_effect=lambda name, rev: rev),
        patch.object(images, "release_image_digest", return_value=None),
        patch.object(images, "candidate_build_active", side_effect=[True, False]) as active,
        patch.object(images, "inspect", side_effect=[None, "sha256:published" if published else None]) as lookup,
        patch.object(images.time, "sleep"),
    ):
        if published:
            images.check_candidates("merge", "base", "Owner", "head")
        else:
            with pytest.raises(SystemExit, match="ampere-raw"):
                images.check_candidates("merge", "base", "Owner", "head")
        active.assert_called_with("head")
        lookup.assert_called_with("ghcr.io/owner/ampere-raw:ci-input-merge")


def test_pr_excludes_its_own_run(monkeypatch):
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    runs = b'{"workflow_runs":[{"event":"pull_request","status":"in_progress"},{"event":"push","status":"completed"}]}'
    with patch.object(images.subprocess, "check_output", return_value=runs):
        assert not images.candidate_build_active("head")
