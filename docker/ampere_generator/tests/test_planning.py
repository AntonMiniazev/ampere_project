from datetime import date

import pytest
from pydantic import ValidationError

from ampere_generator.config import ExecutionConfig, load_config
from ampere_generator.domain.models import ChunkSpec, RunSpec
from ampere_generator.planning import plan_chunks


@pytest.mark.parametrize(
    ("start", "end", "resume", "expected"),
    [
        ("2026-01-01", "2026-01-31", None, [
            ("2026-01-01", "2026-01-04"), ("2026-01-05", "2026-01-11"),
            ("2026-01-12", "2026-01-18"), ("2026-01-19", "2026-01-25"), ("2026-01-26", "2026-01-31"),
        ]),
        ("2026-01-01", "2026-01-12", "2026-01-09", [("2026-01-09", "2026-01-11"), ("2026-01-12", "2026-01-12")]),
        ("2028-02-27", "2028-03-01", None, [("2028-02-27", "2028-02-27"), ("2028-02-28", "2028-03-01")]),
        ("2026-12-31", "2027-01-04", None, [("2026-12-31", "2027-01-03"), ("2027-01-04", "2027-01-04")]),
        ("2026-01-04", "2026-01-04", "2026-01-05", []),
        ("9999-12-31", "9999-12-31", None, [("9999-12-31", "9999-12-31")]),
    ],
)
def test_plan_chunks_uses_original_inclusive_range(start, end, resume, expected):
    """Keep weekly boundaries stable across partial weeks and retries."""
    spec = RunSpec(date.fromisoformat(start), date.fromisoformat(end))
    chunks = list(plan_chunks(spec, resume_from=date.fromisoformat(resume) if resume else None))
    assert chunks == [ChunkSpec(date.fromisoformat(first), date.fromisoformat(last)) for first, last in expected]


def test_plan_chunks_rejects_a_resume_before_the_request():
    """A resume cursor stays within or beyond the original request."""
    spec = RunSpec(date(2026, 1, 2), date(2026, 1, 5))
    with pytest.raises(ValueError, match="Resume date precedes the requested start"):
        list(plan_chunks(spec, resume_from=date(2026, 1, 1)))


def test_packaged_execution_policy_commits_on_sunday():
    """Validate the weekday and allow an explicit calendar override."""
    assert load_config().execution.commit_weekday == 6
    for invalid in (-1, 7, True):
        with pytest.raises(ValidationError, match="commit_weekday"):
            ExecutionConfig(commit_weekday=invalid)
    spec = RunSpec(date(2026, 1, 1), date(2026, 1, 3))
    assert [c.end_date.day for c in plan_chunks(spec, commit_weekday=4)] == [2, 3]
