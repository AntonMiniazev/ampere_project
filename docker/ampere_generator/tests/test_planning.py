from datetime import date

import pytest
from pydantic import ValidationError

from ampere_generator.config import ExecutionConfig, load_config
from ampere_generator.domain.models import ChunkSpec, RunSpec
from ampere_generator.planning import plan_chunks


@pytest.mark.parametrize(
    ("start", "end", "resume", "expected"),
    [
        ("2026-01-20", "2026-02-17", None, [("2026-01-20", "2026-02-17")]),
        ("2026-01-20", "2026-02-18", None, [("2026-01-20", "2026-01-31"), ("2026-02-01", "2026-02-18")]),
        ("2028-01-20", "2028-03-10", "2028-02-25", [("2028-02-25", "2028-02-29"), ("2028-03-01", "2028-03-10")]),
        ("2026-12-20", "2027-01-18", None, [("2026-12-20", "2026-12-31"), ("2027-01-01", "2027-01-18")]),
        ("2026-01-04", "2026-01-04", "2026-01-05", []),
        ("9999-12-01", "9999-12-31", None, [("9999-12-01", "9999-12-31")]),
    ],
)
def test_plan_chunks_uses_original_inclusive_range(start, end, resume, expected):
    """Keep monthly splitting when a long request has a short suffix."""
    spec = RunSpec(date.fromisoformat(start), date.fromisoformat(end))
    chunks = list(plan_chunks(spec, resume_from=date.fromisoformat(resume) if resume else None))
    assert chunks == [ChunkSpec(date.fromisoformat(first), date.fromisoformat(last)) for first, last in expected]


def test_plan_chunks_rejects_a_resume_before_the_request():
    """A resume cursor stays within or beyond the original request."""
    spec = RunSpec(date(2026, 1, 2), date(2026, 1, 5))
    with pytest.raises(ValueError, match="Resume date precedes the requested start"):
        list(plan_chunks(spec, resume_from=date(2026, 1, 1)))


def test_packaged_execution_policy_requires_the_thirty_day_threshold():
    """Keep monthly splitting fixed at a 30-day request threshold."""
    assert load_config().execution.monthly_threshold_days == 30
    with pytest.raises(ValidationError, match="monthly_threshold_days"):
        ExecutionConfig(monthly_threshold_days=29)
