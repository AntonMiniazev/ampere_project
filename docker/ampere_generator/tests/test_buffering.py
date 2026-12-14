from datetime import date

import polars as pl
import psutil
import pytest

from ampere_generator import runner
from pydantic import ValidationError

from ampere_generator.config import ExecutionConfig, load_config
from ampere_generator.domain.changes import Mutation, Operation
from ampere_generator.runner import _BufferedDay


def test_one_date_cannot_grow_past_the_mutation_budget():
    """Reject a store group that would exceed its date's memory budget."""
    day = _BufferedDay(date(2026, 1, 4))
    mutation = Mutation("orders", Operation.INSERT, pl.DataFrame({"order_ref": [-1, -2]}))
    budget = mutation.rows.estimated_size()
    day.add_store((mutation,), budget, budget)

    with pytest.raises(ValueError, match=rf"2026-01-04.*max_buffer_bytes={budget}"):
        day.add_store((mutation,), budget, budget)
    assert day.estimated_bytes == budget
    assert len(day.store_groups) == 1


def test_execution_policy_validates_the_mutation_budget():
    """Load the packaged budget and reject nonpositive limits."""
    assert load_config().execution.max_buffer_bytes == 768 * 1024**2
    with pytest.raises(ValidationError, match="max_buffer_bytes"):
        ExecutionConfig(max_buffer_bytes=0)


def test_progress_log_survives_unavailable_process_memory(monkeypatch, caplog):
    """Keep reporting progress when the OS denies memory information."""

    def unavailable():
        raise psutil.AccessDenied

    monkeypatch.setattr(runner.psutil, "Process", unavailable)
    with caplog.at_level("INFO", logger="ampere_generator.runner"):
        runner._log_progress(date(2026, 1, 5), "prepared", 0.125, 1024**2)

    assert caplog.messages == [
        "business_date=2026-01-05 status=prepared elapsed_seconds=0.125 buffered_mib=1.0 rss_mib=unavailable"
    ]
