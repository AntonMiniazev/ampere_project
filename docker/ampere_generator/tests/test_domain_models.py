from dataclasses import FrozenInstanceError
from ampere_generator.domain.models import Store, RunSpec
from datetime import date
import pytest


def test_store_creation():
    """Test the creation of a Store instance."""
    store = Store(id=1, name="Test Store", city="Test City", zone_ids=(101, 102, 103))
    non_seq_store = Store(id=42, name="Non-Seq Store", city="Non-Seq City", zone_ids=(201, 202))

    assert store.id == 1
    assert store.name == "Test Store"
    assert store.city == "Test City"
    assert store.zone_ids == (101, 102, 103)

    assert non_seq_store.id == 42


def test_store_frozen():
    """Test that Store instances are immutable."""
    store = Store(id=1, name="Test Store", city="Test City", zone_ids=(101, 102, 103))
    with pytest.raises(FrozenInstanceError):
        store.name = "New Name"


def test_run_spec_single_day_with_identity():
    """A single-day request retains its date, seed, and request ID."""
    run_spec = RunSpec(
        start_date=date(2024, 1, 1),
        end_date=date(2024, 1, 1),
        seed=42,
        request_id="req-123",
    )

    assert run_spec.start_date == date(2024, 1, 1)
    assert run_spec.end_date == date(2024, 1, 1)
    assert run_spec.seed == 42
    assert run_spec.request_id == "req-123"


def test_run_spec_optional_fields_default_to_none():
    """A request can omit the seed and request ID."""
    run_spec = RunSpec(
        start_date=date(2024, 1, 1),
        end_date=date(2024, 12, 31),
    )

    assert run_spec.start_date == date(2024, 1, 1)
    assert run_spec.end_date == date(2024, 12, 31)
    assert run_spec.seed is None
    assert run_spec.request_id is None


def test_run_spec_frozen():
    """Test that RunSpec instances are immutable."""
    run_spec = RunSpec(start_date=date(2024, 1, 1), end_date=date(2024, 1, 1), seed=42, request_id="req-123")
    with pytest.raises(FrozenInstanceError):
        run_spec.seed = 43


def test_run_spec_range_with_identity():
    """A range retains its dates, seed, and request ID."""
    run_spec = RunSpec(
        start_date=date(2024, 1, 1),
        end_date=date(2024, 1, 31),
        seed=42,
        request_id="req-123",
    )

    assert run_spec.start_date == date(2024, 1, 1)
    assert run_spec.end_date == date(2024, 1, 31)
    assert run_spec.seed == 42
    assert run_spec.request_id == "req-123"


def test_run_spec_rejects_reversed_dates():
    """The end date must be on or after the start date."""
    with pytest.raises(ValueError, match="start_date must be on or before end_date"):
        RunSpec(start_date=date(2024, 1, 2), end_date=date(2024, 1, 1))


@pytest.mark.parametrize(
    ("start_date", "end_date"),
    [
        ("2024-01-01", date(2024, 1, 2)),
        (date(2024, 1, 1), "2024-01-02"),
    ],
)
def test_run_spec_rejects_invalid_date_types(start_date, end_date):
    """Invalid date types are rejected before date comparison."""
    with pytest.raises(TypeError, match="start_date and end_date must be datetime.date instances"):
        RunSpec(start_date=start_date, end_date=end_date)
