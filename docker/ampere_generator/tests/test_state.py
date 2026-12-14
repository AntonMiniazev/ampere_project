import polars as pl
import pytest

from ampere_generator.domain.models import Store, StoreState


@pytest.fixture
def state_inputs():
    """Provide a store and distinct typed frames for each test."""
    return {
        "store": Store(id=42, name="Test Store", city="Test City", zone_ids=(101, 102, 103)),
        "active_clients": pl.DataFrame(schema={"client_id": pl.Int64}),
        "assortment": pl.DataFrame(schema={"product_id": pl.Int64}),
        "couriers": pl.DataFrame(schema={"courier_id": pl.Int64}),
        "open_orders": pl.DataFrame(schema={"order_id": pl.Int64}),
        "pending_payments": pl.DataFrame(schema={"payment_id": pl.Int64}),
        "courier_calendar": pl.DataFrame(schema={"slot_id": pl.Int64}),
    }


def test_store_state_keeps_supplied_objects(state_inputs):
    """Each field holds the exact object supplied to the constructor."""
    state = StoreState(**state_inputs)

    assert state.store is state_inputs["store"]
    assert state.active_clients is state_inputs["active_clients"]
    assert state.assortment is state_inputs["assortment"]
    assert state.couriers is state_inputs["couriers"]
    assert state.open_orders is state_inputs["open_orders"]
    assert state.pending_payments is state_inputs["pending_payments"]
    assert state.courier_calendar is state_inputs["courier_calendar"]


def test_store_state_allows_frame_replacement(state_inputs):
    """Updated client data can replace the previous frame."""
    state = StoreState(**state_inputs)
    replacement = pl.DataFrame({"client_id": [101]}, schema=state.active_clients.schema)

    state.active_clients = replacement

    assert state.active_clients is replacement
