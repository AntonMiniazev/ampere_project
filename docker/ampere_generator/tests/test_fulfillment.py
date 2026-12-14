from datetime import date, datetime, timedelta
from decimal import Decimal

import polars as pl
from numpy.random import default_rng
from polars.testing import assert_frame_equal

from ampere_generator.domain.models import Store, StoreState
from ampere_generator.domain.schemas import (
    ASSIGNED_COURIER_REQUESTS_SCHEMA,
    COURIER_CALENDAR_SCHEMA,
    COURIER_SCHEDULE_SCHEMA,
    COURIER_SERVICE_REQUESTS_SCHEMA,
    COURIERS_SCHEMA,
    NEW_COURIER_REQUESTS_SCHEMA,
    OPEN_ORDERS_SCHEMA,
    PRICED_ORDERS_SCHEMA,
    empty_active_clients,
    empty_assortment,
    empty_open_orders,
    empty_pending_payments,
)
from ampere_generator.simulation.fulfillment import fulfill_store_day, schedule_fixed_courier, schedule_store_requests


def _at(hour: int, minute: int) -> datetime:
    return datetime(2026, 1, 2, hour, minute)


def test_fixed_courier_respects_availability_stable_ties_and_idle_gaps():
    """Serve requests in ready-time order and wait for later work."""
    requests = pl.DataFrame(
        [(-3, _at(9, 10), 900), (-1, _at(7, 55), 1200), (-2, _at(7, 55), 600)],
        schema=COURIER_SERVICE_REQUESTS_SCHEMA,
        orient="row",
    )

    actual = schedule_fixed_courier(
        requests,
        courier_id=17,
        next_available_at=_at(8, 10),
        shift_starts_at=_at(8, 0),
        shift_ends_at=_at(12, 0),
    )

    expected = pl.DataFrame(
        [
            (-1, 17, _at(8, 10), _at(8, 30)),
            (-2, 17, _at(8, 30), _at(8, 40)),
            (-3, 17, _at(9, 10), _at(9, 25)),
        ],
        schema=COURIER_SCHEDULE_SCHEMA,
        orient="row",
    )
    assert_frame_equal(actual, expected)


def test_fixed_courier_keeps_requests_open_past_shift_cutoff():
    """Allow service at cutoff and keep typed pending and empty results."""
    requests = pl.DataFrame(
        [(-1, _at(8, 30), 1800), (-2, _at(8, 40), 60)],
        schema=COURIER_SERVICE_REQUESTS_SCHEMA,
        orient="row",
    )
    shift = {
        "courier_id": 17,
        "next_available_at": _at(8, 0),
        "shift_starts_at": _at(8, 0),
        "shift_ends_at": _at(9, 0),
    }

    actual = schedule_fixed_courier(requests, **shift)
    all_pending = schedule_fixed_courier(requests, **(shift | {"next_available_at": _at(9, 0)}))
    empty = schedule_fixed_courier(requests.clear(), **shift)

    expected = pl.DataFrame(
        [(-1, 17, _at(8, 30), _at(9, 0)), (-2, 17, None, None)],
        schema=COURIER_SCHEDULE_SCHEMA,
        orient="row",
    )
    assert_frame_equal(actual, expected)
    assert all_pending.schema == COURIER_SCHEDULE_SCHEMA
    assert all_pending["service_started_at"].null_count() == requests.height
    assert all_pending["service_finished_at"].null_count() == requests.height
    assert empty.is_empty() and empty.schema == COURIER_SCHEDULE_SCHEMA


def test_store_reserves_prior_work_and_assigns_eligible_couriers():
    """Use compatible active couriers and break ties by courier ID."""
    couriers = pl.DataFrame(
        [
            (17, 42, 1, True),
            (23, 42, 1, True),
            (40, 42, 2, True),
            (9, 99, 1, True),
            (5, 42, 1, False),
            (3, 42, 1, True),
        ],
        schema=COURIERS_SCHEMA,
        orient="row",
    )
    calendar_ids = [40, 23, 17, 9, 5]
    calendar = pl.DataFrame(
        [(courier_id, _at(8, 0), _at(8, 0), _at(10, 0)) for courier_id in calendar_ids],
        schema=COURIER_CALENDAR_SCHEMA,
        orient="row",
    )
    prior = pl.DataFrame([(-11, _at(8, 0), 1800, 17)], schema=ASSIGNED_COURIER_REQUESTS_SCHEMA, orient="row")
    new = pl.DataFrame(
        [(-1, _at(8, 10), 1200, 1), (-2, _at(8, 10), 600, 1), (-3, _at(8, 10), 600, 2)],
        schema=NEW_COURIER_REQUESTS_SCHEMA,
        orient="row",
    )

    prior_schedule, new_schedule, updated = schedule_store_requests(42, prior, new, couriers, calendar)

    assert_frame_equal(
        prior_schedule,
        pl.DataFrame([(-11, 17, _at(8, 0), _at(8, 30))], schema=COURIER_SCHEDULE_SCHEMA, orient="row"),
    )
    assert_frame_equal(
        new_schedule,
        pl.DataFrame(
            [(-1, 23, _at(8, 10), _at(8, 30)), (-2, 17, _at(8, 30), _at(8, 40)), (-3, 40, _at(8, 10), _at(8, 20))],
            schema=COURIER_SCHEDULE_SCHEMA,
            orient="row",
        ),
    )
    assert updated["courier_id"].to_list() == calendar_ids
    assert updated["next_available_at"].to_list() == [_at(8, 20), _at(8, 30), _at(8, 40), _at(8, 0), _at(8, 0)]
    assert updated.schema == COURIER_CALENDAR_SCHEMA
    assert calendar["next_available_at"].to_list() == [_at(8, 0)] * len(calendar_ids)


def test_store_keeps_pending_assignments_and_allows_later_work_to_fit():
    """Reserve couriers for prior work without charging unassigned work."""
    couriers = pl.DataFrame([(17, 42, 1, True), (23, 42, 1, True)], schema=COURIERS_SCHEMA, orient="row")
    calendar = pl.DataFrame(
        [(17, _at(8, 0), _at(8, 0), _at(10, 0)), (23, _at(9, 55), _at(8, 0), _at(10, 0))],
        schema=COURIER_CALENDAR_SCHEMA,
        orient="row",
    )
    prior = pl.DataFrame(
        [(-20, _at(9, 45), 1800, 17), (-21, _at(9, 0), 60, 77)],
        schema=ASSIGNED_COURIER_REQUESTS_SCHEMA,
        orient="row",
    )
    new = pl.DataFrame(
        [(-4, _at(9, 45), 600, 1), (-5, _at(9, 55), 300, 1), (-6, _at(9, 55), 60, 2)],
        schema=NEW_COURIER_REQUESTS_SCHEMA,
        orient="row",
    )

    prior_schedule, new_schedule, updated = schedule_store_requests(42, prior, new, couriers, calendar)

    assert_frame_equal(
        prior_schedule,
        pl.DataFrame([(-20, 17, None, None), (-21, 77, None, None)], schema=COURIER_SCHEDULE_SCHEMA, orient="row"),
    )
    assert_frame_equal(
        new_schedule,
        pl.DataFrame(
            [(-4, None, None, None), (-5, 23, _at(9, 55), _at(10, 0)), (-6, None, None, None)],
            schema=COURIER_SCHEDULE_SCHEMA,
            orient="row",
        ),
    )
    assert updated["next_available_at"].to_list() == [_at(8, 0), _at(10, 0)]


FULFILLMENT_DAY = date(2026, 1, 4)
STATUS_IDS = {"created": 1, "packing": 2, "on delivery": 5, "delivered": 3}


def _fulfillment_state(open_orders: pl.DataFrame, shift_start: datetime, shift_end: datetime) -> StoreState:
    return StoreState(
        store=Store(id=42, name="Test Store", city="Test City", zone_ids=(101,)),
        active_clients=empty_active_clients(),
        assortment=empty_assortment(),
        couriers=pl.DataFrame([(7, 42, 2, True)], schema=COURIERS_SCHEMA, orient="row"),
        open_orders=open_orders,
        pending_payments=empty_pending_payments(),
        courier_calendar=pl.DataFrame(
            [(7, shift_start, shift_start, shift_end)], schema=COURIER_CALENDAR_SCHEMA, orient="row"
        ),
    )


def _priced_order(arrival: datetime) -> pl.DataFrame:
    return pl.DataFrame(
        [(-1, 101, 42, 101, arrival.date(), arrival, 1, 2, None, Decimal("14.50"))],
        schema=PRICED_ORDERS_SCHEMA,
        orient="row",
    )


def test_fulfill_store_day_reserves_capacity_and_preserves_prior_milestones():
    """Assigned and unassigned carryover use capacity before today's order."""
    arrival = datetime(2026, 1, 3, 20)
    packed = datetime(2026, 1, 3, 20, 10)
    assigned = datetime(2026, 1, 3, 20, 15)
    picked_up = datetime(2026, 1, 3, 20, 20)
    open_orders = pl.DataFrame(
        [
            (91, arrival.date(), arrival, 2, Decimal("7.50"), 7, 2, packed, packed, assigned, picked_up),
            (92, arrival.date(), arrival, 2, Decimal("8.50"), None, 2, packed, packed, None, None),
        ],
        schema=OPEN_ORDERS_SCHEMA,
        orient="row",
    )
    today_arrival = datetime(2026, 1, 4, 8)
    state = _fulfillment_state(open_orders, today_arrival, datetime(2026, 1, 4, 12))

    result = fulfill_store_day(
        state,
        _priced_order(today_arrival),
        FULFILLMENT_DAY,
        packing_seconds=600,
        service_seconds=2100,
        prior_rng=default_rng(42),
        current_rng=default_rng(43),
        status_ids=STATUS_IDS,
    )

    deliveries = result.status_events.filter(pl.col("order_status_id") == STATUS_IDS["delivered"])
    assert deliveries["order_ref"].to_list() == [91, 92, -1]
    first_finish, second_finish, last_finish = deliveries["status_datetime"]
    assert result.status_events.filter(pl.col("order_ref").is_in([91, 92])).height == 3
    assert result.tracking_inserts.select("order_ref", "assigned_at").sort("assigned_at").rows() == [
        (92, first_finish),
        (-1, second_finish),
    ]
    assert result.tracking_updates.filter(pl.col("order_ref") == 91).select(
        "status", "assigned_at", "picked_up_at", "delivered_at"
    ).rows() == [("delivered", assigned, picked_up, first_finish)]
    times = []
    for order_ref in (92, -1):
        assert result.tracking_updates.filter(pl.col("order_ref") == order_ref)["status"].to_list() == [
            "picked_up",
            "delivered",
        ]
        assignment, pickup, delivery = (
            result.tracking_updates.filter((pl.col("order_ref") == order_ref) & (pl.col("status") == "delivered"))
            .select("assigned_at", "picked_up_at", "delivered_at")
            .row(0)
        )
        assert timedelta(minutes=2) <= pickup - assignment <= timedelta(minutes=8)
        assert timedelta(minutes=15) <= delivery - assignment <= timedelta(minutes=45)
        assert delivery == (second_finish if order_ref == 92 else last_finish)
        times.append((pickup - assignment, delivery - pickup))
    assert times[0][0] != times[1][0] and times[0][1] != times[1][1]
    assert result.courier_calendar["next_available_at"].to_list() == [last_finish]
    assert_frame_equal(result.open_orders, empty_open_orders())
    assert state.courier_calendar["next_available_at"].to_list() == [today_arrival]


def test_fulfill_store_day_carries_order_that_would_finish_at_midnight():
    """Keep a packed order open when delivery would finish tomorrow."""
    shift_start = datetime(2026, 1, 4, 23)
    arrival = datetime(2026, 1, 4, 23, 40)
    state = _fulfillment_state(empty_open_orders(), shift_start, datetime(2026, 1, 5, 2))

    result = fulfill_store_day(
        state,
        _priced_order(arrival),
        FULFILLMENT_DAY,
        packing_seconds=600,
        service_seconds=2100,
        prior_rng=default_rng(42),
        current_rng=default_rng(43),
        status_ids=STATUS_IDS,
    )

    assert result.status_events.select("order_status_id", "status_datetime").rows() == [(1, arrival), (2, arrival)]
    assert result.tracking_inserts.is_empty()
    assert result.tracking_updates.is_empty()
    assert_frame_equal(
        result.open_orders,
        pl.DataFrame(
            [(-1, FULFILLMENT_DAY, arrival, 2, Decimal("14.50"), None, 2, arrival, arrival, None, None)],
            schema=OPEN_ORDERS_SCHEMA,
            orient="row",
        ),
    )
    assert result.courier_calendar["next_available_at"].to_list() == [shift_start]


def test_courier_can_be_assigned_during_packing_but_picks_up_when_ready():
    """Allow an available courier to be assigned before the packing finish."""
    arrival = datetime(2026, 1, 4, 8)
    ready_at = arrival + timedelta(minutes=10)
    state = _fulfillment_state(empty_open_orders(), arrival, datetime(2026, 1, 4, 19))

    result = fulfill_store_day(
        state,
        _priced_order(arrival),
        FULFILLMENT_DAY,
        packing_seconds=600,
        service_seconds=2100,
        prior_rng=default_rng(42),
        current_rng=default_rng(43),
        status_ids=STATUS_IDS,
    )

    assert arrival < result.tracking_inserts["assigned_at"].item() < ready_at
    assert result.tracking_updates["picked_up_at"].to_list() == [ready_at, ready_at]
    assert (
        result.status_events.filter(pl.col("order_status_id") == STATUS_IDS["on delivery"])["status_datetime"].item()
        == ready_at
    )
