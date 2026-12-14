"""Schedule courier work across a store's delivery requests.

Existing reservations take precedence before new requests compete for compatible
courier capacity.
"""

from collections import defaultdict
from collections.abc import Mapping
from datetime import date, datetime, time, timedelta

import numpy as np
import polars as pl
from numpy.random import Generator

from ampere_generator.config import MAX_SERVICE_SECONDS, MIN_SERVICE_SECONDS
from ampere_generator.domain.changes import StoreDayFulfillment
from ampere_generator.domain.models import StoreState
from ampere_generator.domain.schemas import (
    ASSIGNED_COURIER_REQUESTS_SCHEMA,
    COURIER_SCHEDULE_SCHEMA,
    DELIVERY_TRACKING_INPUT_SCHEMA,
    NEW_COURIER_REQUESTS_SCHEMA,
    OPEN_ORDERS_SCHEMA,
    ORDER_LIFECYCLE_SCHEMA,
    empty_courier_schedule,
)
from ampere_generator.simulation.lifecycle import carry_open_orders
from ampere_generator.simulation.status import build_order_status_events
from ampere_generator.simulation.tracking import ASSIGNED, PICKED_UP, build_delivery_tracking

MICROSECONDS_PER_SECOND = 1_000_000
MICROSECOND = timedelta(microseconds=1)
SECOND = timedelta(seconds=1)
MIN_PICKUP_SECONDS = 2 * 60
MAX_PICKUP_SECONDS = 8 * 60


def schedule_fixed_courier(
    requests: pl.DataFrame,
    *,
    courier_id: int,
    next_available_at: datetime,
    shift_starts_at: datetime,
    shift_ends_at: datetime,
) -> pl.DataFrame:
    """Schedule requests assigned to a single courier within one shift.

    Sort by readiness with stable ties and use cumulative service durations to
    compute starts and finishes from availability and shift start. Return the
    portion that fits with actual timestamps and preserve the remaining queue
    with null service times.

    Args:
        requests: Orders already assigned to the courier, with readiness and
            service times.
        courier_id: Courier whose shift is being scheduled.
        next_available_at: First unreserved time for the courier.
        shift_starts_at: Beginning of the courier's shift.
        shift_ends_at: End of the courier's shift.

    Returns:
        Schedule rows for served and pending requests.
    """
    if shift_ends_at <= shift_starts_at:
        raise ValueError("Shift end must be after shift start")
    if requests.is_empty():
        return empty_courier_schedule()

    ordered = requests.select("order_ref", "requested_at", "service_seconds")
    _validate_service_requests(ordered)
    ordered = ordered.sort("requested_at", maintain_order=True)

    available_us = (max(next_available_at, shift_starts_at) - shift_starts_at) // MICROSECOND
    cutoff_us = (shift_ends_at - shift_starts_at) // MICROSECOND
    request_us = (
        ordered.select((pl.col("requested_at") - pl.lit(shift_starts_at)).dt.total_microseconds())
        .to_series()
        .to_numpy()
    )

    # A duration longer than the entire shift blocks this request and its queue suffix.
    max_seconds = cutoff_us // MICROSECONDS_PER_SECOND + 1
    duration_us = np.minimum(ordered["service_seconds"].to_numpy(), max_seconds) * MICROSECONDS_PER_SECOND
    prefix = np.cumsum(duration_us, dtype=np.int64)
    exceeds_shift = prefix > cutoff_us
    candidate_count = int(exceeds_shift.argmax()) if exceeds_shift.any() else ordered.height

    # Only consider the prefix that could fit even with no idle time.
    duration_us = duration_us[:candidate_count]
    prefix = prefix[:candidate_count]
    prior = prefix - duration_us
    offset = np.maximum.accumulate(np.maximum(request_us[:candidate_count] - prior, available_us))
    starts_us = prior + offset
    finishes_us = starts_us + duration_us
    fits = finishes_us <= cutoff_us
    accepted_count = int(fits.sum())

    scheduled = ordered.head(accepted_count).select(
        "order_ref",
        pl.lit(courier_id, dtype=pl.Int64).alias("courier_id"),
        (pl.lit(shift_starts_at) + pl.duration(microseconds=pl.Series(starts_us[:accepted_count]))).alias(
            "service_started_at"
        ),
        (pl.lit(shift_starts_at) + pl.duration(microseconds=pl.Series(finishes_us[:accepted_count]))).alias(
            "service_finished_at"
        ),
    )
    pending = ordered.slice(accepted_count).select(
        "order_ref",
        pl.lit(courier_id, dtype=pl.Int64).alias("courier_id"),
        pl.lit(None, dtype=COURIER_SCHEDULE_SCHEMA["service_started_at"]).alias("service_started_at"),
        pl.lit(None, dtype=COURIER_SCHEDULE_SCHEMA["service_finished_at"]).alias("service_finished_at"),
    )
    return pl.concat([scheduled, pending])


def schedule_store_requests(
    store_id: int,
    prior_requests: pl.DataFrame,
    new_requests: pl.DataFrame,
    couriers: pl.DataFrame,
    calendar: pl.DataFrame,
    *,
    unassigned_prior_requests: pl.DataFrame | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Schedule courier carryover and new requests in priority order.

    _reserve_prior_work consumes or reserves capacity before
    _assign_new_requests uses compatible active couriers from the store. Return
    the assigned schedule, the combined pooled schedule, and a calendar with the
    resulting availability.

    Args:
        store_id: Store whose courier capacity is being planned.
        prior_requests: Carryover work with an existing courier assignment.
        new_requests: New orders awaiting courier assignment.
        couriers: Courier reference frame including delivery types.
        calendar: Courier availability and shift boundaries.
        unassigned_prior_requests: Optional carryover work without an existing
            courier.

    Returns:
        A tuple containing the prior schedule, pooled schedule, and updated
        courier calendar.
    """
    _validate_service_requests(prior_requests, "courier_id")
    _validate_service_requests(new_requests, "delivery_type_id")
    request_refs = [prior_requests["order_ref"], new_requests["order_ref"]]
    if unassigned_prior_requests is not None:
        _validate_service_requests(unassigned_prior_requests, "delivery_type_id")
        request_refs.append(unassigned_prior_requests["order_ref"])
    all_refs = pl.concat(request_refs)
    if all_refs.n_unique() != len(all_refs):
        raise ValueError("An order cannot appear in multiple request queues")
    for frame in (couriers, calendar):
        if frame["courier_id"].null_count() or frame["courier_id"].n_unique() != frame.height:
            raise ValueError("Courier and calendar rows require unique courier IDs")
    other_store_ids = couriers.filter(pl.col("store_id") != store_id)["courier_id"]
    if prior_requests["courier_id"].is_in(other_store_ids.implode()).any():
        raise ValueError("Prior requests must belong to the scheduled store")

    shifts = {}
    available_at = {}
    for courier_id, available, start, end in calendar.select(
        "courier_id", "next_available_at", "shift_starts_at", "shift_ends_at"
    ).iter_rows():
        if available is None or start is None or end is None or end <= start:
            raise ValueError(f"Invalid shift or availability for courier {courier_id}")
        shifts[courier_id] = (start, end)
        available_at[courier_id] = available

    prior_schedule, blocked = _reserve_prior_work(prior_requests, shifts, available_at)
    pools = defaultdict(list)
    eligible = couriers.filter((pl.col("store_id") == store_id) & pl.col("active_flag"))
    for courier_id, delivery_type_id in eligible.select("courier_id", "delivery_type_id").iter_rows():
        if courier_id in shifts and courier_id not in blocked:
            pools[delivery_type_id].append(courier_id)

    pooled_schedules = []
    if unassigned_prior_requests is not None:
        pooled_schedules.append(_assign_new_requests(unassigned_prior_requests, pools, shifts, available_at))
    pooled_schedules.append(_assign_new_requests(new_requests, pools, shifts, available_at))
    updated_calendar = calendar.with_columns(
        pl.Series(
            "next_available_at",
            [available_at[courier_id] for courier_id in calendar["courier_id"]],
            dtype=calendar.schema["next_available_at"],
        )
    )
    return prior_schedule, pl.concat(pooled_schedules), updated_calendar


def fulfill_store_day(
    state: StoreState,
    priced_orders: pl.DataFrame,
    day: date,
    *,
    packing_seconds: int,
    service_seconds: int,
    prior_rng: Generator,
    current_rng: Generator,
    status_ids: Mapping[str, int],
    resume_at: datetime | None = None,
) -> StoreDayFulfillment:
    """Advance prior orders and new priced orders through one business date.

    _build_day_candidates normalizes the inputs, then packing readiness and the
    clipped courier calendar determine which requests can run today. Project the
    scheduled timeline into append-only status events and tracking changes while
    retaining earlier milestones. Return those changes with the remaining open
    orders and updated calendar in StoreDayFulfillment.

    Args:
        state: Store state with open orders and courier availability.
        priced_orders: New priced orders for the date.
        day: Business date to advance.
        packing_seconds: Packing duration per order in seconds.
        service_seconds: Most likely assignment-to-delivery duration in seconds.
        prior_rng: Seeded stream for timing carried orders.
        current_rng: Seeded stream for timing new orders.
        status_ids: Source IDs keyed by lifecycle status name.
        resume_at: Optional earliest time for supplemental scheduling.

    Returns:
        Status and tracking mutations, unfinished orders, and updated courier
        availability.
    """
    if type(packing_seconds) is not int or packing_seconds <= 0:
        raise ValueError("Packing duration must be positive integer seconds")
    if type(service_seconds) is not int or not MIN_SERVICE_SECONDS <= service_seconds <= MAX_SERVICE_SECONDS:
        raise ValueError("Most likely delivery duration must be between 15 and 45 minutes")
    day_start = datetime.combine(day, time.min)
    day_end = day_start + timedelta(days=1)
    work_start = day_start if resume_at is None else max(day_start, resume_at)
    candidates = _build_day_candidates(state.open_orders, priced_orders)
    packing_start = pl.max_horizontal("arrival_at", pl.lit(work_start))
    # Any duration longer than the day misses the cutoff. Bound it before adding timestamps.
    max_packing_seconds = (day_end - day_start) // SECOND + 1
    packing_duration = pl.duration(seconds=min(packing_seconds, max_packing_seconds))
    packing_finish = packing_start + packing_duration
    prior_ready_at = pl.lit(work_start)
    if resume_at is not None:
        same_day_finish = pl.when(pl.col("packed_at") >= day_start).then(pl.col("packed_at") + packing_duration)
        prior_ready_at = pl.max_horizontal(prior_ready_at, same_day_finish, "assigned_at", "picked_up_at")
    candidates = candidates.with_columns(
        packing_at=pl.coalesce("packed_at", pl.when(packing_finish <= day_end).then(packing_start)),
        requested_at=pl.when(pl.col("packed_at").is_not_null())
        .then(prior_ready_at)
        .when(packing_finish < day_end)
        .then(packing_finish),
    )
    ready = candidates.filter(pl.col("requested_at") < day_end)
    prior = _sample_service_times(ready.filter(pl.col("is_prior")), prior_rng, service_seconds, work_start)
    current = _sample_service_times(ready.filter(~pl.col("is_prior")), current_rng, service_seconds, work_start)
    prior_schedule, pooled_schedule, calendar = schedule_store_requests(
        state.store.id,
        prior.filter(pl.col("courier_id").is_not_null()).select(ASSIGNED_COURIER_REQUESTS_SCHEMA.names()),
        current.select(NEW_COURIER_REQUESTS_SCHEMA.names()),
        state.couriers,
        state.courier_calendar.with_columns(
            shift_starts_at=pl.col("shift_starts_at").clip(lower_bound=day_start),
            shift_ends_at=pl.col("shift_ends_at").clip(upper_bound=day_end - MICROSECOND),
        ).filter((pl.col("shift_starts_at") < pl.col("shift_ends_at")).fill_null(True)),
        unassigned_prior_requests=prior.filter(pl.col("courier_id").is_null()).select(
            NEW_COURIER_REQUESTS_SCHEMA.names()
        ),
    )
    schedule = pl.concat([prior_schedule, pooled_schedule]).rename({"courier_id": "scheduled_courier_id"})
    pickup_delays = pl.concat([prior, current]).select("order_ref", "pickup_delay_seconds")
    schedule = schedule.join(pickup_delays, on="order_ref", how="left", validate="1:1")
    timeline = candidates.join(schedule, on="order_ref", how="left", validate="1:1").with_columns(
        last_status_id=pl.col("last_status_code"),
        published_status=pl.when(pl.col("picked_up_at").is_not_null())
        .then(pl.lit(PICKED_UP))
        .when(pl.col("assigned_at").is_not_null())
        .then(pl.lit(ASSIGNED)),
        courier_id=pl.coalesce("courier_id", "scheduled_courier_id"),
        assigned_at=pl.coalesce("assigned_at", "service_started_at"),
        picked_up_at=pl.coalesce(
            "picked_up_at", pl.col("service_started_at") + pl.duration(seconds=pl.col("pickup_delay_seconds"))
        ),
        delivered_at=pl.col("service_finished_at"),
    )
    status_events = build_order_status_events(
        timeline.select(ORDER_LIFECYCLE_SCHEMA.names()), day=day, status_ids=status_ids
    )
    tracking_inserts, tracking_updates = build_delivery_tracking(
        timeline.select(DELIVERY_TRACKING_INPUT_SCHEMA.names()), day=day
    )
    return StoreDayFulfillment(
        status_events=status_events,
        tracking_inserts=tracking_inserts,
        tracking_updates=tracking_updates,
        open_orders=carry_open_orders(
            candidates, status_events, tracking_inserts, tracking_updates, status_ids=status_ids
        ),
        courier_calendar=calendar,
    )


def _sample_service_times(
    requests: pl.DataFrame, rng: Generator, mode_seconds: int, work_start: datetime
) -> pl.DataFrame:
    """Sample total service and pickup delay before reserving courier capacity.

    Draw both durations in whole seconds for the whole request frame.
    An unassigned order can start courier service before packing finishes
    when the sampled pickup delay covers the remaining packing time.
    A previously published pickup only needs the remaining delivery leg.

    Args:
        requests: Orders ready for courier service.
        rng: Seeded random stream for the request group.
        mode_seconds: Most likely assignment-to-delivery duration.
        work_start: Earliest service boundary for the current run.

    Returns:
        Requests with pickup delays and remaining courier service durations.
    """
    pickup_delays = rng.integers(MIN_PICKUP_SECONDS, MAX_PICKUP_SECONDS + 1, size=requests.height)
    total = rng.triangular(MIN_SERVICE_SECONDS, mode_seconds, MAX_SERVICE_SECONDS, size=requests.height)
    return requests.with_columns(
        pl.Series("pickup_delay_seconds", pickup_delays),
        pl.Series("service_seconds", np.rint(total).astype(np.int64)),
    ).with_columns(
        pl.when(pl.col("picked_up_at").is_not_null())
        .then(pl.col("service_seconds") - pl.col("pickup_delay_seconds"))
        .otherwise(pl.col("service_seconds"))
        .alias("service_seconds"),
        requested_at=pl.when(pl.col("courier_id").is_null())
        .then(
            pl.max_horizontal(
                pl.lit(work_start),
                "packing_at",
                pl.col("requested_at") - pl.duration(seconds=pl.col("pickup_delay_seconds")),
            )
        )
        .otherwise(pl.col("requested_at")),
    )


def _build_day_candidates(open_orders: pl.DataFrame, priced_orders: pl.DataFrame) -> pl.DataFrame:
    """Align new priced orders with the open-order state schema.

    Give new rows typed nulls for unpublished fields and tag both inputs to
    retain their scheduling priority. Concatenate the candidates and validate
    order references so later joins can match each order to at most one
    schedule.

    Args:
        open_orders: Orders carried from the previous date or an earlier
            request.
        priced_orders: New priced orders to add.

    Returns:
        Combined frame in the open-order shape.
    """
    unpublished = {"courier_id", "last_status_code", "last_status_at", "packed_at", "assigned_at", "picked_up_at"}
    new_orders = priced_orders.select(
        pl.lit(None, dtype=dtype).alias(name) if name in unpublished else pl.col(name)
        for name, dtype in OPEN_ORDERS_SCHEMA.items()
    )
    # Preserve creation order for scheduler ties across persisted and temporary references.
    prior_orders = open_orders.sort(pl.col("order_ref") < 0, pl.col("order_ref").abs())
    candidates = pl.concat(
        [
            prior_orders.with_columns(is_prior=pl.lit(True)),
            new_orders.with_columns(is_prior=pl.lit(False)),
        ]
    )
    refs = candidates["order_ref"]
    if refs.null_count() or refs.n_unique() != candidates.height:
        raise ValueError("Store-day candidates require unique non-null order references")
    return candidates


def _validate_service_requests(requests: pl.DataFrame, *required: str) -> None:
    """Validate the fields needed by a courier request queue.

    Require a unique non-null order_ref, a requested timestamp, a positive
    service duration, and any queue- specific routing fields. Raise before
    scheduling so malformed requests cannot modify the working availability.

    Args:
        requests: Courier request frame to validate.
        *required: Additional columns that must contain non-null values.
    """
    fields = ["order_ref", "requested_at", "service_seconds", *required]
    if any(requests.select(fields).null_count().row(0)):
        raise ValueError(f"Service requests require non-null values for {', '.join(fields)}")
    if requests["order_ref"].n_unique() != requests.height:
        raise ValueError("Service requests must have unique order references")
    if (requests["service_seconds"] <= 0).any():
        raise ValueError("Service durations must be positive")


def _reserve_prior_work(
    requests: pl.DataFrame,
    shifts: dict[int, tuple[datetime, datetime]],
    available_at: dict[int, datetime],
) -> tuple[pl.DataFrame, set[int]]:
    """Reserve capacity for work that already has a courier assignment.

    Group requests by courier and use schedule_fixed_courier when a shift is
    available, carrying null service times for requests that cannot run. Update
    availability to the last scheduled finish and report couriers with
    unfinished assigned queues so the new-work pools can exclude them.

    Args:
        requests: Requests carrying assigned courier IDs.
        shifts: Shift boundaries keyed by courier ID.
        available_at: Mutable availability mapping updated after each
            reservation.

    Returns:
        A tuple containing scheduled rows and the set of blocked couriers.
    """
    schedules = []
    blocked = set()
    for assigned in requests.partition_by("courier_id", maintain_order=True):
        courier_id = assigned["courier_id"][0]
        if courier_id not in shifts:
            schedules.append(
                assigned.select(
                    "order_ref",
                    "courier_id",
                    pl.lit(None, dtype=pl.Datetime("us")).alias("service_started_at"),
                    pl.lit(None, dtype=pl.Datetime("us")).alias("service_finished_at"),
                )
            )
            continue

        start, end = shifts[courier_id]
        schedule = schedule_fixed_courier(
            assigned,
            courier_id=courier_id,
            next_available_at=available_at[courier_id],
            shift_starts_at=start,
            shift_ends_at=end,
        )
        schedules.append(schedule)
        finishes = schedule["service_finished_at"]
        if finishes.null_count():
            blocked.add(courier_id)
        last_finish = finishes.max()
        if last_finish is not None:
            available_at[courier_id] = last_finish

    if not schedules:
        return empty_courier_schedule(), blocked
    return requests.select("order_ref").join(pl.concat(schedules), on="order_ref", maintain_order="left"), blocked


def _assign_new_requests(
    requests: pl.DataFrame,
    pools: dict[int, list[int]],
    shifts: dict[int, tuple[datetime, datetime]],
    available_at: dict[int, datetime],
) -> pl.DataFrame:
    """Allocate requests to compatible couriers in ready-time order.

    For each request, choose the earliest feasible start and use the smaller
    courier ID when starts tie. Advance the shared availability after each
    assignment and return a typed schedule with null service fields for requests
    that could not fit.

    Args:
        requests: Unassigned orders with readiness and service times.
        pools: Couriers grouped by compatibility with each request type.
        shifts: Shift boundaries keyed by courier ID.
        available_at: Mutable availability mapping updated after assignment.

    Returns:
        Typed schedule including pending requests with null service times.
    """
    rows = []
    ordered = requests.sort("requested_at", maintain_order=True)
    for order_ref, ready, seconds, delivery_type in ordered.select(
        "order_ref", "requested_at", "service_seconds", "delivery_type_id"
    ).iter_rows():
        best = None
        for courier_id in pools.get(delivery_type, []):
            shift_start, shift_end = shifts[courier_id]
            start = max(ready, available_at[courier_id], shift_start)
            if seconds <= (shift_end - start) // SECOND:
                candidate = (start, courier_id)
                if best is None or candidate < best:
                    best = candidate

        if best is None:
            rows.append((order_ref, None, None, None))
            continue

        start, courier_id = best
        finish = start + timedelta(seconds=seconds)
        available_at[courier_id] = finish
        rows.append((order_ref, courier_id, start, finish))
    return pl.DataFrame(rows, schema=COURIER_SCHEDULE_SCHEMA, orient="row")
