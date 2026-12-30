"""Run daily and buffered backfill generation against PostgreSQL.

Each transaction owns its source writes and ledger updates. Committed batches
can be retrieved on retry without repeating their mutations.
"""

import logging
from collections import Counter, deque
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import date, datetime, time, timedelta
from secrets import randbits
from time import perf_counter
from uuid import UUID, uuid5

import polars as pl
import psutil
from sqlalchemy.engine import Connection, Engine

from ampere_generator.config import ExecutionConfig, GeneratorConfig, OrderRoutingConfig
from ampere_generator.domain.changes import Mutation, StoreDayResult
from ampere_generator.domain.models import ChunkSpec, ReferenceAllocator, RunSpec
from ampere_generator.persistence.batches import BatchLedger, BatchRecord, lock_v2_source
from ampere_generator.persistence.catalog import apply_inflation
from ampere_generator.persistence.readers import StoreDaySnapshot, load_assortment, load_store_day_snapshot
from ampere_generator.persistence.writers import (
    RowCapture,
    WriteReferences,
    apply_store_day,
    apply_store_mutations,
    ensure_on_delivery_status,
)
from ampere_generator.planning import plan_chunks
from ampere_generator.simulation.orders import simulate_store_day
from ampere_generator.utils.random import make_client_name_factory, make_store_day_streams

logger = logging.getLogger(__name__)
BYTES_PER_MIB = 1024**2


@dataclass(frozen=True, slots=True)
class BusinessDaySummary:
    """Counts for one date written inside the caller's transaction.

    Attributes:
        business_date: Date simulated by the write.
        stores_visited: Number of stores included in the snapshot.
        orders_inserted: Number of new orders written.
        change_counts: Change counts keyed by mutated table.
    """

    business_date: date
    stores_visited: int
    orders_inserted: int
    change_counts: dict[str, int]


@dataclass(slots=True)
class _BufferedDay:
    """Ordered store mutations waiting to be written for one date.

    Attributes:
        business_date: Date associated with the buffered changes.
        store_groups: Store mutations in simulation order.
        estimated_bytes: Estimated bytes held by mutation frames.
        preparation_seconds: Time loading and preparing this date's mutations.
        inflation_evaluated: Whether the catalog policy ran for this date.
    """

    business_date: date
    store_groups: list[tuple[Mutation, ...]] = field(default_factory=list)
    estimated_bytes: int = 0
    preparation_seconds: float = 0.0
    inflation_evaluated: bool = False

    def add_store(self, mutations: tuple[Mutation, ...], store_bytes: int, max_bytes: int) -> None:
        """Append one store's mutations within the date's memory budget.

        Args:
            mutations: Ordered changes for the store.
            store_bytes: Estimated size of this store's mutation frames.
            max_bytes: Maximum estimated bytes allowed for the date.
        """
        estimated_bytes = self.estimated_bytes + store_bytes
        if estimated_bytes > max_bytes:
            raise ValueError(
                f"Mutations for {self.business_date} exceed max_buffer_bytes={max_bytes} "
                f"(estimated {estimated_bytes} bytes so far)"
            )
        self.store_groups.append(mutations)
        self.estimated_bytes = estimated_bytes


@dataclass(frozen=True, slots=True)
class RangePlan:
    """A resolved backfill and its ledger position at planning time.

    Attributes:
        spec: Original inclusive request.
        root_seed: Seed shared by the planned periods.
        completed_batches: Committed records covered by the requested prefix.
        chunks: Periods still to be generated.
        ledger_head: Most recent committed record to recheck before writing.
    """

    spec: RunSpec
    root_seed: int
    completed_batches: tuple[BatchRecord, ...]
    chunks: tuple[ChunkSpec, ...]
    ledger_head: BatchRecord | None


def resolve_range_plan(
    engine: Engine,
    ledger: BatchLedger,
    dataset_id: UUID,
    spec: RunSpec,
    *,
    policy_fingerprint: str,
    contract_version: int,
    execution: ExecutionConfig = ExecutionConfig(),
) -> RangePlan:
    """Plan remaining periods from the committed ledger prefix.

    Upgrade the inflation marker under the source lock before reading batches.
    Return supplemental batches in sequence order without using them to advance
    the date cursor. A seedless resume adopts the first completed canonical
    seed, while a fresh request gets a new seed.
    For an unregistered source, plan from the requested start date and defer
    initialization to the first write transaction.

    Args:
        engine: Engine connected to the source database.
        ledger: Ledger for the selected source schema.
        dataset_id: Identifier of the target dataset.
        spec: Original inclusive backfill request.
        policy_fingerprint: Hash of the requested business policy.
        contract_version: Requested source contract version.
        execution: Period planning and write limits.

    Returns:
        Plan with the effective seed, committed prefix, and remaining periods.

    Raises:
        ValueError: The request skips a date or conflicts with committed
            generation inputs.
    """
    if spec.request_id is not None:
        raise ValueError("A backfill range requires a canonical request")
    if not policy_fingerprint.strip() or contract_version < 1:
        raise ValueError("A policy fingerprint and positive contract version are required")
    with engine.execution_options(isolation_level="READ COMMITTED").begin() as connection:
        lock_v2_source(connection)
        first_date = ledger.find_dataset_start(connection, dataset_id)
        ledger.upgrade_inflation_marker(connection)
        latest = ledger_head = None
        if first_date is None:
            first_date = spec.start_date
        else:
            latest = ledger.latest_completed(connection, dataset_id, canonical_only=True)
            ledger_head = ledger.latest_completed(connection, dataset_id)
        if spec.start_date < first_date:
            raise ValueError(f"Requested start precedes the dataset start date {first_date}")
        if (latest is None and spec.start_date > first_date) or (
            latest is not None and (spec.start_date - latest.business_date).days > 1
        ):
            raise ValueError("Requested range skips the next expected canonical date")

        completed_end = min(spec.end_date, latest.business_date) if latest is not None else None
        completed = (
            ledger.completed_between(connection, dataset_id, spec.start_date, completed_end)
            if completed_end is not None and completed_end >= spec.start_date
            else ()
        )
        canonical = tuple(batch for batch in completed if batch.request_id is None)
        expected_count = max(0, (completed_end - spec.start_date).days + 1) if completed_end is not None else 0
        if len(canonical) != expected_count or any(
            (batch.business_date - spec.start_date).days != offset for offset, batch in enumerate(canonical)
        ):
            raise ValueError("The committed canonical dates contain a gap")

        root_seed = spec.seed
        if root_seed is None:
            root_seed = canonical[0].scenario_seed if canonical else randbits(63)
        for batch in canonical:
            if not batch.matches_policy(root_seed, policy_fingerprint, contract_version):
                raise ValueError(
                    f"Committed batch for {batch.business_date} does not match the requested seed, policy, or contract"
                )

        chunks = ()
        if expected_count <= (spec.end_date - spec.start_date).days:
            resume_from = spec.start_date + timedelta(days=expected_count)
            chunks = tuple(
                plan_chunks(spec, resume_from=resume_from, monthly_threshold_days=execution.monthly_threshold_days)
            )
    return RangePlan(spec, root_seed, completed, chunks, ledger_head)


def run_business_day(
    connection: Connection,
    schema: str,
    day: date,
    config: GeneratorConfig,
    routing: OrderRoutingConfig,
    root_seed: int,
    name_factory: Callable[[], str] | None,
    *,
    arrival_start_hour: int,
    arrival_end_hour: int,
    shift_start_hour: int,
    shift_end_hour: int,
    basket_chunk_size: int,
    packing_seconds: int,
    service_seconds: int,
    payment_method: str,
    settlement_delay_days: int,
    batch_size: int,
    capture: RowCapture | None = None,
    supplemental: bool = False,
    extra_demand: bool = False,
) -> BusinessDaySummary:
    """Simulate and write a business date inside the caller's transaction.

    The caller owns the transaction and provides exclusive access to the source.
    A failed read or write propagates so the caller can roll back the entire
    date. Captured row images are provisional until commit.

    Args:
        connection: Connection in the caller's source transaction.
        schema: Schema containing the source tables.
        day: Business date to generate.
        config: Validated simulation policy.
        routing: Weighted source and delivery choices.
        root_seed: Effective scenario seed.
        name_factory: Optional name source for new clients.
        arrival_start_hour: First hour for arrivals, inclusive.
        arrival_end_hour: Hour at which arrivals stop, exclusive.
        shift_start_hour: First hour of courier shifts, inclusive.
        shift_end_hour: Hour at which courier shifts end, exclusive.
        basket_chunk_size: Number of orders sampled together.
        packing_seconds: Packing duration per order in seconds.
        service_seconds: Most likely assignment-to-delivery duration in seconds.
        payment_method: Payment method assigned to new orders.
        settlement_delay_days: Days from order creation to planned payment.
        batch_size: Maximum rows per SQL statement batch.
        capture: Optional callback for provisional PostgreSQL row images.
        supplemental: Whether to resume after existing same-date work.
        extra_demand: Sample additional arrivals across the configured business hours.

    Returns:
        Counts for the date's writes, which remain provisional until commit.
    """
    if not schema:
        raise ValueError("Business-day runs require a source schema")
    if not connection.in_transaction():
        raise ValueError("A business-day run requires a caller-owned transaction")
    ensure_on_delivery_status(connection, schema)
    snapshot = load_store_day_snapshot(connection, schema, day, supplemental=supplemental)
    written = WriteReferences()
    counts: Counter[str] = Counter()
    for result in _simulate_snapshot_day(
        day,
        snapshot,
        config,
        routing,
        root_seed,
        name_factory,
        ReferenceAllocator(),
        arrival_start_hour=arrival_start_hour,
        arrival_end_hour=arrival_end_hour,
        shift_start_hour=shift_start_hour,
        shift_end_hour=shift_end_hour,
        basket_chunk_size=basket_chunk_size,
        packing_seconds=packing_seconds,
        service_seconds=service_seconds,
        payment_method=payment_method,
        settlement_delay_days=settlement_delay_days,
        extra_demand=extra_demand,
    ):
        written = apply_store_day(connection, schema, result, written, batch_size=batch_size, capture=capture)
        for mutation in result.mutations:
            counts[mutation.table] += mutation.rows.height
    return BusinessDaySummary(
        business_date=day,
        stores_visited=len(snapshot.states),
        orders_inserted=len(written.order_ids),
        change_counts=dict(counts),
    )


def _simulate_snapshot_day(
    day: date,
    snapshot: StoreDaySnapshot,
    config: GeneratorConfig,
    routing: OrderRoutingConfig,
    root_seed: int,
    name_factory: Callable[[], str] | None,
    refs: ReferenceAllocator,
    *,
    arrival_start_hour: int,
    arrival_end_hour: int,
    shift_start_hour: int,
    shift_end_hour: int,
    basket_chunk_size: int,
    packing_seconds: int,
    service_seconds: int,
    payment_method: str,
    settlement_delay_days: int,
    extra_demand: bool = False,
) -> Iterator[StoreDayResult]:
    """Yield each store's simulation result in store ID order.

    Args:
        day: Business date being simulated.
        snapshot: Store states and lifecycle IDs at the date boundary.
        config: Validated simulation policy.
        routing: Weighted source and delivery choices.
        root_seed: Effective scenario seed.
        name_factory: Optional name source for new clients.
        refs: Mutable allocator shared by stores in this invocation.
        arrival_start_hour: First hour for arrivals, inclusive.
        arrival_end_hour: Hour at which arrivals stop, exclusive.
        shift_start_hour: First hour of courier shifts, inclusive.
        shift_end_hour: Hour at which courier shifts end, exclusive.
        basket_chunk_size: Number of orders sampled together.
        packing_seconds: Packing duration per order in seconds.
        service_seconds: Most likely assignment-to-delivery duration in seconds.
        payment_method: Payment method assigned to new orders.
        settlement_delay_days: Days from order creation to planned payment.
        extra_demand: Add manual demand while retaining each store's fulfillment progress.

    Yields:
        One store result containing its ordered mutations and next state.
    """
    if not 0 <= shift_start_hour < shift_end_hour <= 24:
        raise ValueError("Shift hours must satisfy 0 <= start < end <= 24")
    midnight = datetime.combine(day, time.min)
    shift_start = midnight + timedelta(hours=shift_start_hour)
    shift_end = midnight + timedelta(hours=shift_end_hour)
    for store_id in sorted(snapshot.states):
        state = snapshot.states[store_id]
        resume_at = snapshot.resume_at_by_store.get(store_id)
        available_at = max(shift_start, resume_at) if resume_at is not None else shift_start
        calendar = state.couriers.filter(pl.col("active_flag")).select(
            "courier_id",
            pl.lit(available_at, dtype=pl.Datetime("us")).alias("next_available_at"),
            pl.lit(shift_start, dtype=pl.Datetime("us")).alias("shift_starts_at"),
            pl.lit(shift_end, dtype=pl.Datetime("us")).alias("shift_ends_at"),
        )
        yield simulate_store_day(
            replace(state, courier_calendar=calendar),
            day,
            config,
            routing,
            make_store_day_streams(root_seed, day, store_id),
            refs,
            name_factory if name_factory is not None else make_client_name_factory(root_seed, day, store_id),
            arrival_start_hour=arrival_start_hour,
            arrival_end_hour=arrival_end_hour,
            basket_chunk_size=basket_chunk_size,
            packing_seconds=packing_seconds,
            service_seconds=service_seconds,
            status_ids=snapshot.status_ids,
            payment_method=payment_method,
            settlement_delay_days=settlement_delay_days,
            resume_at=resume_at,
            extra_demand=extra_demand,
        )


def run_daily(
    engine: Engine,
    ledger: BatchLedger,
    dataset_id: UUID,
    day: date,
    config: GeneratorConfig,
    routing: OrderRoutingConfig,
    root_seed: int | None,
    name_factory: Callable[[], str] | None,
    *,
    policy_fingerprint: str,
    contract_version: int,
    run_options: Mapping[str, int | str],
    request_id: str | None = None,
    manual_run_id: str | None = None,
    force_inflation: bool = False,
) -> BatchRecord:
    """Commit one scheduled or supplemental request to PostgreSQL.

    The policy fingerprint identifies the caller's effective generation policy.
    An identical retry returns the original committed batch without regenerating
    rows.

    Args:
        engine: Engine connected to the source database.
        ledger: Ledger for the selected source schema.
        dataset_id: Identifier of the target dataset.
        day: Business date to generate.
        config: Validated simulation policy.
        routing: Weighted source and delivery choices.
        root_seed: Requested seed, or None to use the committed seed on retry or
            draw a seed for a new request.
        name_factory: Optional name source for new clients.
        policy_fingerprint: Hash of the requested business policy.
        contract_version: Requested source contract version.
        run_options: Operating settings and SQL batch size for the write.
        request_id: Optional identifier for a supplemental daily request.
        manual_run_id: Stable Airflow identity for a manual daily trigger.
        force_inflation: Whether to apply the catalog policy outside Mondays.

    Returns:
        Committed ledger record. An identical retry returns the original record.

    Raises:
        ValueError: The request conflicts with the registered dataset or
            committed generation inputs.
    """
    if not policy_fingerprint.strip() or contract_version < 1:
        raise ValueError("A policy fingerprint and positive contract version are required")
    if manual_run_id is not None and (not manual_run_id.strip() or request_id is not None):
        raise ValueError("A manual run needs a nonblank ID and no explicit supplemental request")
    if request_id is not None:
        request_id = request_id.strip()
        if not request_id:
            raise ValueError("A supplemental request ID must not be blank")

    # Read ledger state after acquiring the lock even if the previous writer committed while we waited.
    locked_engine = engine.execution_options(isolation_level="READ COMMITTED")
    elapsed_seconds = None
    with locked_engine.begin() as connection:
        lock_v2_source(connection)
        first_date = ledger.ensure_dataset(connection, dataset_id, day)
        ledger.upgrade_inflation_marker(connection)
        batch = ledger.find(connection, dataset_id, day, request_id)
        batch_id = None
        if manual_run_id is not None:
            # The first run still needs a canonical row (NULL request_id). A stable
            # batch UUID distinguishes its retry from a later manual trigger.
            batch_id = uuid5(dataset_id, manual_run_id)
            if batch is not None and batch.batch_id != batch_id:
                request_id = manual_run_id
                batch = ledger.find(connection, dataset_id, day, request_id)
                batch_id = None
        if root_seed is None:
            root_seed = batch.scenario_seed if batch is not None else randbits(63)
        if batch is not None:
            if batch.business_date != day:
                raise ValueError("Existing v2 request ID belongs to a different business date")
            if batch.status != "completed" or not batch.matches_policy(root_seed, policy_fingerprint, contract_version):
                raise ValueError("Existing v2 batch does not match the requested seed, policy, or contract")
        else:
            started = perf_counter()
            prior = ledger.latest_completed(connection, dataset_id)
            batch = ledger.start(
                connection,
                dataset_id,
                day,
                first_date,
                prior,
                root_seed,
                policy_fingerprint,
                contract_version,
                request_id=request_id,
                batch_id=batch_id,
            )
            catalog_counts = _revise_catalog(connection, ledger, dataset_id, day, root_seed, force_inflation)
            extra_demand = manual_run_id is not None and request_id is not None
            summary = run_business_day(
                connection,
                ledger.source_schema,
                day,
                config,
                routing,
                root_seed,
                name_factory,
                supplemental=request_id is not None,
                extra_demand=extra_demand,
                **run_options,
            )
            if extra_demand and not summary.orders_inserted:
                raise ValueError("No additional orders generated. Rolling back the manual batch.")
            batch = ledger.complete(connection, batch, inflation_evaluated=catalog_counts is not None)
            elapsed_seconds = perf_counter() - started
            _log_progress(day, "written", elapsed_seconds)

    _log_batch(batch, elapsed_seconds)
    return batch


def _log_progress(day: date, status: str, elapsed_seconds: float, buffered_bytes: int = 0) -> None:
    """Report a date's progress before commit and sample the generator's RSS.

    Args:
        day: Business date that finished preparation or writing.
        status: Progress reached inside the current transaction.
        elapsed_seconds: Time spent on this date so far.
        buffered_bytes: Estimated bytes for all queued mutation frames.
    """
    if not logger.isEnabledFor(logging.INFO):
        return
    try:
        rss_mib = f"{psutil.Process().memory_info().rss / BYTES_PER_MIB:.1f}"
    except (psutil.Error, OSError, NotImplementedError):
        rss_mib = "unavailable"
    logger.info(
        "business_date=%s status=%s elapsed_seconds=%.3f buffered_mib=%.1f rss_mib=%s",
        day,
        status,
        elapsed_seconds,
        buffered_bytes / BYTES_PER_MIB,
        rss_mib,
    )


def _log_batch(batch: BatchRecord, elapsed_seconds: float | None = None) -> None:
    """Log a committed batch, with elapsed seconds for newly generated work."""
    if elapsed_seconds is None:
        logger.info("business_date=%s batch=%s status=reused", batch.business_date, batch.batch_id)
    else:
        logger.info(
            "business_date=%s batch=%s status=generated elapsed_seconds=%.3f",
            batch.business_date,
            batch.batch_id,
            elapsed_seconds,
        )


def _revise_catalog(
    connection: Connection, ledger: BatchLedger, dataset_id: UUID, day: date, root_seed: int, force_inflation: bool
) -> dict[str, int] | None:
    """Return catalog change counts, or None when evaluation is skipped."""
    if (day.weekday() == 0 or force_inflation) and not ledger.has_catalog_revision(connection, dataset_id, day):
        return apply_inflation(connection, ledger.source_schema, day, root_seed)
    return None


def run_backfill(
    engine: Engine,
    ledger: BatchLedger,
    dataset_id: UUID,
    spec: RunSpec,
    config: GeneratorConfig,
    routing: OrderRoutingConfig,
    name_factory: Callable[[], str] | None,
    *,
    policy_fingerprint: str,
    contract_version: int,
    run_options: Mapping[str, int | str],
    force_inflation: bool = False,
) -> tuple[BatchRecord, ...]:
    """Resume and commit an inclusive backfill range in PostgreSQL.

    Load source state once per period and retain the effective seed throughout
    the invocation. Skip the committed prefix and commit each period before
    loading the next.

    Args:
        engine: Engine connected to the source database.
        ledger: Ledger for the selected source schema.
        dataset_id: Identifier of the target dataset.
        spec: Original inclusive backfill request.
        config: Validated simulation policy and execution limits.
        routing: Weighted source and delivery choices.
        name_factory: Optional name source for new clients.
        policy_fingerprint: Hash of the requested business policy.
        contract_version: Requested source contract version.
        run_options: Operating settings and SQL batch size for each write.
        force_inflation: Whether to apply the catalog policy on every date.

    Returns:
        Committed records in batch sequence order, including the covered prefix.

    Raises:
        ValueError: The requested range conflicts with the ledger or a date
            exceeds the mutation buffer limit.
    """
    plan = resolve_range_plan(
        engine,
        ledger,
        dataset_id,
        spec,
        policy_fingerprint=policy_fingerprint,
        contract_version=contract_version,
        execution=config.execution,
    )
    locked_engine = engine.execution_options(isolation_level="READ COMMITTED")
    head = plan.ledger_head
    completed = list(plan.completed_batches)
    for batch in completed:
        _log_batch(batch)
    for chunk in plan.chunks:
        committed = _run_period(
            locked_engine,
            ledger,
            dataset_id,
            chunk,
            head,
            config,
            routing,
            plan.root_seed,
            name_factory,
            policy_fingerprint,
            contract_version,
            run_options,
            force_inflation,
        )
        completed.extend(committed)
        head = committed[-1]
    return tuple(completed)


def _run_period(
    engine: Engine,
    ledger: BatchLedger,
    dataset_id: UUID,
    chunk: ChunkSpec,
    expected_head: BatchRecord | None,
    config: GeneratorConfig,
    routing: OrderRoutingConfig,
    root_seed: int,
    name_factory: Callable[[], str] | None,
    policy_fingerprint: str,
    contract_version: int,
    run_options: Mapping[str, int | str],
    force_inflation: bool,
) -> tuple[BatchRecord, ...]:
    """Flush ordered mutation groups in one PostgreSQL transaction.

    Args:
        engine: Engine connected to the source database.
        ledger: Ledger for the selected source schema.
        dataset_id: Identifier of the target dataset.
        chunk: Inclusive bounds for this transaction.
        expected_head: Last committed batch observed when this period was
            planned.
        config: Validated simulation policy and execution limits.
        routing: Weighted source and delivery choices.
        root_seed: Effective seed for the entire range.
        name_factory: Optional name source for new clients.
        policy_fingerprint: Hash of the requested business policy.
        contract_version: Requested source contract version.
        run_options: Operating settings and SQL batch size for each write.
        force_inflation: Whether to apply the catalog policy on every date.

    Returns:
        Committed records for the period, ordered by business date.
    """
    batch_size = run_options["batch_size"]
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    simulation_options = {name: value for name, value in run_options.items() if name != "batch_size"}
    max_bytes = config.execution.max_buffer_bytes
    completed: list[tuple[BatchRecord, float]] = []
    with engine.begin() as connection:
        lock_v2_source(connection)
        first_date = ledger.ensure_dataset(connection, dataset_id, chunk.start_date)
        prior = ledger.latest_completed(connection, dataset_id)
        if prior != expected_head:
            raise ValueError("The v2 ledger advanced since planning; resolve the range again")
        expected_date = first_date if prior is None else prior.business_date + timedelta(days=1)
        if chunk.start_date != expected_date:
            raise ValueError(f"Expected next business date {expected_date}, received {chunk.start_date}")

        snapshot = None
        refs = ReferenceAllocator()
        written = WriteReferences()
        queued: deque[_BufferedDay] = deque()
        queued_bytes = 0

        def flush_queued_days() -> None:
            """Write queued dates in order and retain their ledger records."""
            nonlocal prior, written, queued_bytes
            while queued:
                write_started = perf_counter()
                buffered_day = queued.popleft()
                queued_bytes -= buffered_day.estimated_bytes
                batch = ledger.start(
                    connection,
                    dataset_id,
                    buffered_day.business_date,
                    first_date,
                    prior,
                    root_seed,
                    policy_fingerprint,
                    contract_version,
                )
                for mutations in buffered_day.store_groups:
                    written = apply_store_mutations(
                        connection, ledger.source_schema, mutations, written, batch_size=batch_size
                    )
                prior = ledger.complete(connection, batch, inflation_evaluated=buffered_day.inflation_evaluated)
                completed.append((prior, buffered_day.preparation_seconds + (perf_counter() - write_started)))

        for offset in range((chunk.end_date - chunk.start_date).days + 1):
            day = chunk.start_date + timedelta(days=offset)
            buffered_day = _BufferedDay(day)
            started = perf_counter()
            earlier_write_seconds = 0.0
            if day.weekday() == 0 or force_inflation:
                # Persist earlier logical dates before writing the new catalog versions.
                flush_queued_days()
                started = perf_counter()
                catalog_counts = _revise_catalog(connection, ledger, dataset_id, day, root_seed, force_inflation)
                buffered_day.inflation_evaluated = catalog_counts is not None
                if snapshot is not None and catalog_counts and catalog_counts.get("products"):
                    assortment = load_assortment(connection, ledger.source_schema)
                    assortments = assortment.partition_by("store_id", as_dict=True)
                    for store_id, state in snapshot.states.items():
                        state.assortment = assortments.get((store_id,), assortment.clear())
            if snapshot is None:
                ensure_on_delivery_status(connection, ledger.source_schema)
                snapshot = load_store_day_snapshot(connection, ledger.source_schema, day)
            for result in _simulate_snapshot_day(
                day, snapshot, config, routing, root_seed, name_factory, refs, **simulation_options
            ):
                store_bytes = sum(mutation.rows.estimated_size() for mutation in result.mutations)
                if queued_bytes + buffered_day.estimated_bytes + store_bytes > max_bytes:
                    flush_started = perf_counter()
                    flush_queued_days()
                    earlier_write_seconds += perf_counter() - flush_started
                buffered_day.add_store(result.mutations, store_bytes, max_bytes)
                snapshot.states[result.next_state.store.id] = result.next_state
                del result
            buffered_day.preparation_seconds = perf_counter() - started - earlier_write_seconds
            queued.append(buffered_day)
            queued_bytes += buffered_day.estimated_bytes
            _log_progress(day, "prepared", buffered_day.preparation_seconds, queued_bytes)
        flush_queued_days()
    for batch, elapsed_seconds in completed:
        _log_batch(batch, elapsed_seconds)
    return tuple(batch for batch, _ in completed)
