"""Split an inclusive backfill request into resumable date periods."""

from calendar import monthrange
from collections.abc import Iterator
from datetime import date, timedelta
from typing import Literal

from ampere_generator.domain.models import ChunkSpec, RunSpec


def plan_chunks(
    spec: RunSpec,
    *,
    resume_from: date | None = None,
    monthly_threshold_days: Literal[30] = 30,
) -> Iterator[ChunkSpec]:
    """Yield remaining periods based on the original request length.

    Args:
        spec: Original inclusive generation request.
        resume_from: Earliest date still to generate, if a prefix is committed.
        monthly_threshold_days: Original request length that enables monthly
            splitting.

    Yields:
        Inclusive date periods, clipped to the remaining request.
    """
    if monthly_threshold_days != 30:
        raise ValueError("Monthly planning threshold must be 30 days")
    cursor = spec.start_date if resume_from is None else resume_from
    if cursor < spec.start_date:
        raise ValueError("Resume date precedes the requested start")
    if cursor > spec.end_date:
        return

    requested_days = (spec.end_date - spec.start_date).days + 1
    if requested_days < monthly_threshold_days:
        yield ChunkSpec(cursor, spec.end_date)
        return

    while True:
        month_end = cursor.replace(day=monthrange(cursor.year, cursor.month)[1])
        chunk_end = min(month_end, spec.end_date)
        yield ChunkSpec(cursor, chunk_end)
        if chunk_end == spec.end_date:
            return
        cursor = chunk_end + timedelta(days=1)
