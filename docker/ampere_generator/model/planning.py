"""Split an inclusive backfill into independently committed calendar weeks."""

from collections.abc import Iterator
from datetime import date, timedelta

from ampere_generator.domain.models import ChunkSpec, RunSpec


def plan_chunks(
    spec: RunSpec,
    *,
    resume_from: date | None = None,
    commit_weekday: int = 6,
) -> Iterator[ChunkSpec]:
    """Yield partial and full weeks without shifting boundaries on retry.

    Args:
        spec: Original inclusive backfill request.
        resume_from: First uncommitted business date.
        commit_weekday: Inclusive final weekday, Monday 0 through Sunday 6.

    Yields:
        The uncommitted part of each calendar week, clipped to the request.
    """
    if type(commit_weekday) is not int or not 0 <= commit_weekday <= 6:
        raise ValueError("commit_weekday must be between 0 and 6")
    cursor = spec.start_date if resume_from is None else resume_from
    if cursor < spec.start_date:
        raise ValueError("Resume date precedes the requested start")
    while cursor <= spec.end_date:
        remaining = (spec.end_date - cursor).days
        days_to_commit = (commit_weekday - cursor.weekday()) % 7
        chunk_end = cursor + timedelta(days=min(remaining, days_to_commit))
        yield ChunkSpec(cursor, chunk_end)
        if chunk_end == spec.end_date:
            return
        cursor = chunk_end + timedelta(days=1)
