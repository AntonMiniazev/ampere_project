"""Types for bootstrap rows, provisioning results, and schema conflicts."""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

type SeedValue = int | str | bool | date | Decimal | None
type SeedRow = dict[str, SeedValue]
type SeedFrames = dict[str, list[SeedRow]]


@dataclass(frozen=True, slots=True)
class BootstrapResult:
    """Outcome of a bootstrap run.

    Attributes:
        schema: Target PostgreSQL schema.
        created: Whether the source tables were created or reset.
    """

    schema: str
    created: bool


class BootstrapConflict(ValueError):
    """An incomplete set of Ampere source tables in the target schema."""
