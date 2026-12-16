"""Load and validate policy for the initial PostgreSQL population.

The loader combines packaged defaults, an optional YAML file, and explicit
overrides before validating the effective policy.
"""

from datetime import date
from importlib.resources import files
from pathlib import Path
from typing import Annotated, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator


class BootstrapPolicy(BaseModel):
    """Seed sizes and deterministic bootstrap policy.

    Attributes:
        project_start_date: First business date of the dataset.
        n_of_init_clients: Number of initial clients.
        n_delivery_resource: Number of couriers to seed.
        root_seed: Seed for the bootstrap's random streams.
        registration_lookback_days: Maximum days before launch for registration
            dates.
        assortment_max_removed_per_category: Maximum products removed from each
            store category.
        delivery_type_weights: Relative sampling weights by delivery type ID.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False, hide_input_in_errors=True)

    project_start_date: date
    n_of_init_clients: int = Field(ge=0)
    n_delivery_resource: int = Field(ge=0, le=32767)
    root_seed: int = Field(ge=0)
    registration_lookback_days: int = Field(ge=0)
    assortment_max_removed_per_category: int = Field(ge=0)
    delivery_type_weights: dict[int, Annotated[float, Field(ge=0, allow_inf_nan=False)]]

    @model_validator(mode="after")
    def valid_seed_ranges(self) -> Self:
        """Return the policy after validating delivery and registration values.

        Raises:
            ValueError: No delivery type has a positive weight or registration
                dates would fall outside the supported range.
        """
        if not any(self.delivery_type_weights.values()):
            raise ValueError("At least one delivery type must have a positive weight")
        if self.registration_lookback_days >= self.project_start_date.toordinal():
            raise ValueError("Registration lookback goes before the supported date range")
        return self


def load_policy(path: Path | None = None, overrides: dict | None = None) -> BootstrapPolicy:
    """Load the effective bootstrap seed policy.

    Args:
        path: Optional YAML file with seed policy overrides.
        overrides: Mapping of final policy values, applied after the YAML file.

    Returns:
        Validated seed policy ready for row generation.

    Raises:
        OSError: A policy file cannot be read.
        YAMLError: A policy file contains invalid YAML.
        ValueError: The policy is not a mapping or fails validation.
    """
    defaults = files("ampere_bootstrap.configs").joinpath("default.yaml")
    values = yaml.safe_load(defaults.read_text(encoding="utf-8"))
    values.pop("target")
    if path is not None:
        external = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(external, dict):
            raise ValueError("Bootstrap policy YAML must contain a mapping")
        values.update(external)
    values.update(overrides or {})
    return BootstrapPolicy.model_validate(values)
