"""Validate and load the v2 generator's YAML configuration.

Business policy, execution limits, and the local PostgreSQL target are loaded
together. The business-policy fingerprint tracks simulation settings.
"""

import json
from hashlib import sha256
from importlib.resources import files
from math import isclose, isfinite
from pathlib import Path
from typing import Self, TypedDict

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from ampere_generator.settings import TargetSettings


class OrdersConfig(BaseModel):
    """Policy for the number of orders per eligible client.

    Attributes:
        weekly_rate: Mean orders per client per week.
        min_orders: Lower bound for the sampled orders per client per week.
        max_orders: Upper bound for the sampled orders per client per week.
        beta_alpha: Shape parameter for the order-rate beta distribution.
    """
    model_config = ConfigDict(
        frozen=True,  # prevent mutation of the model instance after creation
        extra="forbid",  # disallow extra fields not defined in the model
        allow_inf_nan=False,  # disallow infinite and NaN values in numeric fields
    )

    weekly_rate: float = Field(gt=0, description="Average number of orders per client per week.")
    min_orders: int = Field(gt=0, description="Lower bound for the sampled weekly order rate.")
    max_orders: int = Field(gt=0, description="Upper bound for the sampled weekly order rate.")
    beta_alpha: float = Field(default=2.0, gt=0, description="Alpha shape for the sampled weekly order rate.")

    @model_validator(mode="after")
    def validate_order_rate_range(self) -> Self:
        """Validate the weekly rate against its configured bounds."""
        if not self.min_orders < self.weekly_rate < self.max_orders:
            raise ValueError("Weekly_rate must be strictly between min_orders and max_orders")
        return self


class WeightedIds(BaseModel):
    """Integer choices and their sampling probabilities.

    Attributes:
        ids: Distinct positive smallint identifiers.
        weights: Probabilities aligned with the IDs and summing to one.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    ids: tuple[int, ...]
    weights: tuple[float, ...]

    @model_validator(mode="after")
    def validate_distribution(self) -> Self:
        """Validate distinct IDs and a normalized probability distribution."""
        if not self.ids or any(not 1 <= option_id <= 32767 for option_id in self.ids):
            raise ValueError("Choice IDs must be positive smallint values")
        if len(set(self.ids)) != len(self.ids):
            raise ValueError("Choice IDs must be unique")
        if len(self.ids) != len(self.weights):
            raise ValueError("Each choice ID must have one weight")
        if any(not isfinite(weight) or weight < 0 for weight in self.weights):
            raise ValueError("Choice weights must be finite and nonnegative")
        if not isclose(sum(self.weights), 1.0, rel_tol=0.0, abs_tol=1e-9):
            raise ValueError("Choice weights must sum to one")
        return self


class OrderRoutingConfig(BaseModel):
    """Weighted choices for order headers.

    Attributes:
        sources: Order source IDs and probabilities.
        delivery_types: Delivery type IDs and probabilities.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    sources: WeightedIds
    delivery_types: WeightedIds


class ClientsConfig(BaseModel):
    """Client population changes for one business date.

    Attributes:
        churn_rates: Inclusive bounds for the fraction of active clients who
            churn.
        acquisition_rates: Inclusive bounds for acquisitions relative to the
            active population.
    """
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        allow_inf_nan=False,
    )

    churn_rates: tuple[float, float] = Field(
        description="Daily churn rates range; higher means more clients marked churned."
    )

    acquisition_rates: tuple[float, float] = Field(
        description="Daily new-client rates range; higher means more new registrations."
    )

    @model_validator(mode="after")
    def validate_churn_range(self) -> Self:
        """Validate ordered churn bounds within the unit interval."""
        if not 0 <= self.churn_rates[0] <= self.churn_rates[1] <= 1:
            raise ValueError("Invalid churn rate range: values must be between 0 and 1")
        return self

    @model_validator(mode="after")
    def validate_acquisition_range(self) -> Self:
        """Validate ordered acquisition bounds within the unit interval."""
        if not 0 <= self.acquisition_rates[0] <= self.acquisition_rates[1] <= 1:
            raise ValueError("Invalid acquisition rate range: values must be between 0 and 1")
        return self


class BasketConfig(BaseModel):
    """Sampling policy for order baskets and quantities.

    Attributes:
        avg_products: Mean number of distinct products per order.
        min_products: Minimum number of distinct products per order.
        max_products: Maximum number of distinct products per order.
        quantity_range: Unit quantity range with an exclusive upper bound.
        weight_range: Bounds in kilograms for weight-based products.
        beta_alpha: Shape parameter for the basket-size beta distribution.
    """
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        allow_inf_nan=False,
    )

    avg_products: float = Field(gt=0, description="Avg products per order; higher increases order lines.")
    min_products: int = Field(gt=0, description="Lower bound for products per order.")
    max_products: int = Field(gt=0, description="Upper bound for products per order.")
    quantity_range: tuple[int, int] = Field(description="Bounds for unit-based product quantities.")
    weight_range: tuple[float, float] = Field(description="Bounds for weight-based product quantities.")
    beta_alpha: float = Field(default=2.0, gt=0)

    @model_validator(mode="after")
    def validate_basket_products_range(self) -> Self:
        """Validate the mean basket size against the configured bounds."""
        if not self.min_products < self.avg_products < self.max_products:
            raise ValueError("avg_products must be strictly between min_products and max_products")
        return self

    @model_validator(mode="after")
    def validate_quantity_range(self) -> Self:
        """Validate positive, increasing limits for unit quantities."""
        if not 1 <= self.quantity_range[0] < self.quantity_range[1]:
            raise ValueError("Invalid quantity range: values must be positive and increasing")
        return self

    @model_validator(mode="after")
    def validate_weight_range(self) -> Self:
        """Validate positive, increasing limits for product weights."""
        if not 0 < self.weight_range[0] < self.weight_range[1]:
            raise ValueError("Invalid weight range: values must be positive and increasing")
        return self


class ExecutionConfig(BaseModel):
    """Limits for buffered generation and PostgreSQL writes.

    Attributes:
        commit_weekday: Last business date in each period (Monday 0 through Sunday 6).
        max_buffer_bytes: Maximum estimated bytes for buffered mutations.
        sql_batch_size: Maximum rows per SQL write batch.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    commit_weekday: int = Field(default=6, ge=0, le=6, strict=True)
    max_buffer_bytes: int = Field(default=805306368, gt=0, strict=True)
    sql_batch_size: int = Field(default=1024, gt=0, strict=True)


class GeneratorConfig(BaseModel):
    """Business policies and execution limits for simulation.

    Attributes:
        orders: Order demand policy.
        clients: Client churn and acquisition policy.
        basket: Basket and quantity policy.
        execution: Backfill buffering and SQL write limits.
    """
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        allow_inf_nan=False,
    )

    orders: OrdersConfig
    clients: ClientsConfig
    basket: BasketConfig
    execution: ExecutionConfig = Field(default_factory=ExecutionConfig)


MIN_SERVICE_SECONDS = 15 * 60
MAX_SERVICE_SECONDS = 45 * 60


class OperatingPolicy(BaseModel):
    """Business hours and operating parameters for simulation.

    Attributes:
        arrival_start_hour: First hour for customer arrivals, inclusive.
        arrival_end_hour: Hour at which customer arrivals stop, exclusive.
        shift_start_hour: First working hour for couriers, inclusive.
        shift_end_hour: Hour at which courier shifts end, exclusive.
        packing_seconds: Packing duration per order in seconds.
        service_seconds: Most likely assignment-to-delivery time in seconds.
        payment_method: Payment method assigned to new orders.
        settlement_delay_days: Days from delivery to eligible payment
            settlement.
        basket_chunk_size: Number of orders processed together during basket
            selection.
    """

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True, str_strip_whitespace=True)

    arrival_start_hour: int = Field(ge=0, lt=24)
    arrival_end_hour: int = Field(gt=0, le=24)
    shift_start_hour: int = Field(ge=0, lt=24)
    shift_end_hour: int = Field(gt=0, le=24)
    packing_seconds: int = Field(gt=0)
    service_seconds: int = Field(ge=MIN_SERVICE_SECONDS, le=MAX_SERVICE_SECONDS)
    payment_method: str = Field(min_length=1, max_length=50)
    settlement_delay_days: int = Field(ge=0)
    basket_chunk_size: int = Field(gt=0)

    @model_validator(mode="after")
    def validate_windows(self) -> Self:
        """Validate that arrival and courier shift windows increase."""
        if self.arrival_start_hour >= self.arrival_end_hour:
            raise ValueError("arrival_start_hour must be before arrival_end_hour")
        if self.shift_start_hour >= self.shift_end_hour:
            raise ValueError("shift_start_hour must be before shift_end_hour")
        return self


class RunnerArguments(TypedDict):
    """Validated options passed to the daily and backfill runners.

    Attributes:
        config: Simulation and execution policy.
        routing: Weighted order routing policy.
        policy_fingerprint: Stable hash of business policy.
        run_options: Operating options including the SQL batch size.
    """
    config: GeneratorConfig
    routing: OrderRoutingConfig
    policy_fingerprint: str
    run_options: dict[str, int | str]


class RuntimePolicy(GeneratorConfig):
    """Effective policy for a generator invocation.

    Attributes:
        target: Local PostgreSQL destination and dataset identity.
        routing: Weighted order routing policy.
        operating: Business hours and operating parameters.
    """

    target: TargetSettings
    routing: OrderRoutingConfig
    operating: OperatingPolicy

    def fingerprint(self, *, force_inflation: bool = False) -> str:
        """Hash the business policy and any explicit inflation override.

        Args:
            force_inflation: Whether to revise the catalog outside Mondays.

        Returns:
            Hash for compatibility checks on retries and overlapping ranges.
        """
        payload = {
            "version": 3,
            "policy": self.model_dump(mode="json", exclude={"execution", "target"}),
        }
        if force_inflation:
            payload["force_inflation"] = True
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
        return sha256(canonical.encode("utf-8")).hexdigest()

    def runner_arguments(self, *, force_inflation: bool = False) -> RunnerArguments:
        """Return shared runner arguments with the effective policy hash.

        Args:
            force_inflation: Whether to include forced inflation in the hash.
        """
        return {
            "config": self,
            "routing": self.routing,
            "policy_fingerprint": self.fingerprint(force_inflation=force_inflation),
            "run_options": {**self.operating.model_dump(), "batch_size": self.execution.sql_batch_size},
        }


def load_config() -> GeneratorConfig:
    """Return the packaged simulation policy and execution limits."""
    policy = load_runtime_policy()
    return GeneratorConfig(
        orders=policy.orders,
        clients=policy.clients,
        basket=policy.basket,
        execution=policy.execution,
    )


def load_runtime_policy(overlay: Path | None = None) -> RuntimePolicy:
    """Load the runtime policy with an optional YAML overlay.

    Args:
        overlay: Path to a YAML mapping whose values override packaged defaults.

    Returns:
        Validated simulation, execution, and target settings.

    Raises:
        OSError: The requested overlay cannot be read.
    """
    defaults = _packaged_defaults()
    if overlay is not None:
        defaults = _merge_policy(defaults, _read_policy_yaml(overlay.read_text(encoding="utf-8")))
    return RuntimePolicy.model_validate(defaults)


def _packaged_defaults() -> dict:
    """Return the generator defaults loaded from the packaged YAML."""
    resource = files("ampere_generator.configs") / "default.yaml"
    return _read_policy_yaml(resource.read_text(encoding="utf-8"))


def _read_policy_yaml(source: str) -> dict:
    """Parse a YAML document and return its top-level mapping."""
    policy = yaml.safe_load(source)
    if not isinstance(policy, dict):
        raise ValueError("Generator policy YAML must contain a mapping")
    return policy


def _merge_policy(defaults: dict, overlay: dict) -> dict:
    """Recursively merge an overlay without mutating either input.

    Args:
        defaults: Base settings mapping.
        overlay: Mapping whose values win when keys overlap.

    Returns:
        Merged mapping. Nested mappings merge and other values are replaced.
    """
    result = defaults.copy()
    for key, value in overlay.items():
        previous = result.get(key)
        result[key] = (
            _merge_policy(previous, value) if isinstance(previous, dict) and isinstance(value, dict) else value
        )
    return result
