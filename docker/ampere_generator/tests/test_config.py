from inspect import Parameter, signature

import pytest
import yaml
from pydantic import ValidationError

from ampere_generator.config import BasketConfig, OrdersConfig, ClientsConfig, load_config, load_runtime_policy
from ampere_generator.runner import run_backfill, run_business_day, run_daily


def test_load_config_uses_default_order_policy():
    """The packaged YAML loads the legacy order and client defaults."""
    config = load_config()  # Exercise the real YAML loader.

    assert config.execution.sql_batch_size == 1024
    assert config.orders.weekly_rate == 1.8
    assert config.orders.min_orders == 1
    assert config.orders.max_orders == 4
    assert config.orders.beta_alpha == 2.0
    assert config.clients.churn_rates == (0.004, 0.007)
    assert config.clients.acquisition_rates == (0.006, 0.01)
    assert config.basket.avg_products == 10
    assert config.basket.min_products == 5
    assert config.basket.max_products == 20
    assert config.basket.quantity_range == (1, 5)
    assert config.basket.weight_range == (0.1, 4.0)


def test_weekly_rate_above_maximum_is_rejected():
    """A rate above the upper bound fails cross-field validation."""
    # pytest expects model creation to raise this exception.
    with pytest.raises(ValidationError) as error:
        OrdersConfig(weekly_rate=5, min_orders=1, max_orders=4)

    # This comes from the model validator, which checks all three values.
    assert error.value.errors()[0]["type"] == "value_error"


def test_weekly_rate_lower_bound_is_rejected():
    """A rate at the lower bound fails cross-field validation."""
    # pytest expects model creation to raise this exception.
    with pytest.raises(ValidationError) as error:
        OrdersConfig(weekly_rate=1, min_orders=1, max_orders=4)

    # This comes from the model validator, which checks all three values.
    assert error.value.errors()[0]["type"] == "value_error"


def test_weekly_rate_upper_bound_is_rejected():
    """A rate at the upper bound fails cross-field validation."""
    # pytest expects model creation to raise this exception.
    with pytest.raises(ValidationError) as error:
        OrdersConfig(weekly_rate=4, min_orders=1, max_orders=4)

    # This comes from the model validator, which checks all three values.
    assert error.value.errors()[0]["type"] == "value_error"


def test_weekly_rate_reverse_bounds_are_rejected():
    """Reject an order rate when the configured bounds are reversed."""
    # pytest expects model creation to raise this exception.
    with pytest.raises(ValidationError) as error:
        OrdersConfig(weekly_rate=1.8, min_orders=4, max_orders=1)

    # This comes from the model validator, which checks all three values.
    assert error.value.errors()[0]["type"] == "value_error"


def test_unknown_key_is_rejected():
    """An unknown key in the config is rejected."""
    # pytest expects model creation to raise this exception.
    with pytest.raises(ValidationError) as error:
        OrdersConfig(weekly_rate=1.8, min_orders=1, max_orders=4, unknown_key=42)

    # This comes from the model extra="forbid" setting.
    details = error.value.errors()[0]
    assert details["type"] == "extra_forbidden"
    assert details["loc"] == ("unknown_key",)


@pytest.mark.parametrize(
    ("churn_rates", "acquisition_rates", "error_message"),
    [
        ((0.01, 0.001), (0.006, 0.01), "Invalid churn rate range"),
        ((0.004, 0.007), (0.01, 0.001), "Invalid acquisition rate range"),
    ],
)
def test_client_ranges_reversed(churn_rates, acquisition_rates, error_message):
    """A reversed churn or acquisition range fails cross-field validation."""
    # Keep the other range valid to exercise each validator independently.
    with pytest.raises(ValidationError, match=error_message):
        ClientsConfig(
            churn_rates=churn_rates,
            acquisition_rates=acquisition_rates,
        )


@pytest.mark.parametrize(
    ("churn_rates", "acquisition_rates"),
    [
        ((-0.01, 0.007), (0.006, 0.01)),  # Churn below 0
        ((0.004, 1.01), (0.006, 0.01)),  # Churn above 1
        ((0.004, 0.007), (-0.01, 0.01)),  # Acquisition below 0
        ((0.004, 0.007), (0.006, 1.01)),  # Acquisition above 1
        ((float("nan"), 0.007), (0.006, 0.01)),  # Churn is NaN
        ((0.004, 0.007), (0.006, float("nan"))),  # Acquisition is NaN
        ((0.004, 0.007, 0.01), (0.006, 0.01)),  # Churn has too many values
        ((0.004, 0.007), (0.006, 0.01, 0.02)),  # Acquisition has too many values
    ],
)
def test_invalid_client_rate_ranges_are_rejected(churn_rates, acquisition_rates):
    """Out-of-range, non-finite, and incorrectly sized ranges are rejected."""
    with pytest.raises(ValidationError):
        ClientsConfig(
            churn_rates=churn_rates,
            acquisition_rates=acquisition_rates,
        )


def test_equal_client_rate_endpoints_are_accepted():
    """Equal endpoints represent a fixed rate."""
    config = ClientsConfig(
        churn_rates=(0.005, 0.005),
        acquisition_rates=(0.01, 0.01),
    )

    assert config.churn_rates == (0.005, 0.005)
    assert config.acquisition_rates == (0.01, 0.01)


def test_basket_config_accepts_valid_fractional_average():
    """A valid basket policy keeps typed quantity and weight ranges."""
    config = BasketConfig(
        avg_products=10.5,
        min_products=5,
        max_products=20,
        quantity_range=(1, 5),
        weight_range=(0.1, 4.0),
    )
    assert config.avg_products == 10.5
    assert config.quantity_range == (1, 5)
    assert config.weight_range == (0.1, 4.0)
    with pytest.raises(ValidationError, match="frozen"):
        config.avg_products = 11


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"avg_products": 5}, "avg_products"),
        ({"avg_products": 20}, "avg_products"),
        ({"min_products": 20, "max_products": 5}, "avg_products"),
        ({"quantity_range": (5, 1)}, "quantity range"),
        ({"quantity_range": (1, 1)}, "quantity range"),
        ({"quantity_range": (0, 5)}, "quantity range"),
        ({"quantity_range": (-1, 5)}, "quantity range"),
        ({"weight_range": (4.0, 0.1)}, "weight range"),
        ({"weight_range": (1.0, 1.0)}, "weight range"),
        ({"weight_range": (0.0, 4.0)}, "weight range"),
    ],
)
def test_invalid_basket_bounds_are_rejected(overrides, message):
    """Invalid basket bounds are rejected by their corresponding validator."""
    values = {
        "avg_products": 10,
        "min_products": 5,
        "max_products": 20,
        "quantity_range": (1, 5),
        "weight_range": (0.1, 4.0),
    }
    values.update(overrides)
    with pytest.raises(ValidationError, match=message):
        BasketConfig(**values)


@pytest.mark.parametrize(
    ("field", "value", "error_type"),
    [
        ("quantity_range", (1, 5, 6), "too_long"),
        ("weight_range", (0.1,), "missing"),
        ("weight_range", (float("nan"), 4.0), "finite_number"),
        ("weight_range", (0.1, float("inf")), "finite_number"),
    ],
)
def test_invalid_basket_tuple_values_are_rejected(field, value, error_type):
    """Report the field with an invalid tuple or non-finite weight."""
    values = {
        "avg_products": 10,
        "min_products": 5,
        "max_products": 20,
        "quantity_range": (1, 5),
        "weight_range": (0.1, 4.0),
    }
    values[field] = value
    with pytest.raises(ValidationError) as error:
        BasketConfig(**values)
    assert error.value.errors()[0]["type"] == error_type
    assert error.value.errors()[0]["loc"][0] == field


@pytest.fixture
def runtime_overlay(tmp_path):
    """Write temporary overlays on top of the packaged runtime policy."""
    def load(extra=None, *, reordered=False):
        data = load_runtime_policy().model_dump(mode="json", include={"routing", "operating"})
        if extra is not None:
            for section, values in extra.items():
                data.setdefault(section, {}).update(values)
        path = tmp_path / ("reordered.yaml" if reordered else "policy.yaml")
        prefix = "# Same policy in a different YAML layout\n" if reordered else ""
        path.write_text(prefix + yaml.safe_dump(data, sort_keys=reordered), encoding="utf-8")
        return load_runtime_policy(path)

    return load


def test_runtime_overlay_merges_packaged_defaults_and_provides_runner_arguments(runtime_overlay):
    """Merge defaults and provide shared arguments to both runners."""
    policy = runtime_overlay({"orders": {"weekly_rate": 2.25}, "execution": {"sql_batch_size": 96}})
    assert policy.orders.weekly_rate == 2.25
    assert (policy.orders.min_orders, policy.orders.max_orders) == (1, 4)
    assert policy.execution.max_buffer_bytes == 768 * 1024**2

    shared = policy.runner_arguments()
    assert shared["config"] is policy
    assert shared["routing"] == policy.routing
    assert shared["policy_fingerprint"] == policy.fingerprint()
    assert shared["run_options"]["batch_size"] == 96
    assert shared["run_options"]["packing_seconds"] == policy.operating.packing_seconds
    expected = {
        name
        for name, parameter in signature(run_business_day).parameters.items()
        if parameter.kind is Parameter.KEYWORD_ONLY and parameter.default is Parameter.empty
    }
    assert set(shared["run_options"]) == expected
    for runner in (run_daily, run_backfill):
        assert set(shared) <= set(signature(runner).parameters)


@pytest.mark.parametrize(
    ("operating", "field"),
    [
        ({"arrival_end_hour": 8}, "arrival_start_hour"),
        ({"shift_end_hour": 8}, "shift_start_hour"),
        ({"packing_seconds": 0}, "packing_seconds"),
        ({"payment_method": " "}, "payment_method"),
    ],
)
def test_runtime_overlay_rejects_invalid_operating_policy(runtime_overlay, operating, field):
    """Identify invalid timing and payment inputs before a runner is invoked."""
    with pytest.raises(ValidationError, match=field):
        runtime_overlay({"operating": operating})


def test_runtime_fingerprint_is_stable_across_yaml_and_operational_changes(runtime_overlay):
    """Keep fingerprints stable across YAML formatting and execution tuning."""
    baseline = runtime_overlay()
    assert runtime_overlay(reordered=True) == baseline
    assert runtime_overlay(reordered=True).fingerprint() == baseline.fingerprint()
    tuned = runtime_overlay({"execution": {"max_buffer_bytes": 4096, "sql_batch_size": 16}})
    assert tuned.execution != baseline.execution
    assert tuned.fingerprint() == baseline.fingerprint()
    moved = runtime_overlay({"target": {"postgres_host": "forwarded.example.invalid"}})
    assert moved.target != baseline.target
    assert moved.fingerprint() == baseline.fingerprint()
    assert len(baseline.fingerprint()) == 64


@pytest.mark.parametrize(
    "overlay",
    [
        {"operating": {"basket_chunk_size": 32}},
        {"operating": {"arrival_end_hour": 17}},
        {"routing": {"delivery_types": {"ids": [1, 2, 3], "weights": [0.15, 0.35, 0.5]}}},
    ],
)
def test_runtime_fingerprint_changes_when_business_policy_changes(runtime_overlay, overlay):
    """Hash sampling and routing choices that change the business rows."""
    assert runtime_overlay().fingerprint() != runtime_overlay(overlay).fingerprint()


def test_runtime_policy_loads_with_packaged_defaults():
    """Load a complete runtime policy from the packaged YAML alone."""
    policy = load_runtime_policy()
    assert policy.routing.sources.ids == (1,)
    assert policy.routing.delivery_types.ids == (1, 2, 3)
    assert policy.operating.arrival_start_hour == 8
    assert policy.operating.arrival_end_hour == policy.operating.shift_end_hour == 19
    assert policy.operating.payment_method == "card"
