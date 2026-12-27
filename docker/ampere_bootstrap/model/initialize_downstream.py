"""Create only explicitly requested downstream namespaces and contract tables."""

import argparse
import logging
import os

from tools.contracts.ampere_contract import load_contract

from ampere_bootstrap.iceberg import definition, ensure_table, open_catalog

WAREHOUSES = {f"ampere_{layer}": f"ampere-{layer}" for layer in ("bronze", "silver", "gold")}


def initialize(layer: str) -> None:
    """Validate the warehouse binding before making any additive catalog changes."""
    expected = WAREHOUSES[layer]
    variable = f"ICEBERG_{layer.removeprefix('ampere_').upper()}_WAREHOUSE"
    if os.environ[variable] != expected:
        raise ValueError(f"{variable} must select {expected}")
    tables = load_contract().layer_tables(layer)
    if not tables or any(table.namespace != layer for table in tables):
        raise ValueError(f"Invalid namespace in {layer} contract")
    plans = [(table, definition(table)) for table in tables]
    catalog = open_catalog(expected)
    if catalog.name != expected or catalog.properties.get("warehouse") != expected:
        raise ValueError("Unexpected downstream warehouse")
    catalog.create_namespace_if_not_exists(layer)
    for table, spec in plans:
        ensure_table(catalog, table, spec)


def main() -> None:
    """Require an explicit selection and never fall back to legacy initialization."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layers", required=True, nargs="+", choices=tuple(WAREHOUSES))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    for layer in args.layers:
        initialize(layer)


if __name__ == "__main__":
    main()
