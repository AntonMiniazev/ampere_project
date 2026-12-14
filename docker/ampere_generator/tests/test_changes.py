from dataclasses import FrozenInstanceError

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from ampere_generator.domain.changes import Mutation, Operation


def test_operation_values():
    """Mutation operations use the source batch protocol's codes."""
    assert Operation.INSERT.value == "I"
    assert Operation.UPDATE.value == "U"
    assert Operation.DELETE.value == "D"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("I", Operation.INSERT),
        ("U", Operation.UPDATE),
        ("D", Operation.DELETE),
    ],
)
def test_operation_lookup_by_value(value, expected):
    """Each valid code resolves to its named enum member."""
    assert Operation(value) is expected


def test_unsupported_operation_is_rejected():
    """An unrecognized operation code raises ValueError."""
    with pytest.raises(ValueError):
        Operation("X")


def test_mutation_insert():
    """A Mutation can be created with an INSERT operation."""
    rows = pl.DataFrame({"id": [1, 2]})
    mutation = Mutation(
        table="my_table",
        operation=Operation.INSERT,
        rows=rows,
    )
    assert mutation.table == "my_table"
    assert mutation.operation == Operation.INSERT
    assert mutation.rows is rows


def test_mutation_frozen():
    """Mutation dataclass is frozen and cannot be modified after creation."""
    rows = pl.DataFrame({"id": [1, 2]})
    mutation = Mutation(
        table="my_table",
        operation=Operation.UPDATE,
        rows=rows,
    )
    with pytest.raises(FrozenInstanceError):
        mutation.table = "new_table"


def test_mutation_keeps_rows():
    """A mutation retains the rows supplied to it."""
    rows = pl.DataFrame({"id": [1, 2]})

    mutation = Mutation(
        table="clients",
        operation=Operation.INSERT,
        rows=rows,
    )
    assert_frame_equal(mutation.rows, rows)


def test_mutation_preserves_empty_frame_schema():
    """An empty mutation retains its typed columns."""
    rows = pl.DataFrame(schema={"id": pl.Int64, "name": pl.String})
    expected = pl.DataFrame(schema={"id": pl.Int64, "name": pl.String})

    mutation = Mutation(
        table="clients",
        operation=Operation.INSERT,
        rows=rows,
    )

    assert_frame_equal(mutation.rows, expected)
