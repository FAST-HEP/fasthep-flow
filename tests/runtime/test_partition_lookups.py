from __future__ import annotations

from typing import Any

import pytest

from hepflow.runtime import engine
from hepflow.runtime.context import ComponentContext
from hepflow.runtime.provenance import recorder

# ctx -> (dataset name, partition id, partition index, partition key)
# The dataset name falls back to partition["dataset"]; the id is partition["id"] only; the index
# is the number after the last "_" of partition["part"]; the key is partition["id"] or ["part"].
CASES: list[tuple[str, dict[str, Any] | None, tuple[Any, Any, Any, Any]]] = [
    ("no context", None, (None, None, None, None)),
    ("empty context", {}, (None, None, None, None)),
    (
        "full partition",
        {
            "dataset_name": "mc",
            "partition": {"id": "mc_2", "part": "0_2", "dataset": "other"},
        },
        ("mc", "mc_2", 2, "mc_2"),
    ),
    (
        "dataset only in the partition",
        {"partition": {"id": "p", "part": "x_1", "dataset": "inner"}},
        ("inner", "p", 1, "p"),
    ),
    ("id without part", {"partition": {"id": "p1"}}, (None, "p1", None, "p1")),
    ("part without id", {"partition": {"part": "0_3"}}, (None, None, 3, "0_3")),
    (
        "part that is not numbered",
        {"partition": {"id": "p", "part": "whole"}},
        (None, "p", None, "p"),
    ),
    (
        "empty id falls back to part",
        {"partition": {"id": "", "part": "a_1"}},
        (None, "", 1, "a_1"),
    ),
    (
        "partition is None",
        {"partition": None, "dataset_name": "d"},
        ("d", None, None, None),
    ),
]


@pytest.mark.parametrize(("name", "ctx", "expected"), CASES, ids=[c[0] for c in CASES])
def test_the_partition_lookups_of_a_context(
    name: str, ctx: dict[str, Any] | None, expected: tuple[Any, Any, Any, Any]
) -> None:
    partition = None if ctx is None else ctx.get("partition")
    component = ComponentContext(dict(ctx or {})).partition_id
    assert (
        engine._ctx_dataset_name(ctx),
        engine._ctx_partition_id(ctx),
        engine._ctx_partition_index(ctx),
        recorder._partition_id(partition),
    ) == expected
    assert component == expected[3]
