"""Field sets of workflow files: the public entry over ``compiler.field_sets``.

The public names of the feature live here (the result types are re-exported), so a sibling does not import
``hepflow.compiler``. Kept out of ``hepflow.api``, which is over its size budget; it compiles in memory only.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

from hepflow.api import normalise_workflow_file
from hepflow.compiler.field_sets import (
    FieldSetReport,
    Finding,
    StageFields,
    UnmatchedHandoffError,
    compare_stage_fields,
    describe_stage_fields,
)
from hepflow.compiler.plan import build_plan_from_normalized

__all__ = [
    "FieldSetReport",
    "Finding",
    "StageFields",
    "UnmatchedHandoffError",
    "compare_workflow_fields",
    "describe_workflow_fields",
]


def describe_workflow_fields(
    workflow_path: str | Path, *, dataset: str | None = None
) -> StageFields:
    """The fields a workflow reads per source and writes per writer; nothing is written or run.

    ``dataset`` restricts the sets to one dataset (nodes can apply to some datasets only); by
    default they are the union over the datasets of the workflow.
    """
    normalized = normalise_workflow_file(workflow_path, outdir=".", write=False)
    _graph, plan = build_plan_from_normalized(normalized)
    return describe_stage_fields(plan, workflow=str(workflow_path), dataset=dataset)


def compare_workflow_fields(
    producer: str | Path,
    consumers: Iterable[str | Path],
    *,
    dataset: str | None = None,
) -> FieldSetReport:
    """Missing, unused, passed-through, derived and unknown fields of a producer and its consumers.

    With ``dataset`` every workflow is restricted to the dataset of that name.
    """
    return compare_stage_fields(
        describe_workflow_fields(producer, dataset=dataset),
        [describe_workflow_fields(path, dataset=dataset) for path in consumers],
    )
