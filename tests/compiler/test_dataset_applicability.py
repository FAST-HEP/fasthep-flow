from __future__ import annotations

from typing import Any

import pytest
from tests.builders import modified_stage

from hepflow.compiler.normalize import normalize_workflow
from hepflow.model.applicability import (
    applicability_is_empty,
    intersect_applicability,
)


@pytest.mark.parametrize("eventtype", ["data", "mc"])
def test_stage_applies_to_eventtype_normalizes(
    toy_workflow: dict[str, Any],
    eventtype: str,
) -> None:
    workflow = modified_stage(toy_workflow, applies_to={"eventtype": eventtype})

    normalized = normalize_workflow(workflow)

    assert normalized["analysis"]["stages"][0]["applies_to"] == {"eventtype": eventtype}


@pytest.mark.parametrize(
    ("applies_to", "match"),
    [
        ({"eventtype": "signal"}, "only supports"),
        ({"eventtypes": ["mc"]}, "only supports eventtype"),
        ("mc", "must be a mapping"),
    ],
)
def test_stage_applies_to_rejects_unsupported_shapes(
    toy_workflow: dict[str, Any],
    applies_to: Any,
    match: str,
) -> None:
    workflow = modified_stage(toy_workflow, applies_to=applies_to)

    with pytest.raises(ValueError, match=match):
        normalize_workflow(workflow)


def test_applicability_intersection_unrestricted_with_mc() -> None:
    assert intersect_applicability(
        None,
        {"eventtypes": ["mc"], "datasets": []},
    ) == {"eventtypes": ["mc"]}


def test_applicability_intersection_mc_with_mc() -> None:
    assert intersect_applicability(
        {"eventtype": "mc"},
        {"eventtypes": ["mc"]},
    ) == {"eventtypes": ["mc"]}


def test_applicability_intersection_data_with_mc_is_empty() -> None:
    result = intersect_applicability(
        {"eventtype": "data"},
        {"eventtypes": ["mc"]},
    )

    assert applicability_is_empty(result)


def test_applicability_intersection_datasets() -> None:
    assert intersect_applicability(
        {"datasets": ["ttbar", "dy"]},
        {"datasets": ["dy", "wjets"]},
    ) == {"datasets": ["dy"]}


def test_applicability_intersection_eventtype_and_dataset_combination() -> None:
    assert intersect_applicability(
        {"eventtype": "mc", "datasets": ["ttbar", "dy"]},
        {"eventtypes": ["mc"], "datasets": ["dy"]},
    ) == {"eventtypes": ["mc"], "datasets": ["dy"]}
