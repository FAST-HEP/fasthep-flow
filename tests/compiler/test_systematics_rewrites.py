"""Characterisation of the rewrites a variation applies, and of the matrix template walk.

``expand_systematics`` applies dataset replacements, then field replacements, then weight
multipliers. The ``variation.rewrites`` record lists each kind in the order the stages and params
are walked.
"""

from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from hepflow.compiler.hooks.expand_mapping_matrix import expand_mapping_matrix
from hepflow.compiler.hooks.model import ParamCompileHookContext
from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.systematics import expand_systematics


def _normalized() -> dict[str, Any]:
    return {
        "systematics": {
            "include_nominal": True,
            "variations": [
                {
                    "name": "all",
                    "group": "g",
                    "direction": "up",
                    "weight": {"multiply": ["w1", " w2 "]},
                    "replace": {"A": "A_up", "B": "B_up"},
                    "datasets": {"replace": {"d1": "d1_alt"}},
                }
            ],
        },
        "data": {
            "datasets": [
                {"name": "d1", "files": ["a"]},
                {"name": "d1_alt", "files": ["b"]},
                {"name": "d2", "files": ["c"]},
            ]
        },
        "analysis": {
            "stages": [
                {
                    "id": "s1",
                    "params": {
                        "weight_expr": "A*w",
                        "selection": ["A>1", "B<2", "C"],
                        "variables": [{"expr": "A+B"}, {"expr": "C"}, "x"],
                        "axes": [{"source": "A"}, {"source": "Z"}],
                        "source": "B",
                    },
                },
                {"id": "s2", "params": {"selection": "A>0"}},
                "junk",
                {"id": "s3", "params": {"weight_expr": None}},
            ]
        },
    }


def _rewrite(stage: str, original: str, rewritten: str, **used: str) -> dict[str, Any]:
    return {
        "stage": stage,
        "original": original,
        "rewritten": rewritten,
        "replacements": used,
    }


def test_all_three_rewrite_kinds_apply_in_order_and_are_recorded() -> None:
    normalized = _normalized()
    original = deepcopy(normalized)

    nominal, variation = expand_systematics(normalized)

    assert normalized == original
    assert nominal.workflow["variation"] == {"name": "nominal", "is_nominal": True}
    assert "rewrites" not in nominal.workflow["variation"]
    workflow = variation.workflow
    assert workflow["data"]["datasets"] == [
        {
            "name": "d1",
            "files": ["b"],
            "group": "d1",
            "meta": {
                "systematic_replacement": {
                    "nominal_dataset": "d1",
                    "replacement_dataset": "d1_alt",
                }
            },
        },
        {"name": "d2", "files": ["c"]},
    ]
    assert workflow["analysis"]["stages"] == [
        {
            "id": "s1",
            "params": {
                "weight_expr": "(A_up*w) * (w1) * (w2)",
                "selection": ["A_up>1", "B_up<2", "C"],
                "variables": [{"expr": "A_up+B_up"}, {"expr": "C"}, "x"],
                "axes": [{"source": "A_up"}, {"source": "Z"}],
                "source": "B_up",
            },
        },
        {"id": "s2", "params": {"selection": "A_up>0"}},
        "junk",
        {"id": "s3", "params": {"weight_expr": None}},
    ]
    assert workflow["variation"]["rewrites"] == {
        "datasets": [{"dataset": "d1", "replacement": "d1_alt"}],
        "fields": [
            _rewrite("s1", "A*w", "A_up*w", A="A_up"),
            _rewrite("s1", "A>1", "A_up>1", A="A_up"),
            _rewrite("s1", "B<2", "B_up<2", B="B_up"),
            _rewrite("s1", "A+B", "A_up+B_up", A="A_up", B="B_up"),
            _rewrite("s1", "A", "A_up", A="A_up"),
            _rewrite("s1", "B", "B_up", B="B_up"),
            _rewrite("s2", "A>0", "A_up>0", A="A_up"),
        ],
        "weight_expr": [
            {
                "stage": "s1",
                "original": "A_up*w",
                "rewritten": "(A_up*w) * (w1) * (w2)",
                "multipliers": ["w1", "w2"],
            }
        ],
    }


@pytest.mark.parametrize("stages", [None, []], ids=["missing", "empty"])
def test_no_stages_means_no_stage_rewrites(stages: Any) -> None:
    normalized = _normalized()
    normalized["analysis"] = {"stages": stages}

    variation = expand_systematics(normalized)[1].workflow

    assert variation["analysis"] == {"stages": stages}
    assert "fields" not in variation["variation"].get("rewrites", {})
    assert "weight_expr" not in variation["variation"].get("rewrites", {})


def test_a_variation_without_rewrites_records_none() -> None:
    normalized = _normalized()
    normalized["systematics"]["variations"] = [{"name": "plain", "direction": "up"}]

    variation = expand_systematics(normalized)[1].workflow["variation"]

    assert variation == {"name": "plain", "is_nominal": False, "direction": "up"}


def test_a_replacement_dataset_that_does_not_exist_is_an_error() -> None:
    normalized = _normalized()
    normalized["systematics"]["variations"][0]["datasets"] = {"replace": {"d1": "nope"}}

    with pytest.raises(ValueError, match="replacement dataset was not found"):
        expand_systematics(normalized)


def test_matrix_templates_in_a_variation_keep_whole_value_objects(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = {
        **toy_workflow,
        "systematics": {
            "variations": [
                {
                    "name": "scale_{factor}",
                    "matrix": {"factor": [1, 2]},
                    "metadata": {"whole": "{factor}", "part": "x_{factor}"},
                }
            ]
        },
    }

    variations = normalize_workflow(workflow)["systematics"]["variations"]

    assert [v["name"] for v in variations] == ["scale_1", "scale_2"]
    assert variations[1]["metadata"] == {"whole": 2, "part": "x_2"}
    assert variations[1]["matrix_values"] == {"factor": 2}
    assert variations[1]["matrix_origin"] == {"axes": {"factor": [1, 2]}}


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        (
            {"name": "x_{missing}", "matrix": {"i": ["a"]}},
            "list entry 1 template references unknown matrix axis 'missing'",
        ),
        (
            {"name": "x_{i!r}", "matrix": {"i": ["a"]}},
            "list entry 1 template reference 'i' must not use format specs",
        ),
        (
            {"name": "x_{0}", "matrix": {"i": ["a"]}},
            "list entry 1 template reference '0' must be a matrix axis name",
        ),
    ],
)
def test_hook_list_templates_are_validated(entry: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        expand_mapping_matrix(
            value=[{"name": "plain"}, entry],
            options={},
            context=ParamCompileHookContext(),
        )


def test_hook_list_templates_reach_nested_values_and_keys() -> None:
    result = expand_mapping_matrix(
        value=[
            {
                "name": "n_{i}",
                "nested": {"k_{i}": ["v_{i}", 3]},
                "matrix": {"i": ["a", "b"]},
            }
        ],
        options={},
        context=ParamCompileHookContext(),
    )

    assert result.value == [
        {"name": "n_a", "nested": {"k_a": ["v_a", 3]}},
        {"name": "n_b", "nested": {"k_b": ["v_b", 3]}},
    ]
