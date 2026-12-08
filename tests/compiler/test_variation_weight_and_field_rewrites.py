from __future__ import annotations

from copy import deepcopy
from typing import Any

from tests.systematics_helpers import (
    workflow_with_field_params,
    workflow_with_field_replacements,
    workflow_with_systematics,
    workflow_with_weight_expr,
)

from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.systematics import expand_systematics


def test_nominal_workflow_weight_expr_is_unchanged(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = workflow_with_systematics(workflow_with_weight_expr(toy_workflow))
    normalized = normalize_workflow(workflow)

    nominal = expand_systematics(normalized)[0]

    assert nominal.variation.name == "nominal"
    assert nominal.workflow["analysis"]["stages"][0]["params"]["weight_expr"] == (
        "EventWeight"
    )


def test_single_weight_multiplier_rewrites_stage_weight_expr(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = workflow_with_systematics(workflow_with_weight_expr(toy_workflow))
    normalized = normalize_workflow(workflow)

    variation = expand_systematics(normalized)[1]

    assert variation.workflow["analysis"]["stages"][0]["params"]["weight_expr"] == (
        "(EventWeight) * (TriggerEffWeight_up)"
    )
    assert variation.workflow["variation"]["rewrites"]["weight_expr"] == [
        {
            "stage": "Scale",
            "original": "EventWeight",
            "rewritten": "(EventWeight) * (TriggerEffWeight_up)",
            "multipliers": ["TriggerEffWeight_up"],
        }
    ]


def test_multiple_weight_multipliers_rewrite_stage_weight_expr(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = workflow_with_systematics(
        workflow_with_weight_expr(toy_workflow),
        multipliers=["TriggerEffWeight_up", "ScaleFactor_up"],
    )
    normalized = normalize_workflow(workflow)

    variation = expand_systematics(normalized)[1]

    assert variation.workflow["analysis"]["stages"][0]["params"]["weight_expr"] == (
        "(EventWeight) * (TriggerEffWeight_up) * (ScaleFactor_up)"
    )


def test_stages_without_weight_expr_are_not_weighted(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = normalize_workflow(workflow_with_systematics(toy_workflow))

    variation = expand_systematics(normalized)[1]

    params = variation.workflow["analysis"]["stages"][0]["params"]
    assert "weight_expr" not in params
    assert "rewrites" not in variation.workflow["variation"]


def test_weight_rewrite_only_updates_analysis_stages(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = workflow_with_systematics(workflow_with_weight_expr(toy_workflow))
    workflow["observers"] = [
        {
            "kind": "toy.observer",
            "at": ["stage.Scale"],
            "params": {"weight_expr": "ObserverWeight"},
        }
    ]
    normalized = normalize_workflow(workflow)

    variation = expand_systematics(normalized)[1]

    assert variation.workflow["analysis"]["stages"][0]["params"]["weight_expr"] == (
        "(EventWeight) * (TriggerEffWeight_up)"
    )
    assert variation.workflow["observers"][0]["params"]["weight_expr"] == (
        "ObserverWeight"
    )


def test_field_replacement_rewrites_exact_sources(toy_workflow: dict[str, Any]) -> None:
    workflow = workflow_with_field_replacements(
        workflow_with_field_params(toy_workflow)
    )
    normalized = normalize_workflow(workflow)

    variation = expand_systematics(normalized)[1]
    params = variation.workflow["analysis"]["stages"][0]["params"]

    assert params["source"] == "Jet_Pt_JESUp"
    assert params["axes"][0]["source"] == "Jet_Eta_JESUp"


def test_field_replacement_rewrites_expressions(toy_workflow: dict[str, Any]) -> None:
    workflow = workflow_with_field_replacements(
        workflow_with_field_params(toy_workflow)
    )
    normalized = normalize_workflow(workflow)

    variation = expand_systematics(normalized)[1]
    params = variation.workflow["analysis"]["stages"][0]["params"]

    assert params["variables"][0]["expr"] == "Jet_Pt_JESUp > 30"
    assert params["weight_expr"] == "Jet_Pt_JESUp * EventWeight"
    assert {
        "stage": "Scale",
        "original": "Jet_Pt > 30",
        "rewritten": "Jet_Pt_JESUp > 30",
        "replacements": {"Jet_Pt": "Jet_Pt_JESUp"},
    } in variation.workflow["variation"]["rewrites"]["fields"]


def test_field_replacement_avoids_longer_variable_names(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = workflow_with_field_replacements(
        workflow_with_field_params(toy_workflow)
    )
    normalized = normalize_workflow(workflow)

    variation = expand_systematics(normalized)[1]
    params = variation.workflow["analysis"]["stages"][0]["params"]

    assert params["variables"][1]["expr"] == "Jet_PtRaw > 30"


def test_field_replacement_rewrites_selection_list(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = workflow_with_field_replacements(
        workflow_with_field_params(toy_workflow)
    )
    normalized = normalize_workflow(workflow)

    variation = expand_systematics(normalized)[1]
    params = variation.workflow["analysis"]["stages"][0]["params"]

    assert params["selection"] == [
        "Jet_Pt_JESUp > 30",
        "abs(Jet_Eta_JESUp) < 2.4",
        "Jet_PtRaw > 30",
    ]


def test_field_replacement_leaves_labels_ids_and_paths_unchanged(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = workflow_with_field_replacements(
        workflow_with_field_params(toy_workflow)
    )
    normalized = normalize_workflow(workflow)

    variation = expand_systematics(normalized)[1]
    stage = variation.workflow["analysis"]["stages"][0]
    params = stage["params"]

    assert stage["id"] == "Scale"
    assert stage["op"] == "toy.scale"
    assert stage["write"][0]["path"] == "output.json"
    assert params["label"] == "Jet_Pt"
    assert params["out"] == "Jet_Pt"


def test_field_replacement_does_not_mutate_original_workflow(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = normalize_workflow(
        workflow_with_field_replacements(workflow_with_field_params(toy_workflow))
    )
    before = deepcopy(normalized)

    expand_systematics(normalized)

    assert normalized == before


def test_nominal_workflow_field_params_are_unchanged(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = workflow_with_field_replacements(
        workflow_with_field_params(toy_workflow)
    )
    normalized = normalize_workflow(workflow)

    nominal = expand_systematics(normalized)[0]
    params = nominal.workflow["analysis"]["stages"][0]["params"]

    assert params["source"] == "Jet_Pt"
    assert params["variables"][0]["expr"] == "Jet_Pt > 30"
    assert "rewrites" not in nominal.workflow["variation"]
