from __future__ import annotations

from copy import deepcopy
from typing import Any

from tests.builders import modified_stage


def workflow_with_systematics(
    toy_workflow: dict[str, Any],
    *,
    include_nominal: bool = True,
    multipliers: list[str] | None = None,
) -> dict[str, Any]:
    return {
        **toy_workflow,
        "systematics": {
            "include_nominal": include_nominal,
            "variations": [
                {
                    "name": "trigger_eff_up",
                    "group": "trigger_eff",
                    "direction": "up",
                    "applies_to": "mc",
                    "requires": ["stage.TriggerEfficiencyWeights"],
                    "weight": {"multiply": multipliers or "TriggerEffWeight_up"},
                }
            ],
        },
    }


def workflow_with_weight_expr(toy_workflow: dict[str, Any]) -> dict[str, Any]:
    return modified_stage(toy_workflow, params={"weight_expr": "EventWeight"})


def workflow_with_field_replacements(toy_workflow: dict[str, Any]) -> dict[str, Any]:
    return {
        **toy_workflow,
        "systematics": {
            "include_nominal": True,
            "variations": [
                {
                    "name": "jes_up",
                    "group": "jes",
                    "direction": "up",
                    "replace": {
                        "Jet_Pt": "Jet_Pt_JESUp",
                        "Jet_Eta": "Jet_Eta_JESUp",
                    },
                }
            ],
        },
    }


def workflow_with_field_params(toy_workflow: dict[str, Any]) -> dict[str, Any]:
    workflow = deepcopy(toy_workflow)
    workflow["analysis"]["stages"][0]["params"].update(
        {
            "source": "Jet_Pt",
            "variables": [
                {"name": "pt_pass", "expr": "Jet_Pt > 30"},
                {"name": "raw_pass", "expr": "Jet_PtRaw > 30"},
            ],
            "weight_expr": "Jet_Pt * EventWeight",
            "selection": [
                "Jet_Pt > 30",
                "abs(Jet_Eta) < 2.4",
                "Jet_PtRaw > 30",
            ],
            "axes": [
                {"name": "eta", "source": "Jet_Eta"},
                {"name": "raw_pt", "source": "Jet_PtRaw"},
            ],
            "label": "Jet_Pt",
            "out": "Jet_Pt",
        }
    )
    return workflow


def workflow_with_dataset_replacement(toy_workflow: dict[str, Any]) -> dict[str, Any]:
    workflow = deepcopy(toy_workflow)
    workflow["data"] = {
        "datasets": [
            {"name": "ttbar", "files": ["ttbar.root"], "nevents": 4},
            {
                "name": "ttbar_hdamp_up",
                "files": ["ttbar_hdamp_up.root"],
                "nevents": 4,
            },
            {"name": "wjets", "files": ["wjets.root"], "nevents": 3},
        ]
    }
    workflow["systematics"] = {
        "include_nominal": True,
        "variations": [
            {
                "name": "ttbar_hdamp_up",
                "group": "hdamp",
                "direction": "up",
                "applies_to": {"datasets": ["ttbar"]},
                "datasets": {"replace": {"ttbar": "ttbar_hdamp_up"}},
            }
        ],
    }
    return workflow
