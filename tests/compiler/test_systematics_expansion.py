from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest
from tests.systematics_helpers import workflow_with_dataset_replacement

from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.systematics import expand_systematics
from hepflow.runtime.config import default_run_outdir_for_plan


def test_no_systematics_expands_to_one_nominal_workflow(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = normalize_workflow(toy_workflow)

    expanded = expand_systematics(normalized)

    assert len(expanded) == 1
    assert expanded[0].variation.to_dict() == {"name": "nominal", "is_nominal": True}
    assert expanded[0].workflow["variation"] == {
        "name": "nominal",
        "is_nominal": True,
    }


def test_default_run_outdir_for_plan_handles_compile_layout() -> None:
    assert default_run_outdir_for_plan(Path("build/compile/plan.yaml")) == Path("build")
    assert default_run_outdir_for_plan(Path("build/compile/nominal/plan.yaml")) == Path(
        "build"
    )
    assert default_run_outdir_for_plan(Path("build/compile/foo_up/plan.yaml")) == Path(
        "build"
    )
    assert default_run_outdir_for_plan(Path("other/path/plan.yaml")) == Path(
        "other/path"
    )


def test_include_nominal_expands_nominal_plus_variations(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = _normalized_with_systematics(
        toy_workflow,
        include_nominal=True,
        variations=[{"name": "trigger_eff_up", "group": "trigger", "direction": "up"}],
    )

    expanded = expand_systematics(normalized)

    assert [item.variation.name for item in expanded] == ["nominal", "trigger_eff_up"]
    assert [item.variation.is_nominal for item in expanded] == [True, False]


def test_include_nominal_false_expands_variations_only(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = _normalized_with_systematics(
        toy_workflow,
        include_nominal=False,
        variations=[
            {"name": "trigger_eff_up"},
            {"name": "trigger_eff_down"},
        ],
    )

    expanded = expand_systematics(normalized)

    assert [item.variation.name for item in expanded] == [
        "trigger_eff_up",
        "trigger_eff_down",
    ]


def test_expanded_workflows_do_not_mutate_original(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = _normalized_with_systematics(
        toy_workflow,
        include_nominal=True,
        variations=[{"name": "trigger_eff_up"}],
    )
    before = deepcopy(normalized)

    expanded = expand_systematics(normalized)
    expanded[0].workflow["analysis"]["stages"].append({"id": "extra"})

    assert normalized == before
    assert "variation" not in normalized


def test_variation_metadata_attached_to_expanded_workflow(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = _normalized_with_systematics(
        toy_workflow,
        include_nominal=False,
        variations=[
            {
                "name": "ttbar_pdf_up",
                "group": "pdf",
                "direction": "up",
                "applies_to": {"datasets": ["ttbar"]},
                "requires": ["stage.PDFWeights"],
                "weight": {"multiply": ["ttbar_pdf_weight_up"]},
                "replace": {},
                "datasets": {},
            }
        ],
    )

    expanded = expand_systematics(normalized)

    assert expanded[0].workflow["variation"] == {
        "name": "ttbar_pdf_up",
        "group": "pdf",
        "direction": "up",
        "is_nominal": False,
        "applies_to": {"eventtypes": [], "datasets": ["ttbar"]},
        "requires": ["stage.PDFWeights"],
        "weight": {"multiply": ["ttbar_pdf_weight_up"]},
        "replace": {},
        "datasets": {},
    }


def test_dataset_replacement_substitutes_existing_dataset(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = normalize_workflow(workflow_with_dataset_replacement(toy_workflow))

    variation = expand_systematics(normalized)[1]
    datasets = variation.workflow["data"]["datasets"]

    assert datasets == [
        {
            "name": "ttbar",
            "files": ["ttbar_hdamp_up.root"],
            "nevents": "4",
            "eventtype": "mc",
            "group": "ttbar",
            "meta": {
                "systematic_replacement": {
                    "nominal_dataset": "ttbar",
                    "replacement_dataset": "ttbar_hdamp_up",
                }
            },
        },
        {
            "name": "wjets",
            "files": ["wjets.root"],
            "nevents": "3",
            "eventtype": "mc",
            "group": "wjets",
            "meta": {},
        },
    ]


def test_dataset_replacement_missing_dataset_raises_clear_error(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = workflow_with_dataset_replacement(toy_workflow)
    workflow["systematics"]["variations"][0]["datasets"]["replace"] = {
        "ttbar": "missing_dataset"
    }
    normalized = normalize_workflow(workflow)

    with pytest.raises(
        ValueError,
        match=(
            "Systematic variation 'ttbar_hdamp_up' replaces dataset 'ttbar' "
            "with 'missing_dataset'"
        ),
    ):
        expand_systematics(normalized)


def test_nominal_workflow_dataset_replacement_is_unchanged(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = normalize_workflow(workflow_with_dataset_replacement(toy_workflow))

    nominal = expand_systematics(normalized)[0]

    assert [dataset["name"] for dataset in nominal.workflow["data"]["datasets"]] == [
        "ttbar",
        "ttbar_hdamp_up",
        "wjets",
    ]
    assert nominal.workflow["data"]["datasets"][0]["files"] == ["ttbar.root"]


def test_dataset_replacement_only_affects_requested_dataset(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = normalize_workflow(workflow_with_dataset_replacement(toy_workflow))

    variation = expand_systematics(normalized)[1]
    datasets_by_name = {
        dataset["name"]: dataset for dataset in variation.workflow["data"]["datasets"]
    }

    assert datasets_by_name["ttbar"]["files"] == ["ttbar_hdamp_up.root"]
    assert datasets_by_name["wjets"]["files"] == ["wjets.root"]


def test_dataset_replacement_keeps_logical_dataset_name(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = normalize_workflow(workflow_with_dataset_replacement(toy_workflow))

    variation = expand_systematics(normalized)[1]

    assert [dataset["name"] for dataset in variation.workflow["data"]["datasets"]] == [
        "ttbar",
        "wjets",
    ]


def test_dataset_replacement_metadata_is_recorded(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = normalize_workflow(workflow_with_dataset_replacement(toy_workflow))

    variation = expand_systematics(normalized)[1]

    assert variation.workflow["variation"]["datasets"] == {
        "replace": {"ttbar": "ttbar_hdamp_up"}
    }
    assert variation.workflow["variation"]["rewrites"]["datasets"] == [
        {"dataset": "ttbar", "replacement": "ttbar_hdamp_up"}
    ]


def test_dataset_replacement_removes_replacement_only_dataset(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = normalize_workflow(workflow_with_dataset_replacement(toy_workflow))

    variation = expand_systematics(normalized)[1]

    assert "ttbar_hdamp_up" not in {
        dataset["name"] for dataset in variation.workflow["data"]["datasets"]
    }


def test_expanded_workflows_preserve_normalized_sections(
    toy_workflow: dict[str, Any],
) -> None:
    normalized = _normalized_with_systematics(
        toy_workflow,
        include_nominal=False,
        variations=[{"name": "trigger_eff_up"}],
    )
    normalized["provenance"] = {"registry_layers": []}
    normalized["execution_hooks"] = [{"kind": "toy.hook", "events": ["run_end"]}]
    normalized["styles"] = {"plain": {"color": "black"}}
    normalized["observers"] = [{"kind": "toy.observer", "at": ["stage.Scale"]}]
    normalized["products"] = [{"id": "product"}]

    expanded = expand_systematics(normalized)
    workflow = expanded[0].workflow

    for key in [
        "registry",
        "provenance",
        "execution",
        "execution_hooks",
        "data",
        "sources",
        "analysis",
        "styles",
        "observers",
        "products",
    ]:
        assert workflow[key] == normalized[key]


def _normalized_with_systematics(
    toy_workflow: dict[str, Any],
    *,
    include_nominal: bool,
    variations: list[dict[str, Any]],
) -> dict[str, Any]:
    workflow = {
        **toy_workflow,
        "systematics": {
            "include_nominal": include_nominal,
            "variations": variations,
        },
    }
    return normalize_workflow(workflow)
