from __future__ import annotations

from typing import Any

import yaml
from tests.inline_variation_helpers import (
    inline_plan,
    input_node,
    registry_with_collection_ops,
    scale,
    write_inline_export_workflow,
)

from hepflow.api import compile_workflow_file


def test_inline_variation_applies_to_marks_cloned_branch(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    workflow_path = write_inline_export_workflow(
        tmp_path,
        registry_with_collection_ops(toy_registry),
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "applies_to": "mc",
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
                "export": {"b_pt_up": "b_pt"},
            }
        ],
    )

    compile_workflow_file(workflow_path, outdir=tmp_path / "build")
    plan_doc = yaml.safe_load(
        (tmp_path / "build" / "compile" / "plan.yaml").read_text(encoding="utf-8")
    )
    cloned_nodes = [
        node
        for node in plan_doc["nodes"]
        if isinstance(node.get("meta"), dict) and node["meta"].get("variation_of")
    ]

    assert cloned_nodes
    assert {
        tuple(node["meta"].get("applies_to", {}).get("eventtypes") or [])
        for node in cloned_nodes
    } == {("mc",)}


def test_inline_variation_intersects_original_dataset_applicability(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [scale("A", source="pt", output="a_pt"), scale("B", source="a_pt")],
        fields=["pt"],
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "applies_to": {"eventtypes": ["mc"], "datasets": ["dy", "wjets"]},
            }
        ],
        stage_updates={"B": {"applies_to": {"datasets": ["dy", "ttbar"]}}},
    )

    assert plan.get_node("stage.B@up").meta["applies_to"] == {
        "eventtypes": ["mc"],
        "datasets": ["dy"],
    }


def test_inline_variation_omits_clone_for_empty_applicability_intersection(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [scale("A", source="pt", output="a_pt"), scale("B", source="a_pt")],
        fields=["pt"],
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "applies_to": {"eventtypes": ["mc"]},
            }
        ],
        stage_updates={"B": {"applies_to": {"eventtype": "data"}}},
    )

    assert "stage.B@up" not in plan.node_index


def test_inline_variation_downstream_clone_keeps_narrower_original_applicability(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="b_pt"),
            scale("C", source="b_pt", output="c_pt"),
        ],
        fields=["pt"],
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "applies_to": {"eventtypes": ["mc"]},
            }
        ],
        stage_updates={
            "C": {"applies_to": {"eventtypes": ["mc"], "datasets": ["dy"]}},
        },
    )

    assert {"stage.B@up", "stage.C@up"} <= set(plan.node_index)
    assert plan.get_node("stage.B@up").meta["applies_to"] == {"eventtypes": ["mc"]}
    assert plan.get_node("stage.C@up").meta["applies_to"] == {
        "eventtypes": ["mc"],
        "datasets": ["dy"],
    }


def test_inline_variation_passes_through_node_with_empty_applicability(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="b_pt"),
            scale("DataOnly", source="b_pt", output="data_pt"),
            scale("C", source="b_pt", output="c_pt"),
        ],
        fields=["pt"],
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "applies_to": {"eventtypes": ["mc"]},
            }
        ],
        stage_updates={"DataOnly": {"applies_to": {"eventtype": "data"}}},
    )

    assert "stage.DataOnly@up" not in plan.node_index
    assert {"stage.B@up", "stage.C@up"} <= set(plan.node_index)
    assert input_node(plan, "stage.C@up") == "stage.B@up"


def test_authored_inline_variation_does_not_broaden_anchor_applicability(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    workflow_path = write_inline_export_workflow(
        tmp_path,
        registry_with_collection_ops(toy_registry),
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "applies_to": "mc",
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
                "export": {"b_pt_up": "b_pt"},
            }
        ],
        anchor_applies_to={"eventtype": "data"},
        datasets=[{"name": "data", "files": ["data.root"], "eventtype": "data"}],
    )

    compile_workflow_file(workflow_path, outdir=tmp_path / "build")
    plan_doc = yaml.safe_load(
        (tmp_path / "build" / "compile" / "plan.yaml").read_text(encoding="utf-8")
    )

    assert all("@up" not in node["id"] for node in plan_doc["nodes"])
