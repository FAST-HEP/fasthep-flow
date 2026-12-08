from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest
from tests.builders import plan_from, scale_doc, stage_doc

from hepflow.compiler.lower_graph import lower_workflow_to_graph
from hepflow.compiler.normalize import normalize_workflow
from hepflow.model.plan_applicability import active_plan_nodes_for_dataset
from hepflow.runtime.engine import build_partition_context, execute_plan_partition


def test_active_plan_nodes_omit_mc_only_nodes_for_data(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = _applicability_workflow(toy_workflow)
    plan = plan_from(workflow)

    data_nodes = [
        node.id
        for node in active_plan_nodes_for_dataset(
            plan,
            dataset={"name": "data", "eventtype": "data"},
        )
    ]
    mc_nodes = [
        node.id
        for node in active_plan_nodes_for_dataset(
            plan,
            dataset={"name": "ttbar", "eventtype": "mc"},
        )
    ]

    assert data_nodes == ["read.events", "stage.Common", "stage.Final"]
    assert mc_nodes == [
        "read.events",
        "stage.Common",
        "stage.MCOnly",
        "stage.Final",
    ]


def test_runtime_skips_mc_only_linear_stage_for_data(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = _applicability_workflow(toy_workflow)
    plan = plan_from(workflow)
    data_partition = next(
        partition for partition in plan.partitions if partition.dataset == "data"
    )
    mc_partition = next(
        partition for partition in plan.partitions if partition.dataset == "ttbar"
    )

    data_store = execute_plan_partition(
        plan,
        ctx=build_partition_context(
            plan,
            base_ctx=plan.context,
            partition=data_partition,
        ),
    )
    mc_store = execute_plan_partition(
        plan,
        ctx=build_partition_context(
            plan,
            base_ctx=plan.context,
            partition=mc_partition,
        ),
    )

    assert ("stage.MCOnly", "stream") not in data_store
    assert ("stage.MCOnly", "stream") in mc_store
    assert data_store[("stage.Final", "stream")]["final_pt"] == [24, 36, 42, 56]
    assert mc_store[("stage.Final", "stream")]["final_pt"] == [24, 36, 42, 56]


def test_active_plan_nodes_omit_data_only_nodes_for_mc(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = _data_only_workflow(toy_workflow)
    plan = plan_from(workflow)

    data_nodes = [
        node.id
        for node in active_plan_nodes_for_dataset(
            plan,
            dataset={"name": "data", "eventtype": "data"},
        )
    ]
    mc_nodes = [
        node.id
        for node in active_plan_nodes_for_dataset(
            plan,
            dataset={"name": "ttbar", "eventtype": "mc"},
        )
    ]

    assert data_nodes == [
        "read.events",
        "stage.Common",
        "stage.DataOnly",
        "stage.Final",
    ]
    assert mc_nodes == ["read.events", "stage.Common", "stage.Final"]


def test_data_flow_routes_mc_only_branches_only_to_mc_datasets(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = deepcopy(toy_workflow)
    workflow["data"] = {
        "datasets": [
            {"name": "data", "eventtype": "data", "files": ["data.root"]},
            {"name": "ttbar", "eventtype": "mc", "files": ["ttbar.root"]},
        ]
    }
    workflow["analysis"]["stages"] = [
        scale_doc("MuonPt", source="Muon_Px", output="Muon_Pt"),
        stage_doc(
            "MCLeptonPt",
            "toy.scale",
            {"source": "MCLepton_Px", "output": "MCLepton_Pt"},
            applies_to={"eventtype": "mc"},
        ),
    ]

    plan = plan_from(workflow)
    source = plan.get_node("read.events")

    assert source.params["branches_by_dataset"] == {
        "data": ["Muon_Px"],
        "ttbar": ["MCLepton_Px", "Muon_Px"],
    }
    assert "branches" not in source.params


def test_unsupported_applicability_bypass_raises_clear_error(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = deepcopy(toy_workflow)
    workflow["data"] = {
        "datasets": [
            {"name": "data", "eventtype": "data", "files": ["data.root"]},
            {"name": "ttbar", "eventtype": "mc", "files": ["ttbar.root"]},
        ]
    }
    workflow["analysis"]["stages"] = [
        stage_doc(
            "MCOnlyHist",
            "hep.hist",
            {
                "name": "mc_only",
                "axes": [
                    {
                        "name": "x",
                        "source": "pt",
                        "bins": {"n": 10, "low": 0, "high": 100},
                    }
                ],
            },
            applies_to={"eventtype": "mc"},
        ),
        stage_doc(
            "Render",
            "hep.render.histogram",
            {"style": {"op": "hep.render.histogram"}},
            from_=[{"node": "MCOnlyHist", "port": "hist"}],
        ),
    ]

    with pytest.raises(ValueError, match="output is not an event_stream"):
        plan_from(workflow)


def test_run_end_sink_can_consume_data_and_mc_specific_products(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = deepcopy(toy_workflow)
    workflow["registry"]["sinks"]["hep.render.comparison"] = {
        "spec": "tests.toy_components.sinks:TOY_COMPARISON_SINK_SPEC",
        "impl": "tests.toy_components.sinks:run_toy_write",
    }
    workflow["data"] = {
        "datasets": [
            {"name": "data", "eventtype": "data", "files": ["data.root"]},
            {"name": "ttbar", "eventtype": "mc", "files": ["ttbar.root"]},
        ]
    }
    workflow["analysis"]["stages"] = [
        stage_doc(
            "DataProduct",
            "toy.scale",
            {"source": "pt", "output": "data_pt"},
            applies_to={"eventtype": "data"},
        ),
        stage_doc(
            "MCProduct",
            "toy.scale",
            {"source": "pt", "output": "mc_pt"},
            applies_to={"eventtype": "mc"},
        ),
        stage_doc(
            "Compare",
            "hep.render.comparison",
            {
                "style": {
                    "op": "hep.render.comparison",
                    "comparison": {"reference": "reference", "target": "target"},
                }
            },
            from_=[
                {"node": "DataProduct", "port": "stream", "as": "reference"},
                {"node": "MCProduct", "port": "stream", "as": "target"},
            ],
            when="final",
            out="compare.json",
        ),
    ]

    plan = plan_from(workflow)

    assert plan.get_node("render.Compare.0").params["when"] == "run_end"


def test_hist_variations_add_explicit_variation_axis(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = deepcopy(toy_workflow)
    workflow["analysis"]["stages"] = [
        stage_doc(
            "PV_npvs",
            "hep.hist",
            {
                "dataset_axis": True,
                "axes": [
                    {
                        "name": "PV_npvs",
                        "source": "PV_npvs",
                        "type": "regular",
                        "bins": {"low": 0, "high": 100, "nbins": 50},
                    }
                ],
                "variations": {
                    "axis": "variation",
                    "apply_to": {"eventtype": "mc"},
                    "weights": {
                        "nominal": "weight_pu_nominal",
                        "up": "weight_pu_up",
                        "down": "weight_pu_down",
                    },
                },
            },
        )
    ]

    graph = lower_workflow_to_graph(normalize_workflow(workflow))
    node = graph.nodes["stage.PV_npvs"]["payload"]

    assert node.params["storage"] == "weighted"
    assert node.params["axes"] == [
        {
            "name": "dataset",
            "type": "category",
            "source": "dataset_name",
            "bins": None,
        },
        {
            "name": "PV_npvs",
            "source": "PV_npvs",
            "type": "regular",
            "bins": {"low": 0, "high": 100, "nbins": 50},
        },
        {
            "name": "variation",
            "type": "category",
            "source": "__variation__",
            "bins": ["nominal", "up", "down"],
        },
    ]


def test_render_variations_expand_to_explicit_render_nodes(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = deepcopy(toy_workflow)
    workflow["analysis"]["stages"] = [
        stage_doc(
            "PV_npvs",
            "hep.hist",
            {
                "dataset_axis": True,
                "axes": [
                    {
                        "name": "PV_npvs",
                        "source": "PV_npvs",
                        "type": "regular",
                        "bins": {"low": 0, "high": 100, "nbins": 50},
                    }
                ],
                "variations": {
                    "axis": "variation",
                    "apply_to": {"eventtype": "mc"},
                    "weights": {
                        "nominal": "weight_pu_nominal",
                        "up": "weight_pu_up",
                    },
                },
            },
        ),
        stage_doc(
            "RenderPV_npvs",
            "hep.render.comparison",
            {"style": {"op": "hep.render.comparison"}},
            from_="PV_npvs",
            out="debug/PV_npvs_{variation}.png",
            variations={
                "axis": "variation",
                "values": ["nominal", "up"],
                "reference": "nominal",
            },
        ),
    ]

    graph = lower_workflow_to_graph(normalize_workflow(workflow))

    assert "render.RenderPV_npvs_nominal.0" in graph.nodes
    assert "render.RenderPV_npvs_up.0" in graph.nodes
    nominal = graph.nodes["render.RenderPV_npvs_nominal.0"]["payload"]
    up = graph.nodes["render.RenderPV_npvs_up.0"]["payload"]
    assert nominal.params["out"] == "debug/PV_npvs_nominal.png"
    assert up.params["out"] == "debug/PV_npvs_up.png"
    assert up.params["spec"]["comparison"]["variation_axis"] == "variation"
    assert up.params["spec"]["comparison"]["variation"] == "up"
    assert up.params["spec"]["comparison"]["variation_reference"] == "nominal"


def test_lowered_graph_records_applicability_metadata(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = _applicability_workflow(toy_workflow)
    graph = lower_workflow_to_graph(normalize_workflow(workflow))

    payload = graph.nodes["stage.MCOnly"]["payload"]

    assert payload.meta["applies_to"] == {"eventtype": "mc"}


def _applicability_workflow(toy_workflow: dict[str, Any]) -> dict[str, Any]:
    workflow = deepcopy(toy_workflow)
    workflow["data"] = {
        "datasets": [
            {"name": "data", "eventtype": "data", "files": ["data.root"]},
            {"name": "ttbar", "eventtype": "mc", "files": ["ttbar.root"]},
        ]
    }
    workflow["analysis"]["stages"] = [
        scale_doc("Common", source="pt", output="scaled_pt", factor=2),
        stage_doc(
            "MCOnly",
            "toy.scale",
            {"source": "scaled_pt", "output": "mc_scaled", "factor": 3},
            applies_to={"eventtype": "mc"},
        ),
        scale_doc("Final", source="scaled_pt", output="final_pt", factor=1),
    ]
    return workflow


def _data_only_workflow(toy_workflow: dict[str, Any]) -> dict[str, Any]:
    workflow = deepcopy(toy_workflow)
    workflow["data"] = {
        "datasets": [
            {"name": "data", "eventtype": "data", "files": ["data.root"]},
            {"name": "ttbar", "eventtype": "mc", "files": ["ttbar.root"]},
        ]
    }
    workflow["analysis"]["stages"] = [
        scale_doc("Common", source="pt", output="scaled_pt", factor=2),
        stage_doc(
            "DataOnly",
            "toy.scale",
            {"source": "scaled_pt", "output": "data_scaled", "factor": 3},
            applies_to={"eventtype": "data"},
        ),
        scale_doc("Final", source="scaled_pt", output="final_pt", factor=1),
    ]
    return workflow
