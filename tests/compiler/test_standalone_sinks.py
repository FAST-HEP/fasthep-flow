from __future__ import annotations

from typing import Any

import pytest
from tests.builders import plan_from, scale_doc, stage_doc, toy_product_registry

from hepflow.compiler.lower_graph import lower_workflow_to_graph
from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.plan import build_plan_from_normalized


def test_standalone_sink_stage_resolves_from_sink_registry(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = dict(toy_workflow)
    workflow["registry"] = {
        **dict(toy_workflow["registry"]),
        "transforms": {
            **dict(toy_workflow["registry"]["transforms"]),
            "root_tree": {
                "spec": "tests.toy_components.transforms:TOY_SCALE_SPEC",
                "impl": "tests.toy_components.transforms:run_toy_scale",
            },
        },
        "sinks": {
            **dict(toy_workflow["registry"]["sinks"]),
            "root_tree": {
                "spec": "tests.toy_components.sinks:TOY_WRITE_SPEC",
                "impl": "tests.toy_components.sinks:run_toy_write",
            },
        },
    }
    workflow["analysis"] = {
        "stages": [
            scale_doc("Scale", factor=2),
            stage_doc(
                "WriteDebug",
                "root_tree",
                {"path": "debug.root", "keep": ["scaled_pt"]},
                role="sink",
                needs=["Scale"],
                when="partition_end",
            ),
        ]
    }

    normalized = normalize_workflow(workflow)
    graph, plan = build_plan_from_normalized(normalized)

    graph_node = graph.nodes["stage.WriteDebug"]["payload"]
    plan_node = plan.get_node("stage.WriteDebug")
    assert normalized["analysis"]["stages"][1]["role"] == "sink"
    assert graph_node.role == "sink"
    assert graph_node.impl == "root_tree"
    assert graph_node.outputs == {"artifact": "artifact"}
    assert plan_node.params == {
        "path": "debug.root",
        "keep": ["scaled_pt"],
        "when": "partition_end",
    }
    assert [
        (ref.node_id, ref.output_name, ref.input_name) for ref in plan_node.inputs
    ] == [("stage.Scale", "stream", "target")]


def test_nodes_without_role_remain_transforms_with_transform_registry(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = dict(toy_workflow)
    workflow["registry"] = {
        **dict(toy_workflow["registry"]),
        "transforms": {
            **dict(toy_workflow["registry"]["transforms"]),
            "root_tree": {
                "spec": "tests.toy_components.transforms:TOY_SCALE_SPEC",
                "impl": "tests.toy_components.transforms:run_toy_scale",
            },
        },
        "sinks": {
            **dict(toy_workflow["registry"]["sinks"]),
            "root_tree": {
                "spec": "tests.toy_components.sinks:TOY_WRITE_SPEC",
                "impl": "tests.toy_components.sinks:run_toy_write",
            },
        },
    }
    workflow["analysis"] = {
        "stages": [
            stage_doc("RootTreeNamedTransform", "root_tree"),
        ]
    }

    graph = lower_workflow_to_graph(normalize_workflow(workflow))
    graph_node = graph.nodes["stage.RootTreeNamedTransform"]["payload"]

    assert graph_node.role == "transform"
    assert graph_node.outputs == {"stream": "event_stream"}


def test_standalone_sink_explicit_from_can_consume_named_product() -> None:
    workflow = normalize_workflow(
        {
            "version": "1.0",
            "registry": {
                **toy_product_registry(),
                "sinks": {
                    "toy.write": {
                        "spec": "tests.toy_components.sinks:TOY_WRITE_SPEC",
                        "impl": "tests.toy_components.sinks:run_toy_write",
                    }
                },
            },
            "sources": {},
            "analysis": {
                "stages": [
                    stage_doc(
                        "Product", "toy.product", {"dataset": "sample"}, from_=[]
                    ),
                    stage_doc(
                        "WriteProduct",
                        "toy.write",
                        {"path": "product.json"},
                        role="sink",
                        from_=[{"node": "Product", "port": "product"}],
                    ),
                ]
            },
        }
    )

    _, plan = build_plan_from_normalized(workflow)
    sink = plan.get_node("stage.WriteProduct")

    assert [(ref.node_id, ref.output_name, ref.input_name) for ref in sink.inputs] == [
        ("stage.Product", "product", "target")
    ]


def test_same_stream_can_feed_histogram_and_standalone_sink(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = dict(toy_workflow)
    workflow["analysis"] = {
        "stages": [
            scale_doc("Scale", factor=2),
            stage_doc("Hist", "hep.hist", needs=["Scale"]),
            stage_doc(
                "WriteScale",
                "toy.write",
                {"path": "scale.json"},
                role="sink",
                needs=["Scale"],
            ),
        ]
    }

    plan = plan_from(workflow)
    hist = plan.get_node("stage.Hist")
    sink = plan.get_node("stage.WriteScale")

    assert [(ref.node_id, ref.output_name, ref.input_name) for ref in hist.inputs] == [
        ("stage.Scale", "stream", "stream")
    ]
    assert [(ref.node_id, ref.output_name, ref.input_name) for ref in sink.inputs] == [
        ("stage.Scale", "stream", "target")
    ]


def test_standalone_sink_requires_unambiguous_primary_stream(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = dict(toy_workflow)
    workflow["analysis"] = {
        "stages": [
            stage_doc("Product", "toy.product", {"dataset": "sample"}, from_=[]),
            stage_doc(
                "WriteMissing",
                "toy.write",
                {"path": "missing.json"},
                role="sink",
                needs=["Product"],
            ),
        ]
    }
    workflow["registry"] = {
        **dict(toy_workflow["registry"]),
        **toy_product_registry(),
        "sinks": dict(toy_workflow["registry"]["sinks"]),
    }

    with pytest.raises(ValueError, match="none of its needs provide a primary stream"):
        lower_workflow_to_graph(normalize_workflow(workflow))

    workflow["analysis"] = {
        "stages": [
            stage_doc("Left", "toy.scale"),
            stage_doc("Right", "toy.scale", from_="events"),
            stage_doc(
                "WriteAmbiguous",
                "toy.write",
                {"path": "ambiguous.json"},
                role="sink",
                needs=["Left", "Right"],
            ),
        ]
    }

    with pytest.raises(
        ValueError, match="multiple needed stages provide a primary stream"
    ):
        lower_workflow_to_graph(normalize_workflow(workflow))


def test_sidecar_and_standalone_sinks_lower_to_same_contract(
    toy_workflow: dict[str, Any],
) -> None:
    sidecar_graph = lower_workflow_to_graph(normalize_workflow(toy_workflow))

    standalone = dict(toy_workflow)
    standalone["analysis"] = {
        "stages": [
            scale_doc("Scale", factor=2),
            stage_doc(
                "WriteScale",
                "toy.write",
                {"path": "output.json"},
                role="sink",
                needs=["Scale"],
                when="final",
            ),
        ]
    }
    standalone_graph = lower_workflow_to_graph(normalize_workflow(standalone))

    sidecar = sidecar_graph.nodes["write.Scale.0"]["payload"]
    standalone_sink = standalone_graph.nodes["stage.WriteScale"]["payload"]
    assert sidecar.role == standalone_sink.role == "sink"
    assert sidecar.impl == standalone_sink.impl == "toy.write"
    assert sidecar.params == standalone_sink.params
    assert sidecar.outputs == standalone_sink.outputs == {"artifact": "artifact"}
    assert list(sidecar_graph.in_edges("write.Scale.0", data=True)) == [
        ("stage.Scale", "write.Scale.0", {"output": "stream", "input_name": "target"})
    ]
    assert list(standalone_graph.in_edges("stage.WriteScale", data=True)) == [
        (
            "stage.Scale",
            "stage.WriteScale",
            {"output": "stream", "input_name": "target"},
        )
    ]


def test_top_level_sinks_errors_with_supported_syntax(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = dict(toy_workflow)
    workflow["sinks"] = [
        {
            "kind": "toy.write",
            "from": "stage.Scale",
            "path": "output.json",
        }
    ]

    with pytest.raises(
        ValueError,
        match=r"Top-level 'sinks' is not supported.*analysis\.stages\[\]\.write",
    ):
        normalize_workflow(workflow)


def test_lower_graph_normalizes_sink_when_alias(toy_workflow: dict[str, Any]) -> None:
    toy_workflow = dict(toy_workflow)
    graph = lower_workflow_to_graph(normalize_workflow(toy_workflow))

    sink = graph.nodes["write.Scale.0"]["payload"]
    assert sink.params["when"] == "run_end"


def test_output_layout_is_normalized_and_resolved_for_writer(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = dict(toy_workflow)
    workflow["outputs"] = {
        "small": {
            "tree": "events",
            "keep": ["Muon_Pt"],
        }
    }
    workflow["analysis"] = {
        "stages": [
            stage_doc(
                "Scale",
                "toy.scale",
                {"factor": 2},
                write={
                    "kind": "toy.write",
                    "path": "small.root",
                    "use": "small",
                },
            )
        ]
    }

    normalized = normalize_workflow(workflow)
    graph = lower_workflow_to_graph(normalized)

    assert normalized["outputs"]["small"] == {
        "tree": "events",
        "keep": ["Muon_Pt"],
    }
    sink = graph.nodes["write.Scale.0"]["payload"]
    assert sink.params == {
        "path": "small.root",
        "tree": "events",
        "keep": ["Muon_Pt"],
        "when": "partition_end",
    }
    assert sink.meta["output_layout"] == "small"


def test_writer_use_rejects_unknown_output_layout(toy_workflow: dict[str, Any]) -> None:
    workflow = dict(toy_workflow)
    workflow["analysis"] = {
        "stages": [
            stage_doc(
                "Scale",
                "toy.scale",
                {"factor": 2},
                write={
                    "kind": "toy.write",
                    "path": "small.root",
                    "use": "missing",
                },
            )
        ]
    }

    with pytest.raises(ValueError, match="unknown output layout 'missing'"):
        lower_workflow_to_graph(normalize_workflow(workflow))
