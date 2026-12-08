from __future__ import annotations

import pytest
from tests.builders import toy_product_registry

from hepflow.compiler.lower_graph import lower_workflow_to_graph
from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.plan import build_plan_from_normalized


def test_explicit_empty_sources_are_preserved_for_product_workflows() -> None:
    normalized = normalize_workflow(
        {
            "version": "1.0",
            "registry": toy_product_registry(),
            "sources": {},
            "analysis": {
                "stages": [
                    {
                        "id": "Product",
                        "op": "toy.product",
                        "from": [],
                        "params": {"dataset": "sample"},
                    }
                ]
            },
        }
    )

    assert normalized["sources"] == {}


def test_source_less_product_plan_preserves_datasets_and_spec_outputs() -> None:
    workflow = normalize_workflow(
        {
            "version": "1.0",
            "registry": toy_product_registry(),
            "sources": {},
            "data": {
                "datasets": {
                    "sample": {
                        "files": ["sample.root"],
                        "implementation": "fasthep",
                    }
                }
            },
            "analysis": {
                "stages": [
                    {
                        "id": "Product",
                        "op": "toy.product",
                        "from": [],
                        "params": {"dataset": "sample"},
                    }
                ]
            },
        }
    )

    graph = lower_workflow_to_graph(workflow)
    graph_node = graph.nodes["stage.Product"]["payload"]
    _, plan = build_plan_from_normalized(workflow)

    assert graph_node.outputs == {"product": "toy_product"}
    assert plan.partitions == []
    assert plan.context["datasets"]["sample"]["files"] == ["sample.root"]
    assert plan.context["datasets"]["sample"]["meta"] == {"implementation": "fasthep"}


def test_transform_stage_accepts_multiple_product_inputs() -> None:
    workflow = normalize_workflow(
        {
            "version": "1.0",
            "registry": toy_product_registry(),
            "sources": {},
            "analysis": {
                "stages": [
                    {
                        "id": "Reference",
                        "op": "toy.product",
                        "from": [],
                        "params": {"dataset": "reference"},
                    },
                    {
                        "id": "Target",
                        "op": "toy.product",
                        "from": [],
                        "params": {"dataset": "target"},
                    },
                    {
                        "id": "Compare",
                        "op": "toy.product_pair",
                        "from": [
                            {
                                "node": "Reference",
                                "port": "product",
                                "as": "left",
                            },
                            {"node": "Target", "port": "product", "as": "right"},
                        ],
                    },
                ]
            },
        }
    )

    _, plan = build_plan_from_normalized(workflow)
    compare = plan.get_node("stage.Compare")

    assert compare.outputs == {"pair": "toy_pair"}
    assert [ref.input_name for ref in compare.inputs] == ["left", "right"]
    assert [ref.output_name for ref in compare.inputs] == ["product", "product"]


def test_partition_transform_accepts_global_side_product_input() -> None:
    workflow = normalize_workflow(
        {
            "version": "1.0",
            "registry": {
                **toy_product_registry(),
                "sources": {
                    "toy.source": {
                        "spec": "tests.toy_components.sources:TOY_SOURCE_SPEC",
                        "impl": "tests.toy_components.sources:run_toy_source",
                    },
                },
                "transforms": {
                    **toy_product_registry()["transforms"],
                    "toy.scale": {
                        "spec": "tests.toy_components.transforms:TOY_SCALE_SPEC",
                        "impl": "tests.toy_components.transforms:run_toy_scale",
                    },
                },
            },
            "data": {"datasets": {"sample": {"files": ["sample.root"]}}},
            "sources": {
                "events": {
                    "kind": "toy.source",
                    "stream_type": "event_stream",
                }
            },
            "analysis": {
                "stages": [
                    {
                        "id": "Product",
                        "op": "toy.product",
                        "from": [],
                    },
                    {
                        "id": "UseProduct",
                        "op": "toy.scale",
                        "from": [
                            {"node": "events", "port": "stream", "as": "stream"},
                            {"node": "Product", "port": "product", "as": "weights"},
                        ],
                        "params": {"source": "pt", "output": "scaled_pt"},
                    },
                ]
            },
        }
    )

    _, plan = build_plan_from_normalized(workflow)
    use_product = plan.get_node("stage.UseProduct")

    assert plan.get_node("stage.Product").output_scope == "global"
    assert use_product.input_scope == "partition"
    assert {
        (ref.node_id, ref.output_name, ref.input_name) for ref in use_product.inputs
    } == {
        ("read.events", "stream", "stream"),
        ("stage.Product", "product", "weights"),
    }


def test_global_side_product_bound_as_stream_fails_during_compilation() -> None:
    workflow = normalize_workflow(
        {
            "version": "1.0",
            "registry": {
                **toy_product_registry(),
                "transforms": {
                    **toy_product_registry()["transforms"],
                    "hep.hist": {
                        "spec": "tests.toy_components.transforms:TOY_HIST_SPEC",
                        "impl": "tests.toy_components.transforms:run_toy_hist",
                    },
                },
            },
            "sources": {},
            "analysis": {
                "stages": [
                    {
                        "id": "Product",
                        "op": "toy.product",
                        "from": [],
                        "params": {"dataset": "sample"},
                    },
                    {
                        "id": "Hist",
                        "op": "hep.hist",
                        "from": [
                            {"node": "Product", "port": "product", "as": "stream"}
                        ],
                    },
                ]
            },
        }
    )

    with pytest.raises(
        ValueError, match=r"cannot consume .* from output scope 'global'"
    ):
        build_plan_from_normalized(workflow)
