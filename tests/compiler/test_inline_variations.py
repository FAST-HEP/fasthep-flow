from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest
import yaml
from tests.inline_variation_helpers import inline_plan, input_node, scale
from tests.toy_components import transforms as toy_transforms

from hepflow.api import compile_workflow_file, run_plan_file
from hepflow.model.plan import ExecutionPartition, ExecutionPlan
from hepflow.runtime.engine import execute_plan_locally
from hepflow.utils import write_yaml


def test_inline_variation_clones_linear_downstream_branch(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="b_pt", upstream="A"),
            scale("C", source="b_pt", output="c_pt"),
            scale("D", source="c_pt", output="d_pt"),
        ],
        fields=["pt"],
        variations=[
            {
                "name": "jec_up",
                "mode": "inline",
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
            }
        ],
    )

    assert {"stage.B@jec_up", "stage.C@jec_up", "stage.D@jec_up"} <= set(
        plan.node_index
    )
    assert input_node(plan, "stage.B@jec_up") == "stage.A"
    assert input_node(plan, "stage.C@jec_up") == "stage.B@jec_up"
    assert input_node(plan, "stage.D@jec_up") == "stage.C@jec_up"
    assert plan.get_node("stage.B@jec_up").impl == plan.get_node("stage.B").impl
    assert plan.get_node("stage.B@jec_up").params["factor"] == 10


def test_inline_variation_clones_branching_downstream_graph(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="b_pt", upstream="A"),
            scale("Left", source="b_pt", output="left_pt", upstream="B"),
            scale("Right", source="b_pt", output="right_pt", upstream="B"),
            scale(
                "AfterLeft", source="left_pt", output="after_left_pt", upstream="Left"
            ),
        ],
        fields=["pt"],
        variations=[
            {
                "name": "jes_down",
                "mode": "inline",
                "anchor": "B",
            }
        ],
    )

    assert {
        "stage.B@jes_down",
        "stage.Left@jes_down",
        "stage.Right@jes_down",
        "stage.AfterLeft@jes_down",
    } <= set(plan.node_index)
    assert input_node(plan, "stage.Left@jes_down") == "stage.B@jes_down"
    assert input_node(plan, "stage.Right@jes_down") == "stage.B@jes_down"
    assert input_node(plan, "stage.AfterLeft@jes_down") == "stage.Left@jes_down"


def test_inline_variation_keeps_shared_nominal_side_input(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        _registry_with_product(toy_registry),
        [
            scale("A", source="pt", output="a_pt"),
            {
                "id": "SharedWeights",
                "op": "toy.product",
                "from": [],
                "params": {"value": "weights"},
            },
            scale("B", source="a_pt", output="b_pt", upstream="A"),
            {
                **scale("C", source="b_pt", output="c_pt", upstream="B"),
                "from": [
                    {"node": "B", "port": "stream", "as": "stream"},
                    {"node": "SharedWeights", "port": "product", "as": "weights"},
                ],
            },
        ],
        fields=["pt"],
        variations=[{"name": "up", "mode": "inline", "anchor": "B"}],
    )

    cloned_c = plan.get_node("stage.C@up")
    assert {(ref.input_name, ref.node_id) for ref in cloned_c.inputs} == {
        ("stream", "stage.B@up"),
        ("weights", "stage.SharedWeights"),
    }
    nominal_c = plan.get_node("stage.C")
    assert {(ref.input_name, ref.node_id) for ref in nominal_c.inputs} == {
        ("stream", "stage.B"),
        ("weights", "stage.SharedWeights"),
    }
    assert plan.get_node("stage.SharedWeights").output_scope == "global"
    assert plan.get_node("stage.SharedWeights").outputs == {"product": "toy_product"}
    assert "stage.SharedWeights@up" not in plan.node_index


def test_global_side_product_is_produced_once_for_partition_run(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        _registry_with_product(toy_registry),
        [
            {
                "id": "SharedWeights",
                "op": "toy.product",
                "from": [],
                "params": {"value": "weights"},
            },
            {
                **scale("UseWeights", source="pt", output="scaled_pt"),
                "from": [
                    {"node": "events", "port": "stream", "as": "stream"},
                    {"node": "SharedWeights", "port": "product", "as": "weights"},
                ],
            },
        ],
        fields=["pt"],
        variations=[],
    )
    plan.partitions = [
        ExecutionPartition(
            id="events__sample__0",
            dataset="sample",
            file="sample.root",
            source="events",
            part="0_0",
        ),
        ExecutionPartition(
            id="events__sample__1",
            dataset="sample",
            file="sample-2.root",
            source="events",
            part="1_0",
        ),
    ]
    toy_transforms.TOY_PRODUCT_CALLS.clear()

    summaries = execute_plan_locally(plan, partitions=plan.partitions)

    assert len(summaries) == 2
    assert toy_transforms.TOY_PRODUCT_CALLS == ["weights"]


def test_inline_variation_preserves_same_field_names_across_streams(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="Jet_pt"),
            scale("C", source="Jet_pt", output="Selected_pt"),
        ],
        fields=["pt"],
        variations=[{"name": "jer_up", "mode": "inline", "anchor": "B"}],
    )

    assert plan.get_node("stage.B@jer_up").params["output"] == "Jet_pt"
    assert plan.get_node("stage.C@jer_up").params["source"] == "Jet_pt"
    assert plan.data_flow["origins"]["Jet_pt"]["kind"] == "stream_scoped"


def test_inline_variation_duplicate_names_fail_before_graph_expansion(
    toy_registry: dict[str, Any],
) -> None:
    with pytest.raises(ValueError, match="duplicate systematics variation name"):
        inline_plan(
            toy_registry,
            [scale("A", source="pt", output="a_pt"), scale("B", source="a_pt")],
            fields=["pt"],
            variations=[
                {"name": "up", "mode": "inline", "anchor": "B"},
                {"name": "up", "mode": "inline", "anchor": "B"},
            ],
        )


def test_inline_variation_preserves_event_lineage(toy_registry: dict[str, Any]) -> None:
    plan = inline_plan(
        toy_registry,
        [scale("A", source="pt", output="a_pt"), scale("B", source="a_pt")],
        fields=["pt"],
        variations=[{"name": "up", "mode": "inline", "anchor": "B"}],
    )

    assert _lineage(plan, "stage.B@up") == _lineage(plan, "stage.B")
    assert _lineage(plan, "stage.B@up") == _lineage(plan, "read.events")


def test_inline_variation_stop_boundary_is_exclusive(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="b_pt"),
            scale("C", source="b_pt", output="c_pt"),
            scale("D", source="c_pt", output="d_pt"),
        ],
        fields=["pt"],
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "stop_before": ["C"],
            }
        ],
    )

    assert "stage.B@up" in plan.node_index
    assert "stage.C@up" not in plan.node_index
    assert "stage.D@up" not in plan.node_index


def test_inline_variation_does_not_clone_sink_by_default(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [
            scale("A", source="pt", output="a_pt"),
            {
                **scale("B", source="a_pt"),
                "write": [{"kind": "toy.write", "path": "output.json"}],
            },
        ],
        fields=["pt"],
        variations=[{"name": "up", "mode": "inline", "anchor": "B"}],
    )

    assert "write.Output@up" not in plan.node_index


def test_inline_variation_plan_executes_with_existing_local_runtime(
    toy_registry: dict[str, Any],
) -> None:
    plan = inline_plan(
        toy_registry,
        [
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="b_pt", factor=2),
            scale("C", source="b_pt", output="c_pt", factor=3),
        ],
        fields=["pt"],
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
            }
        ],
    )
    store = execute_plan_locally(plan)

    assert store[("stage.C", "stream")]["c_pt"] == [72, 108, 126, 168]
    assert store[("stage.C@up", "stream")]["c_pt"] == [360, 540, 630, 840]


def test_authored_inline_variation_compiles_to_one_plan_and_runs(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    workflow = {
        "version": "1.0",
        "registry": toy_registry,
        "data": {
            "datasets": [
                {"name": "sample", "files": ["sample.root"], "eventtype": "mc"}
            ]
        },
        "sources": {
            "events": {
                "kind": "toy.source",
                "stream_type": "event_stream",
                "branches": ["pt"],
            }
        },
        "analysis": {
            "stages": [
                scale("A", source="pt", output="a_pt"),
                scale("B", source="a_pt", output="b_pt", factor=2),
                scale("C", source="b_pt", output="c_pt", factor=3),
            ]
        },
        "systematics": {
            "include_nominal": True,
            "variations": [
                {
                    "name": "up",
                    "group": "toy",
                    "direction": "up",
                    "mode": "inline",
                    "anchor": "B",
                    "patch": {"params": {"factor": 10}},
                }
            ],
        },
    }
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    plan_path = build_dir / "compile" / "plan.yaml"
    assert plan_path.exists()
    assert not (build_dir / "compile" / "up" / "plan.yaml").exists()
    plan_doc = yaml.safe_load(plan_path.read_text(encoding="utf-8"))
    nodes = {node["id"]: node for node in plan_doc["nodes"]}
    assert {"stage.A", "stage.B", "stage.C"}.issubset(nodes)
    assert {"stage.B@up", "stage.C@up"}.issubset(nodes)
    assert "variation" not in plan_doc["context"]
    assert nodes["stage.B@up"]["meta"]["variation"] == {
        "name": "up",
        "mode": "inline",
        "group": "toy",
        "direction": "up",
    }
    assert nodes["stage.B@up"]["params"]["factor"] == 10

    result = run_plan_file(plan_path, outdir=build_dir)
    assert result.success is True
    stores = result.outputs["value_store"]
    assert isinstance(stores, list)
    assert [getattr(store, "products", None) for store in stores] == [[]]


def _registry_with_product(registry: dict[str, Any]) -> dict[str, Any]:
    registry = deepcopy(registry)
    registry["transforms"]["toy.product"] = {
        "spec": "tests.toy_components.transforms:TOY_PRODUCT_SPEC",
        "impl": "tests.toy_components.transforms:run_toy_product",
    }
    return registry


def _lineage(plan: ExecutionPlan, node_id: str) -> str:
    return plan.data_flow["_stream_lineage"][f"{node_id}:stream"]["identity"]
