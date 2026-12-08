from __future__ import annotations

import json
from copy import deepcopy
from typing import Any

import pytest
import yaml
from tests.inline_variation_helpers import (
    registry_with_collection_ops,
    scale,
    write_inline_export_workflow,
)

from hepflow.api import compile_workflow_file, run_plan_file


def test_inline_variation_export_collects_selected_fields_before_single_writer(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    workflow_path = write_inline_export_workflow(
        tmp_path,
        registry_with_collection_ops(toy_registry),
        datasets=[
            {"name": "data", "files": ["data.root"], "eventtype": "data"},
        ],
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
                "export": {"b_pt_up": "b_pt"},
            }
        ],
    )
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)
    result = run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)

    assert result.success is True
    plan_doc = yaml.safe_load(
        (build_dir / "compile" / "plan.yaml").read_text(encoding="utf-8")
    )
    nodes = {node["id"]: node for node in plan_doc["nodes"]}
    assert [node["role"] for node in plan_doc["nodes"]].count("sink") == 1
    assert any(node["impl"] == "hep.project_fields" for node in nodes.values())
    assert any(node["impl"] == "hep.merge_fields" for node in nodes.values())
    assert not (build_dir / "compile" / "up" / "plan.yaml").exists()

    payload = _output_payload(build_dir)
    assert payload["b_pt"] == [24, 36, 42, 56]
    assert payload["c_pt"] == [72, 108, 126, 168]
    assert payload["b_pt_up"] == [120, 180, 210, 280]
    assert "c_pt_up" not in payload
    assert "variation_1" not in payload


def test_inline_variation_export_can_collect_before_stop_boundary(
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
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
                "stop_before": ["C"],
                "export": {"b_pt_up": "b_pt"},
            }
        ],
    )
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)
    run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)

    plan_doc = yaml.safe_load(
        (build_dir / "compile" / "plan.yaml").read_text(encoding="utf-8")
    )
    nodes = {node["id"]: node for node in plan_doc["nodes"]}
    assert "stage.C@up" not in nodes
    assert nodes["stage.C"]["inputs"][0]["node_id"] == "collect.stage.C"
    assert nodes["collect.stage.C"]["meta"]["collection_for"] == "stage.C"
    assert [node["role"] for node in plan_doc["nodes"]].count("sink") == 1

    payload = _output_payload(build_dir)
    assert payload["b_pt_up"] == [120, 180, 210, 280]
    assert payload["c_pt"] == [72, 108, 126, 168]


def test_inline_variation_collection_selects_the_varied_stream_input(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    workflow_path = write_inline_export_workflow(
        tmp_path,
        registry_with_collection_ops(toy_registry),
        stages=[
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="b_pt", factor=2),
            scale("Side", source="pt", output="side_pt", upstream="events"),
            {
                "id": "Join",
                "op": "hep.merge_fields",
                "from": [
                    {"node": "Side", "port": "stream", "as": "side"},
                    {"node": "B", "port": "stream", "as": "stream"},
                ],
                "params": {"on_conflict": "keep_first"},
                "write": [{"kind": "toy.write", "path": "output.json"}],
            },
        ],
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
                "stop_before": ["Join"],
                "export": {"b_pt_up": "b_pt"},
            }
        ],
    )
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)
    plan_doc = yaml.safe_load(
        (build_dir / "compile" / "plan.yaml").read_text(encoding="utf-8")
    )
    nodes = {node["id"]: node for node in plan_doc["nodes"]}
    join_inputs = {
        item["input_name"]: item["node_id"] for item in nodes["stage.Join"]["inputs"]
    }

    assert join_inputs == {
        "side": "stage.Side",
        "stream": "collect.stage.Join",
    }
    assert {
        item["input_name"]: item["node_id"]
        for item in nodes["collect.stage.Join"]["inputs"]
    } == {
        "nominal": "stage.B",
        "variation_1": "export.stage.B@up",
    }


def test_inline_variation_collection_ignores_needs_dependency_edges(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    workflow_path = write_inline_export_workflow(
        tmp_path,
        registry_with_collection_ops(toy_registry),
        stages=[
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="b_pt", factor=2),
            scale("Side", source="b_pt", output="side_pt", upstream="B"),
            {
                **scale("Join", source="b_pt", output="join_pt", upstream="B"),
                "needs": ["Side"],
                "write": [{"kind": "toy.write", "path": "output.json"}],
            },
        ],
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
                "stop_before": ["Join"],
                "export": {"b_pt_up": "b_pt"},
            }
        ],
    )
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    plan_doc = yaml.safe_load(
        (build_dir / "compile" / "plan.yaml").read_text(encoding="utf-8")
    )
    nodes = {node["id"]: node for node in plan_doc["nodes"]}
    assert nodes["collect.stage.Join"]["meta"]["collection_for"] == "stage.Join"


def test_inline_variation_collection_rejects_ambiguous_varied_stream_inputs(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    workflow_path = write_inline_export_workflow(
        tmp_path,
        registry_with_collection_ops(toy_registry),
        stages=[
            scale("A", source="pt", output="a_pt"),
            scale("B", source="a_pt", output="b_pt", factor=2),
            scale("Side", source="pt", output="side_pt", upstream="events"),
            {
                "id": "Join",
                "op": "hep.merge_fields",
                "from": [
                    {"node": "Side", "port": "stream", "as": "side"},
                    {"node": "B", "port": "stream", "as": "stream"},
                ],
                "params": {"on_conflict": "keep_first"},
                "write": [{"kind": "toy.write", "path": "output.json"}],
            },
        ],
        variations=[
            {
                "name": "b_up",
                "mode": "inline",
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
                "stop_before": ["Join"],
                "export": {"b_pt_up": "b_pt"},
            },
            {
                "name": "side_up",
                "mode": "inline",
                "anchor": "Side",
                "patch": {"params": {"factor": 10}},
                "stop_before": ["Join"],
                "export": {"side_pt_up": "side_pt"},
            },
        ],
    )

    with pytest.raises(ValueError, match="multiple event-stream inputs vary"):
        compile_workflow_file(workflow_path, outdir=tmp_path / "build")


def test_inline_variation_collector_omits_inactive_mc_exports_for_data(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    workflow_path = write_inline_export_workflow(
        tmp_path,
        registry_with_collection_ops(toy_registry),
        datasets=[
            {"name": "data", "files": ["data.root"], "eventtype": "data"},
            {"name": "mc", "files": ["mc.root"], "eventtype": "mc"},
        ],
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
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)
    result = run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)
    assert result.success is True
    data_collect = json.loads(
        (build_dir / "artifacts" / "files" / "output" / "data" / "0_0.json").read_text(
            encoding="utf-8"
        )
    )
    mc_collect = json.loads(
        (build_dir / "artifacts" / "files" / "output" / "mc" / "0_0.json").read_text(
            encoding="utf-8"
        )
    )
    assert "b_pt_up" not in data_collect
    assert "b_pt_up" in mc_collect


def test_unrelated_multi_input_transform_rejects_inactive_required_input(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    workflow_path = write_inline_export_workflow(
        tmp_path,
        _registry_with_strict_merge(toy_registry),
        datasets=[
            {"name": "data", "files": ["data.root"], "eventtype": "data"},
            {"name": "mc", "files": ["mc.root"], "eventtype": "mc"},
        ],
        stages=[
            scale("A", source="pt", output="a_pt"),
            scale("MCOnly", source="pt", output="mc_pt", upstream="events"),
            {
                "id": "Join",
                "op": "toy.strict_merge_fields",
                "from": [
                    {"node": "A", "port": "stream", "as": "left"},
                    {"node": "MCOnly", "port": "stream", "as": "right"},
                ],
                "params": {"on_conflict": "keep_first"},
                "write": [{"kind": "toy.write", "path": "output.json"}],
            },
        ],
        stage_updates={"MCOnly": {"applies_to": {"eventtype": "mc"}}},
        variations=[],
    )

    with pytest.raises(ValueError, match="inactive required input"):
        compile_workflow_file(workflow_path, outdir=tmp_path / "build")


def test_two_inline_variation_exports_contribute_different_fields(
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
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
                "export": {"b_pt_up": "b_pt"},
            },
            {
                "name": "down",
                "mode": "inline",
                "anchor": "B",
                "patch": {"params": {"factor": 1}},
                "export": {"c_pt_down": "c_pt"},
            },
        ],
    )
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)
    run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)

    payload = _output_payload(build_dir)
    assert payload["b_pt_up"] == [120, 180, 210, 280]
    assert payload["c_pt_down"] == [36, 54, 63, 84]
    assert "b_pt_down" not in payload


def test_inline_variation_export_rejects_incompatible_lineage(
    toy_registry: dict[str, Any],
    tmp_path: Any,
) -> None:
    registry = registry_with_collection_ops(toy_registry)
    registry["transforms"]["toy.new_lineage"] = {
        "spec": "tests.toy_components.transforms:TOY_NEW_LINEAGE_SPEC",
        "impl": "tests.toy_components.transforms:run_toy_scale",
    }
    workflow_path = write_inline_export_workflow(
        tmp_path,
        registry,
        anchor_op="toy.new_lineage",
        variations=[
            {
                "name": "up",
                "mode": "inline",
                "anchor": "B",
                "patch": {"params": {"factor": 10}},
                "export": {"b_pt_up": "b_pt"},
            }
        ],
    )

    with pytest.raises(ValueError, match=r"incompatible .*lineage"):
        compile_workflow_file(workflow_path, outdir=tmp_path / "build")


def _registry_with_strict_merge(registry: dict[str, Any]) -> dict[str, Any]:
    registry = deepcopy(registry)
    registry["transforms"]["toy.strict_merge_fields"] = {
        "spec": "tests.toy_components.transforms:TOY_STRICT_MERGE_FIELDS_SPEC",
        "impl": "tests.toy_components.transforms:run_toy_merge_fields",
    }
    return registry


def _output_payload(build_dir: Any) -> dict[str, Any]:
    direct = build_dir / "artifacts" / "files" / "output.json"
    if direct.exists():
        path = direct
    else:
        [path] = sorted((build_dir / "artifacts" / "files" / "output").glob("*/*.json"))
    return json.loads(path.read_text(encoding="utf-8"))
