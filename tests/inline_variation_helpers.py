from __future__ import annotations

from copy import deepcopy
from typing import Any

from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.plan import build_plan_from_normalized
from hepflow.model.plan import ExecutionPlan
from hepflow.utils import write_yaml


def inline_plan(
    registry: dict[str, Any],
    stages: list[dict[str, Any]],
    *,
    fields: list[str],
    variations: list[dict[str, Any]],
    stage_updates: dict[str, dict[str, Any]] | None = None,
) -> Any:
    normalized = normalize_workflow(
        {
            "version": "1.0",
            "registry": registry,
            "data": {
                "datasets": [
                    {"name": "sample", "files": ["sample.root"], "eventtype": "mc"}
                ]
            },
            "sources": {
                "events": {
                    "kind": "toy.source",
                    "stream_type": "event_stream",
                    "branches": fields,
                }
            },
            "analysis": {"stages": stages},
            "systematics": {
                "include_nominal": True,
                "variations": variations,
            },
        }
    )
    stage_updates = stage_updates or {}
    for stage in normalized["analysis"]["stages"]:
        update = stage_updates.get(str(stage.get("id") or ""))
        if update:
            stage.update(update)
    _, plan = build_plan_from_normalized(normalized)
    return plan


def write_inline_export_workflow(
    tmp_path: Any,
    registry: dict[str, Any],
    *,
    variations: list[dict[str, Any]],
    anchor_op: str = "toy.scale",
    anchor_applies_to: dict[str, Any] | None = None,
    datasets: list[dict[str, Any]] | None = None,
    stages: list[dict[str, Any]] | None = None,
    stage_updates: dict[str, dict[str, Any]] | None = None,
) -> Any:
    workflow = {
        "version": "1.0",
        "registry": registry,
        "data": {
            "datasets": datasets
            or [{"name": "sample", "files": ["sample.root"], "eventtype": "mc"}]
        },
        "sources": {
            "events": {
                "kind": "toy.source",
                "stream_type": "event_stream",
                "branches": ["pt"],
            }
        },
        "analysis": {
            "stages": stages
            or [
                scale("A", source="pt", output="a_pt"),
                {
                    **scale("B", source="a_pt", output="b_pt", factor=2),
                    "op": anchor_op,
                    **(
                        {"applies_to": anchor_applies_to}
                        if anchor_applies_to is not None
                        else {}
                    ),
                },
                {
                    **scale("C", source="b_pt", output="c_pt", factor=3),
                    "write": [{"kind": "toy.write", "path": "output.json"}],
                },
            ]
        },
        "systematics": {
            "include_nominal": True,
            "variations": variations,
        },
    }
    if stage_updates:
        normalized = normalize_workflow(workflow)
        for stage in normalized["analysis"]["stages"]:
            update = stage_updates.get(str(stage.get("id") or ""))
            if update:
                stage.update(update)
        workflow = normalized
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    return workflow_path


def registry_with_collection_ops(registry: dict[str, Any]) -> dict[str, Any]:
    registry = deepcopy(registry)
    registry["transforms"]["hep.project_fields"] = {
        "spec": "tests.toy_components.transforms:TOY_PROJECT_FIELDS_SPEC",
        "impl": "tests.toy_components.transforms:run_toy_project_fields",
    }
    registry["transforms"]["hep.merge_fields"] = {
        "spec": "tests.toy_components.transforms:TOY_MERGE_FIELDS_SPEC",
        "impl": "tests.toy_components.transforms:run_toy_merge_fields",
    }
    return registry


def scale(
    node_id: str,
    *,
    source: str,
    output: str = "scaled_pt",
    upstream: str | None = None,
    factor: int | float | None = None,
) -> dict[str, Any]:
    params: dict[str, Any] = {"source": source, "output": output}
    if factor is not None:
        params["factor"] = factor
    stage = {
        "id": node_id,
        "op": "toy.scale",
        "params": params,
    }
    if upstream is not None:
        stage["from"] = upstream
    return stage


def input_node(plan: ExecutionPlan, node_id: str, input_name: str = "stream") -> str:
    node = plan.get_node(node_id)
    for ref in node.inputs:
        if ref.input_name == input_name:
            return ref.node_id
    raise AssertionError(f"{node_id!r} has no {input_name!r} input")
