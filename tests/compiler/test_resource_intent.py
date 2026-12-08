from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from tests.execution_helpers import with_resources, with_stage_execution

from hepflow.api import compile_workflow_file
from hepflow.compiler.normalize import normalize_workflow
from hepflow.model.execution import resolve_node_resource_intent
from hepflow.utils import write_yaml


def test_stage_execution_unknown_resource_class_errors(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = with_stage_execution(
        with_resources(toy_workflow),
        {"prefer": "missing"},
    )

    with pytest.raises(
        ValueError,
        match=r"execution\.prefer references unknown resource class 'missing'",
    ):
        normalize_workflow(workflow)


def test_stage_execution_resource_without_pool_errors_when_pools_defined(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = with_stage_execution(
        {
            **toy_workflow,
            "execution": {
                "resources": {
                    "default": {"cpus": 1},
                    "gpu": {"cpus": 4, "gpus": 1},
                },
                "pools": {"default": {"resources": "default", "workers": 2}},
            },
        },
        {"require": "gpu"},
    )

    with pytest.raises(
        ValueError,
        match="no execution pool provides it",
    ):
        normalize_workflow(workflow)


def test_node_resource_intent_resolves_gpu_resources(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
) -> None:
    workflow = with_stage_execution(
        with_resources(toy_workflow),
        {"prefer": "gpu", "fallback": "default", "timeout": "10m"},
    )
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    plan = compile_workflow_file(workflow_path, outdir=tmp_path / "build")

    intent = resolve_node_resource_intent(plan, "stage.Scale")

    assert intent.prefer == "gpu"
    assert intent.fallback == "default"
    assert intent.preferred_resource == {
        "cpus": 4,
        "memory": "16GB",
        "disk": "20GB",
        "gpus": 1,
    }
    assert intent.fallback_resource == {
        "cpus": 1,
        "memory": "4GB",
        "disk": "10GB",
    }


def test_node_resource_intent_resolves_required_gpu_resources(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
) -> None:
    workflow = with_stage_execution(with_resources(toy_workflow), {"require": "gpu"})
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    plan = compile_workflow_file(workflow_path, outdir=tmp_path / "build")

    intent = resolve_node_resource_intent(plan, plan.get_node("stage.Scale"))

    assert intent.require == "gpu"
    assert intent.required_resource == {
        "cpus": 4,
        "memory": "16GB",
        "disk": "20GB",
        "gpus": 1,
    }


def test_node_resource_intent_lists_candidate_pools(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
) -> None:
    workflow = with_stage_execution(
        {
            **toy_workflow,
            "execution": {
                "resources": {
                    "default": {"cpus": 1},
                    "gpu": {"cpus": 4, "gpus": 1},
                },
                "pools": {
                    "default": {"resources": "default", "workers": 10},
                    "gpu-small": {"resources": "gpu", "workers": 2},
                },
            },
        },
        {"prefer": "gpu", "fallback": "default"},
    )
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    plan = compile_workflow_file(workflow_path, outdir=tmp_path / "build")

    intent = resolve_node_resource_intent(plan, "stage.Scale")

    assert intent.candidate_pools == [
        {"name": "default", "resources": "default", "workers": 10, "config": {}},
        {"name": "gpu-small", "resources": "gpu", "workers": 2, "config": {}},
    ]


def test_workflow_without_stage_execution_has_no_node_resource_intent(
    toy_workflow_path: Path,
    tmp_path: Path,
) -> None:
    plan = compile_workflow_file(toy_workflow_path, outdir=tmp_path / "build")
    node = plan.get_node("stage.Scale")

    assert "execution" not in node.meta
    assert resolve_node_resource_intent(plan, node).to_dict() == {
        "require": None,
        "prefer": None,
        "fallback": None,
        "required_resource": None,
        "preferred_resource": None,
        "fallback_resource": None,
        "candidate_pools": [],
    }
