from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from hepflow.api import compile_workflow_file, run_plan_file
from hepflow.compiler.lower_graph import lower_workflow_to_graph
from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.plan import build_execution_plan
from hepflow.model.hooks import ExecutionHook
from hepflow.model.lifecycle import normalize_lifecycle_event
from hepflow.runtime.hooks.loaders import (
    hook_spec_context_symbols,
    hook_spec_events,
    load_hook_spec,
)
from hepflow.runtime.hooks.manager import HookManager
from hepflow.utils import write_yaml


def test_hook_context_result_symbols_are_visible_to_data_flow(
    tmp_path: Path,
    toy_workflow: dict[str, Any],
) -> None:
    workflow = dict(toy_workflow)
    workflow["registry"] = {
        **dict(workflow["registry"]),
        "hooks": {
            "toy.context": {
                "spec": "tests.toy_components.hooks:TOY_CONTEXT_HOOK_SPEC",
                "impl": "tests.toy_components.hooks:ToyContextHook",
            }
        },
    }
    workflow["execution_hooks"] = [
        {
            "kind": "toy.context",
            "events": ["partition_start"],
        }
    ]
    workflow["analysis"]["stages"][0]["params"] = {
        "source": "toy_context",
        "output": "from_context",
    }

    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    plan = compile_workflow_file(workflow_path, outdir=tmp_path / "build")

    assert "events" not in plan.data_flow["required_sources"]
    assert (
        "toy_context" in plan.data_flow["origins"]
        or "from_context" in plan.data_flow["origins"]
    )


def test_component_spec_shaped_hook_loads_metadata(
    toy_workflow: dict[str, Any],
) -> None:
    registry = {
        **dict(toy_workflow["registry"]),
        "hooks": {
            "toy.context": {
                "spec": "tests.toy_components.hooks:TOY_CONTEXT_HOOK_SPEC",
                "impl": "tests.toy_components.hooks:ToyContextHook",
            }
        },
    }

    spec = load_hook_spec(registry, "toy.context")

    assert spec.name == "toy.context"
    assert spec.kind == "hook"
    assert hook_spec_events(spec) == [
        "partition_start",
        "around_node",
        "before_node",
        "after_node",
        "run_end",
    ]
    assert hook_spec_context_symbols(spec) == ["toy_context"]


def test_hook_executes_lifecycle_event_and_records_summary(
    tmp_path: Path,
    toy_workflow: dict[str, Any],
) -> None:
    workflow = dict(toy_workflow)
    workflow["registry"] = {
        **dict(workflow["registry"]),
        "hooks": {
            "toy.context": {
                "spec": "tests.toy_components.hooks:TOY_CONTEXT_HOOK_SPEC",
                "impl": "tests.toy_components.hooks:ToyContextHook",
            }
        },
    }
    workflow["execution_hooks"] = [
        {
            "kind": "toy.context",
            "events": [
                "partition_start",
                "around_node",
                "before_node",
                "after_node",
                "run_end",
            ],
            "params": {"value": "from-hook"},
        }
    ]
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    build_dir = tmp_path / "build"
    compile_workflow_file(workflow_path, outdir=build_dir)
    result = run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)

    assert result.summary["hooks"]["enabled"][0]["kind"] == "toy.context"
    assert result.summary["hooks"]["enabled"][0]["calls"] > 0


def test_invalid_hook_event_raises(toy_workflow: dict[str, Any]) -> None:
    workflow = dict(toy_workflow)
    workflow["registry"] = {
        **dict(workflow["registry"]),
        "hooks": {
            "toy.context": {
                "spec": "tests.toy_components.hooks:TOY_CONTEXT_HOOK_SPEC",
                "impl": "tests.toy_components.hooks:ToyContextHook",
            }
        },
    }
    workflow["execution_hooks"] = [{"kind": "toy.context", "events": ["not_an_event"]}]
    plan = _compile_hooked_plan(workflow)

    with pytest.raises(ValueError, match="does not support event not_an_event"):
        HookManager.from_plan(plan)


def test_lifecycle_aliases_keep_final_as_run_end() -> None:
    assert normalize_lifecycle_event("final") == "run_end"


def test_usage_summary_carries_hook_results() -> None:
    class Recording(ExecutionHook):
        def results(self) -> dict:
            return {"records": [{"partition_id": "p0"}]}

    class Silent(ExecutionHook):
        pass

    manager = HookManager([(Recording(), {"partition_end"}), (Silent(), {"run_end"})])

    enabled = manager.usage_summary()["enabled"]

    assert enabled[0]["results"] == {"records": [{"partition_id": "p0"}]}
    assert "results" not in enabled[1]


def _compile_hooked_plan(workflow: dict[str, Any]) -> Any:
    normalized = normalize_workflow(workflow)
    normalized["execution_hooks"] = workflow.get("execution_hooks", [])
    graph = lower_workflow_to_graph(normalized)
    return build_execution_plan(
        graph,
        registry=normalized["registry"],
        execution_hooks=normalized["execution_hooks"],
    )
