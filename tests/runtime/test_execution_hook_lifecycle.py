from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from hepflow.api import compile_workflow_file, run_plan_file
from hepflow.model.hooks import Hook, on
from hepflow.model.lifecycle import normalize_lifecycle_event
from hepflow.runtime.hooks.manager import HookManager
from hepflow.utils import write_yaml

_HOOK_REGISTRY = {
    "toy.context": {"impl": "tests.toy_components.hooks:ToyContextHook"},
}


def _hooked_workflow(toy_workflow: dict[str, Any], hooks: list[dict[str, Any]]):
    workflow = dict(toy_workflow)
    workflow["registry"] = {**dict(workflow["registry"]), "hooks": _HOOK_REGISTRY}
    workflow["hooks"] = hooks
    return workflow


def test_hook_context_result_symbols_are_visible_to_data_flow(
    tmp_path: Path,
    toy_workflow: dict[str, Any],
) -> None:
    workflow = _hooked_workflow(
        toy_workflow, [{"kind": "toy.context", "events": ["run.partition_start"]}]
    )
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


def test_hook_executes_lifecycle_event_and_records_summary(
    tmp_path: Path,
    toy_workflow: dict[str, Any],
) -> None:
    workflow = _hooked_workflow(
        toy_workflow, [{"kind": "toy.context", "params": {"value": "from-hook"}}]
    )
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    build_dir = tmp_path / "build"
    plan = compile_workflow_file(workflow_path, outdir=build_dir)
    result = run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)

    (binding,) = [h for h in plan.hooks if h["kind"] == "toy.context"]
    assert binding["params"] == {"value": "from-hook"}
    assert binding["mode"] == "augment"
    item = result.summary["hooks"]["enabled"][0]
    assert item["kind"] == "toy.context"
    assert item["calls"] > 0
    assert item["mode"] == "augment"


def test_event_the_hook_has_no_method_for_is_a_compile_error(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        toy_workflow, [{"kind": "toy.context", "events": ["run.dataset_end"]}]
    )
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)

    with pytest.raises(ValueError, match=r"toy\.context.*run\.dataset_end"):
        compile_workflow_file(workflow_path, outdir=tmp_path / "build")


def test_lifecycle_aliases_keep_final_as_run_end() -> None:
    assert normalize_lifecycle_event("final") == "run_end"


def test_usage_summary_carries_hook_results() -> None:
    class Recording(Hook):
        @on("run.partition_end")
        def end(self, **_: Any) -> None:
            pass

        def results(self) -> dict:
            return {"records": [{"partition_id": "p0"}]}

    class Silent(Hook):
        @on("run.end")
        def end(self, **_: Any) -> None:
            pass

    manager = HookManager(
        [(Recording(), {"run.partition_end"}), (Silent(), {"run.end"})]
    )

    enabled = manager.usage_summary()["enabled"]

    assert enabled[0]["results"] == {"records": [{"partition_id": "p0"}]}
    assert "results" not in enabled[1]
