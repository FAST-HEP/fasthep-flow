from __future__ import annotations

import json
from pathlib import Path
from re import escape
from typing import Any

import networkx as nx
import pytest
from tests.toy_components import compile_hooks as toy_hooks
from tests.toy_components.compile_hooks import toy_hook_registry, toy_plan

from hepflow.api import compile_workflow_file
from hepflow.build_layout import BuildPaths, ensure_build_layout
from hepflow.compiler.artifacts import write_compile_artifacts
from hepflow.compiler.compile_hooks import run_compile_hooks
from hepflow.model.plan import ExecutionPlan
from hepflow.utils import write_yaml


def test_compile_hook_binding_runs_at_its_event_only(tmp_path: Path) -> None:
    plan = _plan_with_compile_hooks()

    artifacts = run_compile_hooks(
        plan=plan,
        normalized={"sources": {}},
        build_paths=BuildPaths(root=tmp_path),
        artifacts={"dataset_entries": {"data": {"files": ["data.root"]}}},
        when="after_datasets",
    )
    after_compile = run_compile_hooks(
        plan=plan,
        normalized={"sources": {}},
        build_paths=BuildPaths(root=tmp_path),
        when="after_compile",
    )

    assert artifacts == {
        "dataset_metadata": {
            "hook": "after_datasets",
            "datasets": ["data"],
            "has_dataset_entries": True,
        }
    }
    assert after_compile == {}


def test_a_registered_compile_hook_is_not_bound_until_a_binding_names_it(
    tmp_path: Path,
) -> None:
    plan = toy_plan(context=_CONTEXT)

    artifacts = run_compile_hooks(
        plan=plan,
        normalized={"sources": {}},
        build_paths=BuildPaths(root=tmp_path),
        when="after_datasets",
    )

    assert artifacts == {}
    assert "toy.dataset_metadata" in plan.registry["hooks"]


def test_compile_hook_with_an_unknown_event_is_rejected() -> None:
    with pytest.raises(
        ValueError, match=r"toy.dataset_metadata.*compile.after_compile"
    ):
        toy_plan({"kind": "toy.dataset_metadata", "events": ["compile.after_compile"]})


def test_workflow_can_switch_off_a_compile_hook_when_compiling(
    tmp_path: Path,
    toy_workflow: dict[str, Any],
) -> None:
    workflow = _workflow_with_hook(toy_workflow, "toy.graph_render")
    workflow["hooks"] = [
        {"kind": "toy.graph_render"},
        {"kind": "toy.graph_render", "enabled": False},
    ]
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    assert not (build_dir / "compile" / "graph_render.json").exists()


def test_compile_hook_artifacts_are_written_as_json(tmp_path: Path) -> None:
    plan = _plan_with_compile_hooks()

    ensure_build_layout(tmp_path)
    write_compile_artifacts(
        plan=plan,
        graph=nx.DiGraph(),
        outdir=tmp_path,
        normalized={"sources": {}},
    )

    metadata = json.loads(
        (tmp_path / "compile" / "dataset_metadata.json").read_text(encoding="utf-8")
    )
    assert metadata["hook"] == "after_datasets"
    assert metadata["datasets"] == ["data"]


def test_after_compile_hook_runs_after_graph_artifacts_exist(
    tmp_path: Path,
    toy_workflow: dict[str, Any],
) -> None:
    workflow = _workflow_with_hook(toy_workflow, "toy.graph_render")
    workflow["hooks"] = [{"kind": "toy.graph_render"}]
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    graph_render = json.loads(
        (build_dir / "compile" / "graph_render.json").read_text(encoding="utf-8")
    )
    assert graph_render == {
        "graph_d2_exists": True,
        "has_graph_d2_artifact": True,
    }


def test_compile_hook_errors_include_name_phase_and_impl(tmp_path: Path) -> None:
    plan = toy_plan({"kind": "toy.fail"})

    with pytest.raises(
        RuntimeError,
        match=escape(
            "Compile hook 'toy.fail' failed during 'after_datasets' "
            "using 'tests.toy_components.compile_hooks:Failing': compile boom"
        ),
    ):
        run_compile_hooks(
            plan=plan,
            normalized={},
            build_paths=BuildPaths(root=tmp_path),
            when="after_datasets",
        )


def test_an_observe_compile_hook_failure_is_recorded_and_does_not_stop_the_compile(
    tmp_path: Path,
) -> None:
    plan = toy_plan({"kind": "toy.fail", "on_error": "warn"})
    records: list[dict[str, Any]] = []

    artifacts = run_compile_hooks(
        plan=plan,
        normalized={},
        build_paths=BuildPaths(root=tmp_path),
        when="after_datasets",
        records=records,
    )

    assert artifacts == {}
    assert records[0]["error"] == "ValueError: compile boom"


def test_compile_hooks_run_modify_then_augment_then_observe(tmp_path: Path) -> None:
    plan = toy_plan(
        {"kind": "toy.graph_render", "events": ["compile.after_compile"]},
        {"kind": "toy.outdir_artifact"},
        {"kind": "toy.seen_datasets"},
        context=_CONTEXT,
    )
    records: list[dict[str, Any]] = []

    run_compile_hooks(
        plan=plan,
        normalized={},
        build_paths=BuildPaths(root=tmp_path),
        when="after_compile",
        records=records,
    )
    assert [(record["name"], record["mode"]) for record in records] == [
        ("toy.outdir_artifact", "augment"),
        ("toy.seen_datasets", "augment"),
        ("toy.graph_render", "observe"),
    ]


def test_an_observe_compile_hook_cannot_change_the_normalized_workflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def writes(ctx: Any, **_: Any) -> None:
        ctx.normalized["x"] = 1

    monkeypatch.setattr(toy_hooks, "graph_render_hook", writes)
    plan = toy_plan({"kind": "toy.graph_render"})
    records: list[dict[str, Any]] = []

    run_compile_hooks(
        plan=plan,
        normalized={},
        build_paths=BuildPaths(root=tmp_path),
        when="after_compile",
        records=records,
    )

    assert "does not support item assignment" in records[0]["error"]


def test_dataset_entries_artifact_remains_declaration_only(tmp_path: Path) -> None:
    plan = _plan_with_compile_hooks()

    ensure_build_layout(tmp_path)
    write_compile_artifacts(
        plan=plan,
        graph=nx.DiGraph(),
        outdir=tmp_path,
        normalized={"sources": {}},
    )

    entries = json.loads(
        (tmp_path / "compile" / "dataset_entries.json").read_text(encoding="utf-8")
    )
    assert entries == {
        "data": {
            "eventtype": "data",
            "files": ["data.root"],
            "meta": {},
            "name": "data",
        }
    }


def test_flow_compile_hook_logic_does_not_import_uproot() -> None:
    root = Path(__file__).resolve().parents[2]
    checked = [
        root / "src" / "hepflow" / "compiler" / "compile_hooks.py",
        root / "src" / "hepflow" / "compiler" / "artifacts.py",
    ]
    offenders = [
        str(path.relative_to(root))
        for path in checked
        if "uproot" in path.read_text(encoding="utf-8")
    ]
    assert offenders == []


_CONTEXT: dict[str, Any] = {
    "datasets": {
        "data": {
            "name": "data",
            "files": ["data.root"],
            "nevents": None,
            "eventtype": "data",
            "group": None,
            "meta": {},
        }
    }
}


def _plan_with_compile_hooks() -> ExecutionPlan:
    return toy_plan({"kind": "toy.dataset_metadata"}, context=_CONTEXT)


def _workflow_with_hook(toy_workflow: dict[str, Any], kind: str) -> dict[str, Any]:
    workflow = dict(toy_workflow)
    registry = dict(workflow["registry"])
    registry["hooks"] = {
        **dict(registry.get("hooks") or {}),
        kind: toy_hook_registry()["hooks"][kind],
    }
    workflow["registry"] = registry
    return workflow
