from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from tests.systematics_helpers import (
    workflow_with_dataset_replacement,
    workflow_with_field_params,
    workflow_with_field_replacements,
    workflow_with_systematics,
    workflow_with_weight_expr,
)
from tests.toy_components import compile_hooks

import hepflow
from hepflow.api import (
    compile_workflow_file,
    make_plan_file,
    run_plan_file,
    run_workflow_file,
)
from hepflow.compiler.normalize import normalize_workflow
from hepflow.utils import read_yaml, write_yaml


def test_compile_writes_per_variation_plans_and_summary(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow = workflow_with_systematics(toy_workflow)
    workflow_path = write_workflow(workflow)
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    assert not (build_dir / "compile" / "plan.yaml").exists()
    assert (build_dir / "compile" / "nominal" / "normalized.yaml").exists()
    assert (build_dir / "compile" / "nominal" / "plan.yaml").exists()
    assert (build_dir / "compile" / "trigger_eff_up" / "normalized.yaml").exists()
    assert (build_dir / "compile" / "trigger_eff_up" / "plan.yaml").exists()

    summary = read_yaml(build_dir / "compile" / "systematics.yaml")
    assert summary == {
        "include_nominal": True,
        "variations": [
            {
                "name": "nominal",
                "is_nominal": True,
                "plan": "compile/nominal/plan.yaml",
            },
            {
                "name": "trigger_eff_up",
                "group": "trigger_eff",
                "direction": "up",
                "is_nominal": False,
                "applies_to": {"eventtypes": ["mc"], "datasets": []},
                "requires": ["stage.TriggerEfficiencyWeights"],
                "weight": {"multiply": ["TriggerEffWeight_up"]},
                "replace": {},
                "datasets": {},
                "plan": "compile/trigger_eff_up/plan.yaml",
            },
        ],
    }


def test_each_variation_plan_contains_variation_metadata(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(workflow_with_systematics(toy_workflow))
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    nominal_plan = read_yaml(build_dir / "compile" / "nominal" / "plan.yaml")
    variation_plan = read_yaml(build_dir / "compile" / "trigger_eff_up" / "plan.yaml")

    assert nominal_plan["context"]["variation"] == {
        "name": "nominal",
        "is_nominal": True,
    }
    assert variation_plan["context"]["variation"] == {
        "name": "trigger_eff_up",
        "group": "trigger_eff",
        "direction": "up",
        "is_nominal": False,
        "applies_to": {"eventtypes": ["mc"], "datasets": []},
        "requires": ["stage.TriggerEfficiencyWeights"],
        "weight": {"multiply": ["TriggerEffWeight_up"]},
        "replace": {},
        "datasets": {},
    }


def test_variation_plan_contains_rewritten_weight_expr(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(
        workflow_with_systematics(workflow_with_weight_expr(toy_workflow))
    )
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    variation_plan = read_yaml(build_dir / "compile" / "trigger_eff_up" / "plan.yaml")
    stage_node = _plan_node(variation_plan, "stage.Scale")
    assert stage_node["params"]["weight_expr"] == (
        "(EventWeight) * (TriggerEffWeight_up)"
    )


def test_nominal_plan_contains_original_weight_expr(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(
        workflow_with_systematics(workflow_with_weight_expr(toy_workflow))
    )
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    nominal_plan = read_yaml(build_dir / "compile" / "nominal" / "plan.yaml")
    stage_node = _plan_node(nominal_plan, "stage.Scale")
    assert stage_node["params"]["weight_expr"] == "EventWeight"


def test_variation_plan_contains_rewritten_field_params(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(
        workflow_with_field_replacements(workflow_with_field_params(toy_workflow))
    )
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    variation_plan = read_yaml(build_dir / "compile" / "jes_up" / "plan.yaml")
    stage_node = _plan_node(variation_plan, "stage.Scale")
    assert stage_node["params"]["source"] == "Jet_Pt_JESUp"
    assert stage_node["params"]["variables"][0]["expr"] == "Jet_Pt_JESUp > 30"
    assert stage_node["params"]["selection"][1] == "abs(Jet_Eta_JESUp) < 2.4"
    assert variation_plan["context"]["variation"]["replace"] == {
        "Jet_Pt": "Jet_Pt_JESUp",
        "Jet_Eta": "Jet_Eta_JESUp",
    }


def test_variation_plan_contains_dataset_replacement_metadata(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(workflow_with_dataset_replacement(toy_workflow))
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    variation_plan = read_yaml(build_dir / "compile" / "ttbar_hdamp_up" / "plan.yaml")
    datasets = variation_plan["context"]["datasets"]
    assert sorted(datasets) == ["ttbar", "wjets"]
    assert datasets["ttbar"]["files"] == ["ttbar_hdamp_up.root"]
    assert datasets["ttbar"]["meta"]["systematic_replacement"] == {
        "nominal_dataset": "ttbar",
        "replacement_dataset": "ttbar_hdamp_up",
    }
    assert variation_plan["context"]["variation"]["datasets"] == {
        "replace": {"ttbar": "ttbar_hdamp_up"}
    }
    assert variation_plan["context"]["variation"]["rewrites"]["datasets"] == [
        {"dataset": "ttbar", "replacement": "ttbar_hdamp_up"}
    ]


def test_make_plan_file_expands_normalized_systematics(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
) -> None:
    workflow = workflow_with_systematics(toy_workflow)
    normalized = normalize_workflow(workflow)
    normalized_path = tmp_path / "normalized.yaml"
    write_yaml(normalized, normalized_path)
    build_dir = tmp_path / "build"

    make_plan_file(normalized_path, outdir=build_dir)

    assert (build_dir / "compile" / "systematics.yaml").exists()
    assert (build_dir / "compile" / "trigger_eff_up" / "plan.yaml").exists()


def test_run_plan_file_uses_variation_namespace_by_default(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(workflow_with_systematics(toy_workflow))
    build_dir = tmp_path / "build"
    compile_workflow_file(workflow_path, outdir=build_dir)

    result = run_plan_file(build_dir / "compile" / "trigger_eff_up" / "plan.yaml")

    assert result.success is True
    assert not (build_dir / "run_summary.yaml").exists()
    assert (build_dir / "reports" / "trigger_eff_up" / "run_summary.yaml").exists()
    assert result.summary["summary_path"] == str(
        build_dir / "reports" / "trigger_eff_up" / "run_summary.yaml"
    )
    assert result.summary["artifacts_path"] == str(
        build_dir / "artifacts" / "trigger_eff_up"
    )
    assert (build_dir / "artifacts" / "trigger_eff_up" / "files").exists()
    assert (
        build_dir / "artifacts" / "trigger_eff_up" / "files" / "output.json"
    ).exists()
    assert (build_dir / "reports" / "trigger_eff_up" / "schema").exists()
    assert (build_dir / "debug" / "trigger_eff_up").exists()
    assert not (build_dir / "trigger_eff_up" / "artifacts").exists()
    assert not (build_dir / "artifacts" / "files").exists()


def test_run_plan_file_explicit_outdir_overrides_variation_default(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(workflow_with_systematics(toy_workflow))
    build_dir = tmp_path / "build"
    custom_dir = tmp_path / "custom"
    compile_workflow_file(workflow_path, outdir=build_dir)

    result = run_plan_file(
        build_dir / "compile" / "trigger_eff_up" / "plan.yaml",
        outdir=custom_dir,
    )

    assert result.success is True
    assert (custom_dir / "reports" / "trigger_eff_up" / "run_summary.yaml").exists()
    assert (custom_dir / "artifacts" / "trigger_eff_up" / "files").exists()
    assert not (
        build_dir / "artifacts" / "trigger_eff_up" / "files" / "output.json"
    ).exists()


def test_no_systematics_workflows_still_compile_to_existing_plan_path(
    toy_workflow_path: Path,
    tmp_path: Path,
) -> None:
    build_dir = tmp_path / "build"

    compile_workflow_file(toy_workflow_path, outdir=build_dir)

    assert (build_dir / "compile" / "plan.yaml").exists()
    assert not (build_dir / "compile" / "systematics.yaml").exists()


def test_run_workflow_with_systematics_runs_nominal_if_present(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(workflow_with_systematics(toy_workflow))
    build_dir = tmp_path / "build"

    result = run_workflow_file(workflow_path, outdir=build_dir)

    assert result.success is True
    assert (build_dir / "reports" / "nominal" / "run_summary.yaml").exists()
    assert (build_dir / "artifacts" / "nominal" / "files" / "output.json").exists()
    assert not (build_dir / "nominal" / "artifacts").exists()
    assert not (build_dir / "artifacts" / "files").exists()
    assert not (
        build_dir / "artifacts" / "trigger_eff_up" / "files" / "output.json"
    ).exists()


def test_running_two_variation_plans_writes_independent_summaries(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow = workflow_with_systematics(toy_workflow, include_nominal=False)
    workflow["systematics"]["variations"].append(
        {
            "name": "trigger_eff_down",
            "group": "trigger_eff",
            "direction": "down",
            "weight": {"multiply": "TriggerEffWeight_down"},
        }
    )
    workflow_path = write_workflow(workflow)
    build_dir = tmp_path / "build"
    compile_workflow_file(workflow_path, outdir=build_dir)

    up = run_plan_file(build_dir / "compile" / "trigger_eff_up" / "plan.yaml")
    down = run_plan_file(build_dir / "compile" / "trigger_eff_down" / "plan.yaml")

    assert up.success is True
    assert down.success is True
    assert (build_dir / "reports" / "trigger_eff_up" / "run_summary.yaml").exists()
    assert (build_dir / "reports" / "trigger_eff_down" / "run_summary.yaml").exists()
    assert not (build_dir / "run_summary.yaml").exists()


def test_run_workflow_with_systematics_without_nominal_raises_clear_message(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(
        workflow_with_systematics(toy_workflow, include_nominal=False)
    )

    with pytest.raises(ValueError, match="no nominal variation was generated"):
        run_workflow_file(workflow_path, outdir=tmp_path / "build")


@pytest.mark.parametrize("include_nominal", [True, False, None])
def test_graph_artifacts_and_hooks_are_scoped_per_plan(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    include_nominal: bool | None,
    write_workflow: Any,
) -> None:
    workflow = workflow_with_systematics(workflow_with_weight_expr(toy_workflow))
    workflow["systematics"]["include_nominal"] = include_nominal
    workflow["systematics"]["variations"].append(
        {
            "name": "trigger_eff_down",
            "weight": {"multiply": "TriggerEffWeight_down"},
        }
    )
    expected = {
        "trigger_eff_up": "(EventWeight) * (TriggerEffWeight_up)",
        "trigger_eff_down": "(EventWeight) * (TriggerEffWeight_down)",
    }
    if include_nominal:
        expected["nominal"] = "EventWeight"
    if include_nominal is None:
        del workflow["systematics"]
        expected = {"": "EventWeight"}
    workflow["registry"]["compile_hooks"] = {
        "toy.graph_render": {
            "spec": "tests.toy_components.compile_hooks:GRAPH_RENDER_HOOK_SPEC",
            "impl": "tests.toy_components.compile_hooks:graph_render_hook",
        }
    }
    calls: list[str] = []
    outdir = tmp_path / "build"

    def render(ctx: Any, **params: Any) -> dict[str, Any]:
        paths = ctx.build_paths
        name = paths.variation or ""
        calls.append(name)
        assert paths.compile_dir() == outdir / "compile" / name
        assert paths.graph_dir() == outdir / "graph" / name
        assert paths.report_dir() == outdir / "reports" / name
        assert Path(ctx.artifacts["plan"]) == paths.compile_file("plan.yaml")
        saved = read_yaml(ctx.artifacts["plan"])
        assert saved["context"].get("variation", {}).get("name", "") == name
        for extension in ("mmd", "dot", "json", "d2"):
            assert paths.graph_file(f"graph.{extension}").is_file()
        assert Path(ctx.artifacts["graph_d2"]) == paths.graph_file("graph.d2")
        # Stand in for optional D2 rendering, without a renderer dependency in Flow.
        paths.graph_file("graph.svg").write_text(f"<svg>{name}</svg>")
        paths.report_dir().joinpath("graph.txt").write_text(name)
        return {"graph_render": {"variation": name}}

    monkeypatch.setattr(compile_hooks, "graph_render_hook", render)
    compile_workflow_file(write_workflow(workflow), outdir=outdir)
    assert sorted(calls) == sorted(expected)
    for name, weight in expected.items():
        graph_dir = outdir / "graph" / name
        graph = json.loads((graph_dir / "graph.json").read_text())
        payload = next(
            node["payload"] for node in graph["nodes"] if node["id"] == "stage.Scale"
        )
        assert f"'weight_expr': '{weight}'" in payload
        assert (graph_dir / "graph.svg").read_text() == f"<svg>{name}</svg>"
        assert (outdir / "reports" / name / "graph.txt").read_text() == name
        report = json.loads(
            (outdir / "compile" / name / "graph_render.json").read_text()
        )
        assert report == {"variation": name}
    if include_nominal is not None:
        assert not (outdir / "graph" / "graph.json").exists()
        assert not (outdir / "compile" / "graph_render.json").exists()
    if include_nominal is False:
        assert not (outdir / "graph" / "nominal").exists()


def test_source_graphs_survive_render_hook_failure(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    write_workflow: Any,
) -> None:
    workflow = workflow_with_systematics(toy_workflow)
    workflow["registry"]["compile_hooks"] = {
        "toy.graph_render": {
            "spec": "tests.toy_components.compile_hooks:GRAPH_RENDER_HOOK_SPEC",
            "impl": "tests.toy_components.compile_hooks:graph_render_hook",
        }
    }

    def fail(ctx: Any, **params: Any) -> dict[str, Any]:
        raise RuntimeError("D2 rendering failed")

    monkeypatch.setattr(compile_hooks, "graph_render_hook", fail)
    outdir = tmp_path / "build"
    with pytest.raises(RuntimeError, match="D2 rendering failed"):
        compile_workflow_file(write_workflow(workflow), outdir=outdir)
    assert (outdir / "compile" / "nominal" / "plan.yaml").is_file()
    for extension in ("mmd", "dot", "json", "d2"):
        assert (outdir / "graph" / "nominal" / f"graph.{extension}").is_file()


def test_every_variation_plan_records_flow_version(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    write_workflow: Any,
) -> None:
    workflow_path = write_workflow(workflow_with_systematics(toy_workflow))
    build_dir = tmp_path / "build"

    compile_workflow_file(workflow_path, outdir=build_dir)

    summary = read_yaml(build_dir / "compile" / "systematics.yaml")
    assert len(summary["variations"]) == 2
    for variation in summary["variations"]:
        plan = read_yaml(build_dir / variation["plan"])
        assert plan["provenance"]["compilation"] == {
            "flow_version": hepflow.__version__
        }


def _plan_node(plan: dict[str, Any], node_id: str) -> dict[str, Any]:
    return next(node for node in plan["nodes"] if node["id"] == node_id)
