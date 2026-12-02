from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from hepflow.api import compile_workflow_file, run_plan_file
from hepflow.model.plan import ExecutionNode, ExecutionPlan
from hepflow.runtime import engine
from hepflow.utils import write_yaml


def test_runtime_executes_toy_source_transform_and_final_sink(
    toy_workflow_path: Path,
    tmp_path: Path,
) -> None:
    build_dir = tmp_path / "build"
    compile_workflow_file(toy_workflow_path, outdir=build_dir)

    result = run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)

    assert result.success is True
    payload = json.loads(
        (build_dir / "artifacts" / "files" / "output.json").read_text(encoding="utf-8")
    )
    assert payload["pt"] == [12, 18, 21, 28]
    assert payload["scaled_pt"] == [24, 36, 42, 56]


def test_partition_dataset_and_run_end_sink_timing(
    tmp_path: Path,
    toy_workflow: dict[str, Any],
) -> None:
    workflow = {
        **toy_workflow,
        "data": {
            "datasets": [
                {
                    "name": "toydata",
                    "files": ["toy://events"],
                    "nevents": 4,
                }
            ]
        },
    }
    stage = workflow["analysis"]["stages"][0]
    stage["write"] = [
        {"kind": "toy.write", "path": "partition.json", "when": "partition"},
        {"kind": "toy.write", "path": "dataset.json", "when": "dataset"},
        {"kind": "toy.write", "path": "run.json", "when": "final"},
    ]

    workflow_path = tmp_path / "workflow.yaml"

    write_yaml(workflow, workflow_path)
    build_dir = tmp_path / "build"
    compile_workflow_file(workflow_path, outdir=build_dir, chunk_size=2)

    result = run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)

    assert result.success is True
    files_dir = build_dir / "artifacts" / "files"
    assert (files_dir / "partition" / "toydata" / "0_0.json").exists()
    assert (files_dir / "partition" / "toydata" / "0_1.json").exists()
    assert (files_dir / "dataset.json").exists()
    assert (files_dir / "run.json").exists()


def test_a_source_reads_metadata_only_for_the_datasets_the_compiler_listed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    node = ExecutionNode(
        id="read.events",
        graph_node_id="read.events",
        role="source",
        impl="root_tree",
        outputs={"stream": "event_stream"},
        meta={"metadata_only_datasets": ["listed"]},
    )
    plan = ExecutionPlan()
    plan.add_node(node)
    seen: list[dict[str, Any]] = []

    def run_source(*, params: dict[str, Any], **_: Any) -> dict[str, Any]:
        seen.append(dict(params))
        return {}

    monkeypatch.setattr(engine, "run_source", run_source)

    for dataset_name in ("listed", "other"):
        call = engine._role_call(
            node,
            plan=plan,
            registry_cfg={},
            ctx={"dataset_name": dataset_name},
            inputs={},
        )
        call()

    assert seen == [{"metadata_only": True}, {}]
