"""Workflows with two datasets and the per-dataset runs compiled from them."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from hepflow.api import compile_workflow_file
from hepflow.utils import write_yaml
from tests.builders import modified, modified_stage


def write_dataset_workflow(
    tmp_path: Path, toy_workflow: dict[str, Any], *, per_dataset: bool = True
) -> Path:
    workflow = modified(
        modified_stage(toy_workflow, write=None),
        data={
            "datasets": [
                {"name": "alpha", "files": ["toy://a"], "nevents": 4, "group": "mc"},
                {
                    "name": "beta",
                    "files": ["toy://b"],
                    "nevents": 3,
                    "group": "data",
                    "chunk_size": 1,
                },
            ]
        },
        execution={"partitioning": {"per_dataset": True}} if per_dataset else None,
    )
    path = tmp_path / "workflow.yaml"
    write_yaml(workflow, path)
    return path


def compile_datasets(
    tmp_path: Path, toy_workflow: dict[str, Any], *datasets: str
) -> tuple[Path, Path]:
    workflow = write_dataset_workflow(tmp_path, toy_workflow)
    out = tmp_path / "out"
    for name in datasets:
        compile_workflow_file(workflow, outdir=out, dataset=name)
    return out, out / "compile" / "plan.yaml"


def compile_with_writer(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> tuple[Path, Path]:
    workflow = write_dataset_workflow(tmp_path, toy_workflow)
    doc = yaml.safe_load(workflow.read_text(encoding="utf-8"))
    doc["analysis"]["stages"][0]["write"] = [
        {"kind": "toy.write_manifest", "path": "skims/part.toy"}
    ]
    write_yaml(doc, workflow)
    out = tmp_path / "out"
    compile_workflow_file(workflow, outdir=out, dataset="beta")
    return out, out / "compile" / "plan.yaml"
