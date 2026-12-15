from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import networkx as nx
from tests.toy_components.compile_hooks import toy_plan

from hepflow.build_layout import BuildPaths, ensure_build_layout
from hepflow.compiler.artifacts import write_compile_artifacts, write_plan_artifacts
from hepflow.compiler.compile_hooks import run_compile_hooks
from hepflow.compiler.hook_bindings import hook_registry
from hepflow.model.plan import ExecutionPlan


def _hook_plan() -> ExecutionPlan:
    return toy_plan(
        {"kind": "toy.dataset_metadata"},
        {"kind": "toy.silent"},
        {"kind": "toy.graph_render"},
        context={"datasets": {"data": {"name": "data", "files": ["data.root"]}}},
    )


def test_run_compile_hooks_appends_records(tmp_path: Path) -> None:
    records: list[dict[str, Any]] = []
    run_compile_hooks(
        plan=_hook_plan(),
        normalized={},
        build_paths=BuildPaths(root=tmp_path),
        when="after_datasets",
        records=records,
    )
    assert records == [
        {
            "name": "toy.dataset_metadata",
            "phase": "after_datasets",
            "mode": "augment",
            "params": {},
            "artifacts": ["dataset_metadata"],
        },
        {
            "name": "toy.silent",
            "phase": "after_datasets",
            "mode": "augment",
            "params": {},
            "artifacts": [],
        },
    ]


def test_write_compile_artifacts_returns_hashed_records(tmp_path: Path) -> None:
    ensure_build_layout(tmp_path)
    records = write_compile_artifacts(
        plan=_hook_plan(),
        graph=nx.DiGraph(),
        outdir=tmp_path,
        normalized={"sources": {}},
    )
    assert [r["name"] for r in records] == ["toy.dataset_metadata", "toy.silent"]
    meta, silent = records
    assert meta["phase"] == "after_datasets"
    entry = meta["artifacts"]["dataset_metadata"]
    assert entry["path"] == "dataset_metadata.json"
    assert len(entry["sha256"]) == 64
    data = (tmp_path / "compile" / "dataset_metadata.json").read_bytes()
    assert entry["sha256"] == hashlib.sha256(data).hexdigest()
    assert silent["artifacts"] == {}


def test_plan_artifacts_records_keep_run_order_across_phases(tmp_path: Path) -> None:
    plan = _hook_plan()
    plan.registry = hook_registry(plan.registry)
    records = write_plan_artifacts(
        plan=plan, graph=nx.DiGraph(), outdir=tmp_path, normalized={"sources": {}}
    )
    toy = [r for r in records if r["name"].startswith("toy.")]
    assert [(r["name"], r["phase"]) for r in toy] == [
        ("toy.dataset_metadata", "after_datasets"),
        ("toy.silent", "after_datasets"),
        ("toy.graph_render", "after_compile"),
    ]
    phases = [r["phase"] for r in records]
    assert phases == sorted(phases, key=["after_datasets", "after_compile"].index)
    assert len(toy[2]["artifacts"]["graph_render"]["sha256"]) == 64
