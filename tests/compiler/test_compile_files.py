"""Characterisation of the compile files: which files each mode writes and their exact bytes.

Single mode writes everything below ``compile/<variation>``; per-dataset mode publishes the shared
files once and writes one unit per dataset. JSON files are written without a trailing newline.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from tests.builders import stage_doc

from hepflow.api import compile_workflow_file

# Written with a timestamp or an absolute path, so not compared byte for byte.
_VARYING = {"invocation.yaml", "inputs.manifest.yaml"}


def _toy_workflow(toy_registry: dict[str, Any], *, per_dataset: bool) -> dict[str, Any]:
    stage: dict[str, Any] = stage_doc(
        "H",
        "hep.hist",
        {
            "name": "h",
            "axes": [{"name": "pt", "source": "pt", "bins": [0, 1]}],
        },
    )
    if not per_dataset:
        stage["render"] = {"style": {"op": "hep.render.hist"}, "out": "h.png"}
    return {
        "version": "1.0",
        "registry": toy_registry,
        "execution": {
            "partitioning": {"per_dataset": per_dataset},
            "environment": {"type": "shared-prefix", "prefix": "/opt/x"},
            "resources": {"cpu": {"cpus": 1}},
        },
        "data": {
            "datasets": [
                {
                    "name": "alpha",
                    "group": "mc",
                    "files": ["a0.root", "a1.root"],
                    "file_nevents": [10, 7],
                },
                {
                    "name": "beta",
                    "group": "data",
                    "files": ["b0.root"],
                    "file_nevents": [6],
                },
            ]
        },
        "sources": {
            "events": {
                "kind": "toy.source",
                "stream_type": "event_stream",
                "branches": ["pt"],
            }
        },
        "analysis": {"stages": [stage]},
    }


def _compile_toy(
    tmp_path: Path, toy_registry: dict[str, Any], *, per_dataset: bool
) -> Path:
    path = tmp_path / "workflow.yaml"
    path.write_text(
        yaml.safe_dump(_toy_workflow(toy_registry, per_dataset=per_dataset))
    )
    outdir = tmp_path / "out"
    compile_workflow_file(path, outdir=outdir, root=tmp_path)
    return outdir


def _files(directory: Path) -> list[str]:
    return sorted(
        str(path.relative_to(directory))
        for path in directory.rglob("*")
        if path.is_file() and path.name not in _VARYING
    )


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, indent=2, sort_keys=True).encode()


def test_single_mode_writes_these_files(
    tmp_path: Path, toy_registry: dict[str, Any]
) -> None:
    outdir = _compile_toy(tmp_path, toy_registry, per_dataset=False)

    assert _files(outdir) == [
        "compile/analysis.ir.yaml",
        "compile/dataset_entries.json",
        "compile/deps.yaml",
        "compile/normalized.yaml",
        "compile/plan.yaml",
        "compile/report.compile.yaml",
        "compile/software.json",
        "compile/worker_environment.json",
        "graph/graph.d2",
        "graph/graph.dot",
        "graph/graph.json",
        "graph/graph.mmd",
        "render/report.render.json",
        "render/specs/render_H_0.yaml",
    ]


def test_single_mode_json_files_have_no_trailing_newline_and_this_content(
    tmp_path: Path, toy_registry: dict[str, Any]
) -> None:
    outdir = _compile_toy(tmp_path, toy_registry, per_dataset=False)
    compile_dir = outdir / "compile"

    entries = {
        "alpha": {
            "name": "alpha",
            "group": "mc",
            "files": ["a0.root", "a1.root"],
            "file_nevents": [10, 7],
        },
        "beta": {
            "name": "beta",
            "group": "data",
            "files": ["b0.root"],
            "file_nevents": [6],
        },
    }
    written = json.loads((compile_dir / "dataset_entries.json").read_bytes())
    assert set(written) == set(entries)
    assert written["alpha"]["files"] == ["a0.root", "a1.root"]
    for path in (
        compile_dir / "dataset_entries.json",
        compile_dir / "worker_environment.json",
        outdir / "graph" / "graph.json",
        outdir / "render" / "report.render.json",
    ):
        data = path.read_bytes()
        assert data == _json_bytes(json.loads(data)), path
        assert not data.endswith(b"\n"), path
    report = yaml.safe_load((compile_dir / "report.compile.yaml").read_text())
    assert report == {
        "nodes": 3,
        "partitions": 3,
        "datasets": ["alpha", "beta"],
        "registry_sections": report["registry_sections"],
    }
    assert report["registry_sections"] == sorted(report["registry_sections"])


def test_per_dataset_mode_publishes_shared_files_and_one_unit_each(
    tmp_path: Path, toy_registry: dict[str, Any]
) -> None:
    outdir = _compile_toy(tmp_path, toy_registry, per_dataset=True)

    unit = [
        f"compile/datasets/{name}/{file}"
        for name in ("alpha", "beta")
        for file in (
            "analysis.ir.yaml",
            "dataset_entries.json",
            "manifest.yaml",
            "normalized.yaml",
            "report.compile.yaml",
            "software.json",
        )
    ]
    assert _files(outdir) == sorted(
        [
            "compile/deps.yaml",
            "compile/plan.yaml",
            "compile/worker_environment.json",
            "graph/graph.d2",
            "graph/graph.dot",
            "graph/graph.json",
            "graph/graph.mmd",
            "render/report.render.json",
            *unit,
        ]
    )


def test_a_unit_holds_only_its_dataset(
    tmp_path: Path, toy_registry: dict[str, Any]
) -> None:
    outdir = _compile_toy(tmp_path, toy_registry, per_dataset=True)
    unit = outdir / "compile" / "datasets" / "beta"

    entries_bytes = (unit / "dataset_entries.json").read_bytes()
    entries = json.loads(entries_bytes)
    assert list(entries) == ["beta"]
    assert entries_bytes == _json_bytes(entries)
    report = yaml.safe_load((unit / "report.compile.yaml").read_text())
    assert report["datasets"] == ["beta"]
    assert report["partitions"] == 1
    assert (outdir / "compile" / "worker_environment.json").read_bytes() == _json_bytes(
        json.loads((outdir / "compile" / "worker_environment.json").read_bytes())
    )


@pytest.mark.parametrize("per_dataset", [False, True])
def test_compiling_twice_gives_the_same_files(
    tmp_path: Path, toy_registry: dict[str, Any], per_dataset: bool
) -> None:
    first = _compile_toy(tmp_path, toy_registry, per_dataset=per_dataset)
    snapshot = {name: (first / name).read_bytes() for name in _files(first)}

    again = _compile_toy(tmp_path, toy_registry, per_dataset=per_dataset)

    assert {name: (again / name).read_bytes() for name in _files(again)} == snapshot
