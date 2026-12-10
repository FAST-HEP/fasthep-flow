from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from tests.toy_components.persistence import (
    ALL,
    REUSE,
    compile_and_run,
    count_partition_runs,
    write_persistence_workflow,
)

from hepflow.runtime import engine
from hepflow.runtime.persistence.manifest import MANIFEST_NAME
from hepflow.runtime.provenance import PROVENANCE_VERSION, load_provenance_document
from hepflow.utils import write_yaml

REPO = Path(__file__).resolve().parents[3]

SAVE = """
import json, sys
from pathlib import Path
from hepflow.api import compile_workflow_file
from hepflow.runtime import engine
from hepflow.runtime.persistence import session as session_module

workflow, build, out = map(Path, sys.argv[1:4])
seen = {}
real = session_module.persist_boundary_products
def spy(products, *a, **k):
    for p in products:
        seen[p.partition_id] = p.value
    return real(products, *a, **k)
session_module.persist_boundary_products = spy
plan = compile_workflow_file(workflow, outdir=build, chunk_size=2)
engine.execute_plan_locally(
    plan, ctx={"outdir": str(build)},
    partitions=plan.partitions,
)
out.write_text(json.dumps(seen))
"""

RESTORE = """
import json, sys
from pathlib import Path
from hepflow.api import compile_workflow_file, restore_products
from hepflow.registry.loaders import runtime_registry_from_config

workflow, build, out = map(Path, sys.argv[1:4])
plan = compile_workflow_file(workflow, outdir=build / "again", chunk_size=2)
registry = runtime_registry_from_config(plan.registry)
values = {}
for manifest in sorted((build / "artifacts" / "products").rglob("manifest.json")):
    restored = restore_products(manifest, registry=registry)
    for key, value in restored.products.items():
        values[manifest.parent.name] = value
out.write_text(json.dumps(values))
"""


def _env() -> dict[str, str]:
    path = os.pathsep.join([str(REPO / "src"), str(REPO)])
    return {**os.environ, "PYTHONPATH": path, "GIT_WORK_TREE": ""}


def test_save_in_one_process_restore_in_another(
    toy_workflow: dict[str, Any], tmp_path: Path
) -> None:
    workflow = write_persistence_workflow(toy_workflow, tmp_path, ALL)
    build, saved, restored = (
        tmp_path / "build",
        tmp_path / "s.json",
        tmp_path / "r.json",
    )
    env = _env()
    for script, out in ((SAVE, saved), (RESTORE, restored)):
        subprocess.run(
            [sys.executable, "-c", script, str(workflow), str(build), str(out)],
            check=True,
            env=env,
            cwd=REPO,
        )

    native = json.loads(saved.read_text())
    again = json.loads(restored.read_text())
    assert len(native) == 2
    assert sorted(again.values(), key=str) == sorted(native.values(), key=str)


def test_restart_does_not_rerun_finished_producers(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workflow = write_persistence_workflow(toy_workflow, tmp_path, REUSE)
    build = tmp_path / "build"
    first = count_partition_runs(monkeypatch, fail_on=2)
    with pytest.raises(RuntimeError, match="killed"):
        compile_and_run(workflow, build)
    assert len(first) == 2

    monkeypatch.undo()
    second = count_partition_runs(monkeypatch)
    compile_and_run(workflow, build)

    assert len(second) == 1
    assert second[0] == first[1]
    assert len(list((build / "artifacts" / "products").rglob(MANIFEST_NAME))) == 2


def test_reuse_is_off_unless_asked(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workflow = write_persistence_workflow(toy_workflow, tmp_path, ALL)
    build = tmp_path / "build"
    compile_and_run(workflow, build)
    calls = count_partition_runs(monkeypatch)
    compile_and_run(workflow, build)

    assert len(calls) == 2


def test_a_changed_plan_is_not_reused(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workflow = write_persistence_workflow(toy_workflow, tmp_path, REUSE)
    build = tmp_path / "build"
    compile_and_run(workflow, build)
    document = yaml.safe_load(workflow.read_text())
    document["analysis"]["stages"][0]["params"]["name"] = "changed"
    write_yaml(document, workflow)
    calls = count_partition_runs(monkeypatch)

    compile_and_run(workflow, build)

    assert len(calls) == 2


def test_a_corrupted_set_is_not_reused(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workflow = write_persistence_workflow(toy_workflow, tmp_path, REUSE)
    build = tmp_path / "build"
    compile_and_run(workflow, build)
    payload = next((build / "artifacts" / "products").rglob("counts.json"))
    payload.write_text('{"entries": 999}', encoding="utf-8")
    calls = count_partition_runs(monkeypatch)

    compile_and_run(workflow, build)

    assert len(calls) == 1


def test_provenance_documents_are_version_3(tmp_path: Path) -> None:
    assert PROVENANCE_VERSION == "3.0"
    old = tmp_path / "manifest.json"
    old.write_text(json.dumps({"version": "2.0", "records": []}), encoding="utf-8")
    with pytest.raises(ValueError, match="version"):
        load_provenance_document(old)


def test_an_operation_that_changes_the_plan_fails_the_run(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A plan is not changed after compile (carpenter#34: hep.hist filled its axis)."""
    workflow = write_persistence_workflow(toy_workflow, tmp_path, REUSE)
    real = engine.execute_plan_partition

    def mutating(plan: Any, *, ctx: dict[str, Any], **kwargs: Any) -> Any:
        result = real(plan, ctx=ctx, **kwargs)
        plan.nodes[0].params["completed_at_runtime"] = ctx["partition"]["id"]
        return result

    monkeypatch.setattr(engine, "execute_plan_partition", mutating)

    with pytest.raises(engine.PlanChangedDuringRun, match="changed while it ran"):
        compile_and_run(workflow, tmp_path / "build")
