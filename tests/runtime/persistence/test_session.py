from __future__ import annotations

from pathlib import Path
from typing import Any

from tests.toy_components.persistence import (
    ALL,
    REUSE,
    compile_and_run,
    write_persistence_workflow,
)

from hepflow.api import compile_workflow_file
from hepflow.runtime.persistence.save import provisional_plan_hash
from hepflow.runtime.persistence.session import PartitionPersistence


def _plan(toy_workflow: dict[str, Any], tmp_path: Path, persistence: Any) -> Any:
    workflow = write_persistence_workflow(toy_workflow, tmp_path, persistence)
    return compile_workflow_file(workflow, outdir=tmp_path / "build", chunk_size=2)


def test_the_hash_is_taken_once_and_a_given_one_is_kept(
    toy_workflow: dict[str, Any], tmp_path: Path
) -> None:
    plan = _plan(toy_workflow, tmp_path, ALL)

    fresh = PartitionPersistence(plan, outdir=tmp_path)
    given = PartitionPersistence(plan, outdir=tmp_path, plan_hash="client-hash")

    assert fresh.plan_hash == provisional_plan_hash(plan)
    assert given.plan_hash == "client-hash"


def test_persist_is_a_no_op_when_persistence_is_off(
    toy_workflow: dict[str, Any], tmp_path: Path
) -> None:
    persistence = PartitionPersistence(
        _plan(toy_workflow, tmp_path, None), outdir=tmp_path
    )
    products: list[Any] = []

    assert not persistence.enabled
    assert persistence.persist(products, store=None, attempt_id="a") is products
    assert not (tmp_path / "artifacts" / "products").exists()


def test_reuse_finds_nothing_before_a_first_run_and_all_after(
    toy_workflow: dict[str, Any], tmp_path: Path
) -> None:
    workflow = write_persistence_workflow(toy_workflow, tmp_path, REUSE)
    build = tmp_path / "build"
    plan = compile_workflow_file(workflow, outdir=build, chunk_size=2)
    before = PartitionPersistence(plan, outdir=build)
    assert [before.reuse(p, store=None) for p in plan.partitions] == [None, None]

    compile_and_run(workflow, build)
    after = PartitionPersistence(plan, outdir=build)

    assert all(after.reuse(p, store=None) for p in plan.partitions)
    assert after.summary()["reuse"] == after.reuse_report.to_dict()
