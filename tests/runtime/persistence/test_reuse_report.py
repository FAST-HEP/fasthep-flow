"""A skipped reuse names its reason (flow#160)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from tests.builders import execution_node
from tests.toy_components.persistence import (
    ALL,
    REUSE,
    compile_and_run,
    histogram_plan,
    histogram_spec,
    publish_two,
    registry_with,
    toy_capability,
    write_persistence_workflow,
)

from hepflow.model.plan import ExecutionPlan
from hepflow.model.products import BoundaryOutputSpec
from hepflow.runtime.persistence import manifest as manifest_module
from hepflow.runtime.persistence.evidence import EvidenceLedger
from hepflow.runtime.persistence.reuse import ReuseReport, reuse_partition_products
from hepflow.runtime.persistence.save import persistence_root, product_folder
from hepflow.runtime.provenance.recorder import ProvenanceRecorder


def _reuse(
    plan: Any,
    partition: Any,
    selection: Any,
    settings: Any,
    tmp: Path,
    *,
    boundary: list[Any] | None = None,
) -> tuple[Any, ReuseReport]:
    report = ReuseReport()
    result = reuse_partition_products(
        plan,
        partition,
        boundary=[histogram_spec("A"), histogram_spec("B")]
        if boundary is None
        else boundary,
        selection=selection,
        settings=settings,
        registry=registry_with(toy_capability()),
        outdir=tmp,
        ledger=EvidenceLedger(),
        store=ProvenanceRecorder().store,
        report=report,
    )
    return result, report


def _skipped(report: ReuseReport) -> list[tuple[str, str]]:
    return [(item["partition"], item["reason"]) for item in report.to_dict()["skipped"]]


def test_a_reused_partition_is_counted_as_reused(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)

    result, report = _reuse(plan, partition, selection, settings, tmp_path)

    assert result is not None
    assert report.to_dict() == {"attempted": 1, "reused": 1, "skipped": []}


def test_reuse_checks_each_payload_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)
    hashed: list[Path] = []
    real = manifest_module.file_sha256

    def counting(path: Path) -> str:
        hashed.append(Path(path))
        return real(path)

    monkeypatch.setattr(manifest_module, "file_sha256", counting)

    result, _ = _reuse(plan, partition, selection, settings, tmp_path)

    assert result is not None
    assert len(hashed) == len(set(hashed))


def test_reuse_off(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)
    settings = type(settings)(mode="all", reuse=False)

    _, report = _reuse(plan, partition, selection, settings, tmp_path)

    assert _skipped(report) == [(partition.id, "reuse_off")]


def test_no_boundary_products(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)

    _, report = _reuse(plan, partition, selection, settings, tmp_path, boundary=[])

    assert _skipped(report) == [(partition.id, "no_boundary_products")]


def test_execution_hooks_are_named(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)
    plan.execution_hooks = [
        {"kind": "hep.dataset_context", "events": ["partition_start"]},
        {"kind": "hep.error_report", "events": ["on_node_error"]},
    ]

    _, report = _reuse(plan, partition, selection, settings, tmp_path)

    [item] = report.to_dict()["skipped"]
    assert item["reason"] == "execution_hooks"
    assert item["detail"] == "hep.dataset_context, hep.error_report"


def test_sinks_and_observers_are_named(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)
    plan.add_node(execution_node("stage.Write", role="sink", impl="hep.write"))

    _, report = _reuse(plan, partition, selection, settings, tmp_path)

    [item] = report.to_dict()["skipped"]
    assert item["reason"] == "sink_or_observer"
    assert "stage.Write" in item["detail"]


def test_products_not_all_persisted(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)

    _, report = _reuse(
        plan, partition, selection, settings, tmp_path, boundary=[histogram_spec("A")]
    )

    assert _skipped(report) == [(partition.id, "products_not_all_persisted")]


def test_not_published(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)
    root = persistence_root(settings, tmp_path)
    (
        product_folder(root, "stage.B", "hist", "toy", partition.id) / "manifest.json"
    ).unlink()

    _, report = _reuse(plan, partition, selection, settings, tmp_path)

    assert _skipped(report) == [(partition.id, "not_published")]


def test_plan_hash_differs(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)
    plan.nodes[0].params["changed"] = True

    _, report = _reuse(plan, partition, selection, settings, tmp_path)

    assert _skipped(report) == [(partition.id, "plan_hash_differs")]


def test_identity_differs(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)
    other_kind = BoundaryOutputSpec(
        node_id="stage.B", output_name="hist", kind="cutflow"
    )

    _, report = _reuse(
        plan,
        partition,
        selection,
        settings,
        tmp_path,
        boundary=[histogram_spec("A"), other_kind],
    )

    [item] = report.to_dict()["skipped"]
    assert item["reason"] == "identity_differs"
    assert item["detail"] == "stage.B.hist"


def test_validation_failed_carries_the_error(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)
    root = persistence_root(settings, tmp_path)
    (
        product_folder(root, "stage.A", "hist", "toy", partition.id) / "manifest.json"
    ).write_text("{not json", encoding="utf-8")

    _, report = _reuse(plan, partition, selection, settings, tmp_path)

    [item] = report.to_dict()["skipped"]
    assert item["reason"] == "validation_failed"
    assert item["detail"]


def test_a_caller_without_a_report_still_reuses(tmp_path: Path) -> None:
    plan = histogram_plan("A", "B")
    partition, selection, settings = publish_two(tmp_path, plan)

    result = reuse_partition_products(
        plan,
        partition,
        boundary=[histogram_spec("A"), histogram_spec("B")],
        selection=selection,
        settings=settings,
        registry=registry_with(toy_capability()),
        outdir=tmp_path,
        ledger=EvidenceLedger(),
        store=ProvenanceRecorder().store,
    )

    assert result is not None


def _change_first_node(plan: ExecutionPlan) -> None:
    plan.nodes[0].params["changed"] = True


def test_the_run_summary_reports_reuse(
    toy_workflow: dict[str, Any], tmp_path: Path
) -> None:
    workflow = write_persistence_workflow(toy_workflow, tmp_path, REUSE)
    build = tmp_path / "build"

    first = compile_and_run(workflow, build).ctx
    second = compile_and_run(workflow, build).ctx

    assert first["_persistence"]["reuse"]["reused"] == 0
    assert {s["reason"] for s in first["_persistence"]["reuse"]["skipped"]} == {
        "not_published"
    }
    reuse = second["_persistence"]["reuse"]
    assert (reuse["attempted"], reuse["reused"], reuse["skipped"]) == (2, 2, [])


def test_a_changed_plan_names_its_reason_in_the_summary(
    toy_workflow: dict[str, Any], tmp_path: Path
) -> None:
    workflow = write_persistence_workflow(toy_workflow, tmp_path, REUSE)
    build = tmp_path / "build"
    compile_and_run(workflow, build)

    changed = compile_and_run(workflow, build, alter=_change_first_node).ctx

    assert {s["reason"] for s in changed["_persistence"]["reuse"]["skipped"]} == {
        "plan_hash_differs"
    }


def test_no_reuse_section_when_reuse_is_off(
    toy_workflow: dict[str, Any], tmp_path: Path
) -> None:
    path = write_persistence_workflow(toy_workflow, tmp_path, ALL)

    ctx = compile_and_run(path, tmp_path / "build").ctx

    assert "reuse" not in ctx["_persistence"]
