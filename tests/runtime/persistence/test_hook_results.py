"""Hook results travel with the partition they came from (flow#160, flow#232)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from tests.toy_components.persistence import (
    REUSE,
    compile_and_run,
    count_partition_runs,
    histogram_plan,
    histogram_spec,
    persistence_workflow,
    publish_two,
    registry_with,
    toy_capability,
)

from hepflow.runtime.hooks.results import merge_results, results_delta
from hepflow.runtime.persistence.evidence import EvidenceLedger
from hepflow.runtime.persistence.manifest import MANIFEST_NAME
from hepflow.runtime.persistence.reuse import ReuseReport, reuse_partition_products
from hepflow.runtime.provenance.recorder import ProvenanceRecorder
from hepflow.utils import write_yaml

OBSERVE = {
    "kind": "toy.observe",
    "scope": "node",
    "at": ["stage.RecoilHist"],
}


def _workflow(toy_workflow: dict[str, Any], tmp_path: Path) -> Path:
    document = persistence_workflow(toy_workflow, REUSE)
    document["hooks"] = [OBSERVE]
    path = tmp_path / "workflow.yaml"
    write_yaml(document, path)
    return path


def _seen(run: Any) -> list[dict[str, Any]]:
    [hook] = [
        h for h in run.ctx["_hook_summary"]["enabled"] if h["kind"] == "toy.observe"
    ]
    return hook["results"]["seen"]


def test_partition_evidence_holds_hook_results(
    toy_workflow: dict[str, Any], tmp_path: Path
) -> None:
    build = tmp_path / "build"
    compile_and_run(_workflow(toy_workflow, tmp_path), build)

    evidence = [
        json.loads(path.parent.joinpath("evidence.json").read_text(encoding="utf-8"))
        for path in (build / "artifacts" / "products").rglob(MANIFEST_NAME)
    ]

    assert len(evidence) == 2
    for item in evidence:
        [record] = item["hook_results"]
        assert record["kind"] == "toy.observe"
        assert [entry["node"] for entry in record["results"]["seen"]] == [
            "stage.RecoilHist"
        ]


def test_reused_partition_results_merge_into_the_summary(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workflow = _workflow(toy_workflow, tmp_path)
    build = tmp_path / "build"
    complete = compile_and_run(workflow, tmp_path / "other")
    first = count_partition_runs(monkeypatch, fail_on=2)
    with pytest.raises(RuntimeError, match="killed"):
        compile_and_run(workflow, build)
    monkeypatch.undo()
    second = count_partition_runs(monkeypatch)

    restart = compile_and_run(workflow, build)

    assert len(first) == 2
    assert len(second) == 1  # the observe binding did not block reuse
    assert _seen(restart) == _seen(complete)
    assert len(_seen(restart)) == 2


def _reuse_reason(tmp_path: Path, mode: str) -> str | None:
    plan = histogram_plan("A", "B")
    plan.hooks = [{"kind": "x", "events": ["run.after_node"], "mode": mode}]
    partition, selection, settings = publish_two(tmp_path, plan)
    report = ReuseReport()
    reuse_partition_products(
        plan,
        partition,
        boundary=[histogram_spec("A"), histogram_spec("B")],
        selection=selection,
        settings=settings,
        registry=registry_with(toy_capability()),
        outdir=tmp_path,
        ledger=EvidenceLedger(),
        store=ProvenanceRecorder().store,
        report=report,
    )
    skipped = report.to_dict()["skipped"]
    return skipped[0]["reason"] if skipped else None


@pytest.mark.parametrize("mode", ["augment", "modify"])
def test_augment_and_modify_still_block_reuse(tmp_path: Path, mode: str) -> None:
    assert _reuse_reason(tmp_path, mode) == "hooks"


def test_an_observe_binding_does_not_block_reuse(tmp_path: Path) -> None:
    assert _reuse_reason(tmp_path, "observe") is None


def test_a_results_delta_applies_back_onto_its_base() -> None:
    before = {"n": 1, "items": [1, 2], "by": {"a": 1}, "label": "x"}
    after = {"n": 3, "items": [1, 2, 3], "by": {"a": 1, "b": 2}, "label": "x"}

    delta = results_delta(before, after)

    assert delta == {"n": 3, "items": [3], "by": {"b": 2}}
    assert merge_results(before, delta) == after
