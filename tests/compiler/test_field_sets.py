from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest
from tests.builders import plan_from, scale_doc, source_workflow, stage_doc

from hepflow.compiler.field_sets import (
    StageFields,
    describe_stage_fields,
)


def _producer_plan(registry: dict[str, Any], *, keep: list[str] | None) -> Any:
    write: dict[str, Any] = {
        "kind": "toy.write",
        "path": "skims/x.json",
        "when": "partition_end",
    }
    if keep is not None:
        write["keep"] = keep
    workflow = source_workflow(
        registry,
        [{"name": "dy", "files": ["a.root", "b.root"], "eventtype": "mc"}],
        branches=["pt", "eta"],
        analysis={
            "stages": [
                stage_doc(
                    "Scale",
                    "toy.scale",
                    {"source": "pt", "output": "pt2"},
                    write=[write],
                )
            ]
        },
    )
    return plan_from(workflow)


def test_describe_requires_per_source(toy_registry: dict[str, Any]) -> None:
    stage = describe_stage_fields(
        _producer_plan(toy_registry, keep=["pt2"]), workflow="skim.yaml"
    )

    (source,) = stage.sources
    assert source.source == "events"
    assert source.required == {"pt"}
    assert source.files == ("a.root", "b.root")


def test_describe_writer_produced_with_keep(toy_registry: dict[str, Any]) -> None:
    stage = describe_stage_fields(
        _producer_plan(toy_registry, keep=["pt2"]), workflow="skim.yaml"
    )

    (writer,) = stage.writers
    assert writer.claim == "artifacts/files/skims/x/{dataset}/{part}.json"
    assert writer.produced == {"pt2"}
    assert writer.unknown == frozenset()


def test_describe_writer_without_keep_takes_stream_fields(
    toy_registry: dict[str, Any],
) -> None:
    stage = describe_stage_fields(
        _producer_plan(toy_registry, keep=None), workflow="skim.yaml"
    )

    (writer,) = stage.writers
    assert {"pt", "eta", "pt2"} <= writer.produced


def test_describe_patterns_in_keep_are_unknown(toy_registry: dict[str, Any]) -> None:
    stage = describe_stage_fields(
        _producer_plan(toy_registry, keep=["pt2", "Muon_*"]), workflow="skim.yaml"
    )

    (writer,) = stage.writers
    assert writer.produced == {"pt2"}
    assert writer.unknown == {"Muon_*"}


def test_workflow_without_writer_has_no_writers(toy_registry: dict[str, Any]) -> None:
    workflow = source_workflow(
        toy_registry,
        [{"name": "dy", "files": ["a.root"], "eventtype": "mc"}],
        branches=["pt"],
        analysis={"stages": [scale_doc("Scale", source="pt", output="pt2")]},
    )

    stage = describe_stage_fields(plan_from(workflow), workflow="final.yaml")

    assert isinstance(stage, StageFields)
    assert stage.writers == ()
    assert stage.sources[0].required == {"pt"}


def test_describe_keeps_urls_for_opening_and_logical_paths_for_matching(
    toy_registry: dict[str, Any],
) -> None:
    workflow = source_workflow(
        toy_registry,
        [{"name": "dy", "files": ["/store/mc/a.root"], "eventtype": "mc"}],
        branches=["pt"],
        execution={
            "file_access": [{"match": "/store/", "prefix": "root://xrd.example/"}]
        },
    )

    (source,) = describe_stage_fields(plan_from(workflow), workflow="w").sources

    assert source.files == ("root://xrd.example//store/mc/a.root",)
    assert source.logical_files == ("/store/mc/a.root",)


def _two_dataset_plan(toy_workflow: dict[str, Any]) -> Any:
    workflow = deepcopy(toy_workflow)
    workflow["data"] = {
        "datasets": [
            {"name": "data", "eventtype": "data", "files": ["data.root"]},
            {"name": "ttbar", "eventtype": "mc", "files": ["ttbar.root"]},
        ]
    }
    workflow["analysis"]["stages"] = [
        scale_doc("Common", source="pt", output="common_pt", factor=2),
        stage_doc(
            "MCOnly",
            "toy.scale",
            {"source": "mc_src", "output": "mc_out", "factor": 3},
            applies_to={"eventtype": "mc"},
        ),
        stage_doc(
            "Final",
            "toy.scale",
            {"source": "common_pt", "output": "final_pt", "factor": 1},
            write=[{"kind": "toy.write", "path": "out.json", "when": "partition_end"}],
        ),
    ]
    return plan_from(workflow)


def test_describe_without_a_dataset_is_the_union_over_datasets(
    toy_workflow: dict[str, Any],
) -> None:
    stage = describe_stage_fields(_two_dataset_plan(toy_workflow), workflow="w.yaml")

    (source,) = stage.sources
    (writer,) = stage.writers
    assert {"pt", "mc_src"} <= source.required
    assert "mc_out" in writer.produced


def test_describe_one_dataset_takes_that_datasets_sets(
    toy_workflow: dict[str, Any],
) -> None:
    plan = _two_dataset_plan(toy_workflow)

    data = describe_stage_fields(plan, workflow="w.yaml", dataset="data")
    mc = describe_stage_fields(plan, workflow="w.yaml", dataset="ttbar")

    assert "mc_src" not in data.sources[0].required
    assert "mc_out" not in data.writers[0].produced
    assert data.sources[0].files == ("data.root",)
    assert {"pt", "mc_src"} <= mc.sources[0].required
    assert "mc_out" in mc.writers[0].produced


def test_describe_unknown_dataset_names_the_known_ones(
    toy_workflow: dict[str, Any],
) -> None:
    with pytest.raises(ValueError, match=r"no dataset 'nope'.*data, ttbar"):
        describe_stage_fields(
            _two_dataset_plan(toy_workflow), workflow="w.yaml", dataset="nope"
        )
